use std::{
    any::Any,
    borrow::{Borrow, Cow},
    collections::HashMap,
    marker::PhantomData,
    num::NonZeroUsize,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use super::super::{
    serde::{Decode, Encode},
    table::TableSchema,
    DatabaseTrait, TableIter, TableRead,
};
use crate::{
    backends::{table_name::TableNameTrait, write_schema::HybridWriteSchemaNoSubkey, TableReader},
    errors::{DatabaseError, Result},
};

use kvdb::KeyValueDB;
use kvdb_rocksdb::DatabaseConfig;
use lru::LruCache;
use parking_lot::Mutex;

// A simple struct to hold cache metrics for a single table.
// Using AtomicU64 allows us to modify them from multiple threads without locks.
#[derive(Default, Debug)]
pub struct CacheMetrics {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub puts: AtomicU64,
    pub evictions: AtomicU64,
    pub pops: AtomicU64,
    pub not_pops: AtomicU64,
}

/// Opens a database whose columns share 8 GiB of memory budget.
pub fn open_database<P: AsRef<Path>>(num_cols: u32, path: P) -> Result<kvdb_rocksdb::Database> {
    let budget = 8 * 1024 / num_cols as usize;
    open_database_with_budgets(num_cols, |_| budget, |_| false, None, None, path)
}

/// The memory RocksDB may take for a database: its block cache and the write
/// buffers (memtables) of its columns. See [`WrappedRocksDb::open_with_memory`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RocksDbMemory {
    /// The capacity of the block cache the columns share, in MiB; 0 disables
    /// the cache.
    pub block_cache_mib: usize,
    /// The write buffers of all columns, in MiB.
    pub write_buffer_mib: usize,
}

/// The memory RocksDB takes for a database, see [`WrappedRocksDb::memory_usage`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RocksDbMemoryUsage {
    /// The blocks in the block cache.
    pub block_cache_bytes: u64,
    /// The memtables of all columns: written, waiting for a flush, or flushed
    /// but held by an iterator.
    pub memtable_bytes: u64,
}

/// The write buffers a column holds at most with a [`RocksDbMemory`]: one
/// written, one being flushed and one more, so that writes go on during a
/// flush. A write waits while the column holds them all.
const WRITE_BUFFERS_PER_COLUMN: i32 = 3;

/// The size of a write buffer of a column whose buffers have `share` bytes in
/// all: a quarter of it. A memtable is switched once it holds about its size,
/// past it by at most 0.6 arena blocks (an eighth of the size at most), and
/// by the batch whose write took it there: three memtables stay within
/// `share` with batches up to a quarter of the size, as
/// 3 * (1.075 + 0.25) / 4 < 1.
fn write_buffer_size(share: usize) -> usize {
    /// RocksDB raises a smaller write buffer to this size.
    const MIN_WRITE_BUFFER_SIZE: usize = 64 << 10;
    (share / 4).max(MIN_WRITE_BUFFER_SIZE)
}

/// The size limit of the base level of a column whose write buffers are of
/// `write_buffer_size` bytes: RocksDB's default (256 MiB), or the level 0
/// that starts a compaction (two write buffers) if larger.
///
/// RocksDB derives it otherwise from the memory budget of the column (as
/// much as the budget). With write buffers much smaller than the budget, a
/// column smaller than that has no level between level 0 and the last, and
/// each compaction of level 0 rewrites the whole column.
fn base_level_size(write_buffer_size: usize) -> u64 {
    const DEFAULT_BASE_LEVEL_SIZE: u64 = 256 << 20;
    DEFAULT_BASE_LEVEL_SIZE.max(2 * write_buffer_size as u64)
}

/// The data blocks of a point-read column, in bytes (16 KiB for the others):
/// a lookup that misses the block cache reads and searches one.
const POINT_READ_BLOCK_SIZE: usize = 4 << 10;
/// The part of a write buffer of a point-read column taken by its bloom filter.
const POINT_READ_MEMTABLE_BLOOM_RATIO: f64 = 0.1;

/// Opens a database with `num_cols` columns, column `i` with a memory budget
/// of `budget_mib(i)` MiB, and a WAL of at most `max_wal_mib` MiB (see
/// [`TableNameTrait::max_total_wal_size_mib`]).
///
/// RocksDB derives from the budgets the block cache (a third of their sum)
/// and the write buffers of each column (a quarter of its budget each, six at
/// most, flushed two by two). With `memory`, the block cache and the write
/// buffers are those of `memory` instead: the write buffers shared between
/// the columns in proportion to their budgets, see [`write_buffer_size`] and
/// [`WRITE_BUFFERS_PER_COLUMN`]; the size of the base level of each column
/// then follows its write buffers (see [`base_level_size`]) in place of its
/// budget. The columns for which `point_read` holds are stored for point
/// lookups, see [`TableNameTrait::is_point_read_column`].
fn open_database_with_budgets<P: AsRef<Path>>(
    num_cols: u32,
    budget_mib: impl Fn(u32) -> usize,
    point_read: impl Fn(u32) -> bool,
    max_wal_mib: Option<u64>,
    memory: Option<RocksDbMemory>,
    path: P,
) -> Result<kvdb_rocksdb::Database> {
    let mut config = DatabaseConfig::with_columns(num_cols);
    config.memory_budget = (0..num_cols).map(|i| (i, budget_mib(i))).collect();
    config.max_total_wal_size = max_wal_mib.map(|mib| mib << 20);
    if let Some(memory) = memory {
        config.block_cache_size = Some(memory.block_cache_mib << 20);
        let write_buffers = memory.write_buffer_mib << 20;
        config.db_write_buffer_size = Some(write_buffers);
        let total_budget: usize = config.memory_budget.values().sum();
        for (&col, &budget) in &config.memory_budget {
            let share = (write_buffers as u128 * budget as u128 / total_budget as u128) as usize;
            let buffers = kvdb_rocksdb::WriteBufferConfig {
                size: write_buffer_size(share),
                max_number: WRITE_BUFFERS_PER_COLUMN,
                min_number_to_merge: 1,
            };
            config.write_buffers.insert(col, buffers);
            config.column_options.entry(col).or_default().max_bytes_for_level_base =
                Some(base_level_size(buffers.size));
        }
    }
    for col in (0..num_cols).filter(|&col| point_read(col)) {
        let options = config.column_options.entry(col).or_default();
        options.block_size = Some(POINT_READ_BLOCK_SIZE);
        options.disable_compression = true;
        options.memtable_bloom_ratio = Some(POINT_READ_MEMTABLE_BLOOM_RATIO);
    }

    let error = match kvdb_rocksdb::Database::open(&config, &path) {
        Ok(db) => return Ok(db),
        Err(e) => e,
    };
    // A database made before tables were added has fewer columns: RocksDB opens
    // a database only with all of its column families, so find their number,
    // then add the missing columns.
    for existing in (1..num_cols).rev() {
        let mut fewer = config.clone();
        fewer.columns = existing;
        if let Ok(mut db) = kvdb_rocksdb::Database::open(&fewer, &path) {
            for _ in existing..num_cols {
                db.add_column()?;
            }
            return Ok(db);
        }
    }
    Err(error.into())
}

pub struct UncachedRocksDBColumn {
    col: u32,
    inner: Arc<kvdb_rocksdb::Database>,
}

type TableCache<T> = LruCache<Box<<T as TableSchema>::Key>, Option<Box<<T as TableSchema>::Value>>>;

pub struct CachedRocksDBColumn<T: TableSchema> {
    col: u32,
    inner: Arc<kvdb_rocksdb::Database>,
    cache: Arc<Mutex<TableCache<T>>>,
    metrics: Arc<CacheMetrics>,
    epoch: Arc<Mutex<WriteEpoch>>,
}

/// The batches written to one database: started and finished. A read that
/// misses a cache fills it only if no batch was being written when it started
/// and none started or finished before the fill, so that a value read before a
/// batch is never cached after it. The check and the fill are done under the
/// column's cache lock, the one a batch takes to update that cache (after
/// writing the database, and before counting itself finished).
#[derive(Default)]
pub struct WriteEpoch {
    started: u64,
    finished: u64,
}

impl WriteEpoch {
    /// The number of batches, if none is being written.
    fn quiet(&self) -> Option<u64> {
        (self.started == self.finished).then_some(self.started)
    }
}

/// Counts a batch as finished when dropped, also when the write fails.
struct BatchInProgress<'a>(&'a Mutex<WriteEpoch>);

impl<'a> BatchInProgress<'a> {
    fn start(epoch: &'a Mutex<WriteEpoch>) -> Self {
        epoch.lock().started += 1;
        Self(epoch)
    }
}

impl Drop for BatchInProgress<'_> {
    fn drop(&mut self) {
        self.0.lock().finished += 1;
    }
}

/// A pause between the database read of a cache miss and the cache fill, for
/// tests: the hook set on a thread runs once, at its next miss.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::RefCell;

    thread_local! {
        static AFTER_MISS_READ: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(crate) fn set_after_miss_read(hook: impl FnOnce() + 'static) {
        AFTER_MISS_READ.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
    }

    pub(super) fn after_miss_read() {
        if let Some(hook) = AFTER_MISS_READ.with(|h| h.borrow_mut().take()) {
            hook();
        }
    }
}

impl<T: TableSchema> TableRead<T> for UncachedRocksDBColumn {
    fn get(&self, key: &T::Key) -> Result<Option<Cow<T::Value>>> {
        if let Some(v) = self.inner.get(self.col, key.encode().borrow())? {
            let owned = <T::Value>::decode_owned(v)?;
            Ok(Some(Cow::Owned(owned)))
        } else {
            Ok(None)
        }
    }

    fn iter<'a, 'b>(&'a self, key: &T::Key) -> Result<TableIter<'a, 'b, T>>
    where
        'a: 'b,
    {
        let iter = self
            .inner
            .iter_from(self.col, &key.encode())
            .map(|kv| match kv {
                Ok((k, v)) => Ok((
                    Cow::Owned(<T::Key>::decode_owned(k.to_vec())?),
                    Cow::Owned(<T::Value>::decode_owned(v)?),
                )),
                Err(e) => Err(DatabaseError::IoError(e)),
            });

        Ok(Box::new(iter))
    }

    fn iter_from_start(&self) -> Result<TableIter<T>> {
        let iter = self.inner.iter(self.col).map(|kv| match kv {
            Ok((k, v)) => Ok((
                Cow::Owned(<T::Key>::decode_owned(k.into_vec())?),
                Cow::Owned(<T::Value>::decode_owned(v)?),
            )),
            Err(e) => Err(DatabaseError::IoError(e)),
        });

        Ok(Box::new(iter))
    }

    fn iter_rev_from_end(&self) -> Result<TableIter<T>> {
        let iter = self.inner.iter_rev(self.col).map(|kv| match kv {
            Ok((k, v)) => Ok((
                Cow::Owned(<T::Key>::decode_owned(k.into_vec())?),
                Cow::Owned(<T::Value>::decode_owned(v)?),
            )),
            Err(e) => Err(DatabaseError::IoError(e)),
        });

        Ok(Box::new(iter))
    }
}

impl<T: TableSchema> TableRead<T> for CachedRocksDBColumn<T> {
    fn get(&self, key: &T::Key) -> Result<Option<Cow<T::Value>>> {
        // 1. get from cache
        let epoch_at_miss = {
            let mut cache = self.cache.lock();
            if let Some(cached_result) = cache.get(key) {
                self.metrics.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(cached_result.as_ref().map(|v| Cow::Owned((**v).to_owned())));
            }
            self.epoch.lock().quiet()
        }; // unlock

        // 2. cache miss, get from db
        self.metrics.misses.fetch_add(1, Ordering::Relaxed);
        let db_result = match self.inner.get(self.col, key.encode().borrow())? {
            Some(v_bytes) => {
                let value = <T::Value>::decode_owned(v_bytes)?;
                Some(value)
            }
            None => None,
        };
        #[cfg(test)]
        test_hooks::after_miss_read();

        // 3. write db result to cache, unless a batch overlapped the read
        let mut cache = self.cache.lock();
        if epoch_at_miss.is_some() && self.epoch.lock().quiet() == epoch_at_miss {
            let evicted_item = cache.put(
                Box::new(key.clone()),
                db_result.as_ref().map(|v| Box::new(v.clone())),
            );
            if evicted_item.is_some() {
                self.metrics.evictions.fetch_add(1, Ordering::Relaxed);
            }
            self.metrics.puts.fetch_add(1, Ordering::Relaxed);
        }
        drop(cache);

        // 4. return db result
        Ok(db_result.map(Cow::Owned))
    }

    fn iter<'a, 'b>(&'a self, key: &T::Key) -> Result<TableIter<'a, 'b, T>>
    where
        'a: 'b,
    {
        let iter = self
            .inner
            .iter_from(self.col, &key.encode())
            .map(|kv| match kv {
                Ok((k, v)) => Ok((
                    Cow::Owned(<T::Key>::decode_owned(k.to_vec())?),
                    Cow::Owned(<T::Value>::decode_owned(v)?),
                )),
                Err(e) => Err(DatabaseError::IoError(e)),
            });

        Ok(Box::new(iter))
    }

    fn iter_from_start(&self) -> Result<TableIter<T>> {
        let iter = self.inner.iter(self.col).map(|kv| match kv {
            Ok((k, v)) => Ok((
                Cow::Owned(<T::Key>::decode_owned(k.into_vec())?),
                Cow::Owned(<T::Value>::decode_owned(v)?),
            )),
            Err(e) => Err(DatabaseError::IoError(e)),
        });

        Ok(Box::new(iter))
    }

    fn iter_rev_from_end(&self) -> Result<TableIter<T>> {
        let iter = self.inner.iter_rev(self.col).map(|kv| match kv {
            Ok((k, v)) => Ok((
                Cow::Owned(<T::Key>::decode_owned(k.into_vec())?),
                Cow::Owned(<T::Value>::decode_owned(v)?),
            )),
            Err(e) => Err(DatabaseError::IoError(e)),
        });

        Ok(Box::new(iter))
    }
}

// The Newtype wrapper. It's generic over the TableName enum `TN`.
pub struct WrappedRocksDb<TN: TableNameTrait> {
    // The actual database instance from the external crate.
    inner: Arc<kvdb_rocksdb::Database>,
    // A zero-sized marker to make the compiler aware of the generic type TN.
    // This is crucial for the type system to associate WrappedRocksDb<HistoricalTableName>
    // with HistoricalTableName.
    _phantom: PhantomData<TN>,

    caches: Mutex<HashMap<u32, Arc<dyn Any + Send + Sync>>>,
    // metrics for each cache
    metrics: Mutex<HashMap<u32, Arc<CacheMetrics>>>,
    epoch: Arc<Mutex<WriteEpoch>>,
}

impl<TN: TableNameTrait> WrappedRocksDb<TN> {
    /// Opens the database at `db_path`, created if missing, with the memory
    /// budgets of [`TableNameTrait::column_memory_budget_mib`].
    pub fn open<P: AsRef<Path>>(db_path: P) -> Result<Self> {
        Self::open_with_memory(db_path, None)
    }

    /// Opens the database at `db_path`, created if missing; with `memory`, its
    /// block cache and its write buffers are those of `memory`, see
    /// [`open_database_with_budgets`].
    ///
    /// The memtables of the database then stay within `write_buffer_mib`
    /// with batches up to a quarter of a write buffer of the table they write
    /// (see [`write_buffer_size`]): a batch is written to a memtable whole.
    /// A memtable flushed also stays in memory while an iterator opened before
    /// the flush is alive. The block cache stays within
    /// `block_cache_mib` unless the blocks pinned in it (by iterators, and the
    /// index and filter blocks of level 0) take more.
    pub fn open_with_memory<P: AsRef<Path>>(
        db_path: P,
        memory: Option<RocksDbMemory>,
    ) -> Result<Self> {
        let db = open_database_with_budgets(
            TN::num_tables(),
            TN::column_memory_budget_mib,
            TN::is_point_read_column,
            TN::max_total_wal_size_mib(),
            memory,
            db_path,
        )?;

        Ok(Self {
            inner: Arc::new(db),
            _phantom: PhantomData,
            caches: Mutex::new(HashMap::new()),
            metrics: Mutex::new(HashMap::new()),
            epoch: Default::default(),
        })
    }

    /// Every record of column `col`, in order. Test-only.
    #[cfg(test)]
    pub fn records(&self, col: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.inner
            .iter(col)
            .map(|item| {
                let (key, value) = item.unwrap();
                (key.to_vec(), value)
            })
            .collect()
    }

    /// The value of `key` in column `col`, read from RocksDB alone. Test-only.
    #[cfg(test)]
    pub fn raw_get(&self, col: u32, key: &[u8]) -> Option<Vec<u8>> {
        self.inner.get(col, key).unwrap()
    }

    /// The memory RocksDB takes for the database now, pinned blocks and
    /// memtables included.
    pub fn memory_usage(&self) -> RocksDbMemoryUsage {
        // The default column, unused, has a block cache of its own.
        let property = |col, name| {
            self.inner
                .property_int(col, name)
                .ok()
                .flatten()
                .unwrap_or(0)
        };
        let all_columns = |name| {
            (0..self.inner.num_columns())
                .map(|col| property(Some(col), name))
                .sum::<u64>()
                + property(None, name)
        };
        RocksDbMemoryUsage {
            block_cache_bytes: property(Some(0), "rocksdb.block-cache-usage")
                + property(None, "rocksdb.block-cache-usage"),
            memtable_bytes: all_columns("rocksdb.size-all-mem-tables"),
        }
    }

    pub fn print_cache_stats(&self) {
        const TABLE_WIDTH: usize = 140;

        println!("{:-<width$}", "", width = TABLE_WIDTH);
        println!(
            "{:^width$}",
            "Cache Performance Statistics",
            width = TABLE_WIDTH
        );
        println!("{:-<width$}", "", width = TABLE_WIDTH);
        println!(
            "{:<12} | {:<28} | {:>10} | {:>10} | {:>10} | {:>10} | {:>10} | {:>10} | {:>10} | {:>10}",
            "Database", "Table Name", "Size", "Hit Rate", "Hits", "Misses", "Puts", "Evictions", "Pops", "Not Pops"
        );
        println!("{:-<width$}", "", width = TABLE_WIDTH);

        let db_name = std::any::type_name::<TN>()
            .rsplit("::")
            .next()
            .unwrap_or_default();

        let caches_map = self.caches.lock();
        let metrics_map = self.metrics.lock();

        for (col_id, metrics) in metrics_map.iter() {
            let hits = metrics.hits.load(Ordering::Relaxed);
            let misses = metrics.misses.load(Ordering::Relaxed);
            let total = hits + misses;
            let hit_rate = if total == 0 {
                0.0
            } else {
                (hits as f64 / total as f64) * 100.0
            };

            let cache_size_str = if let Some(cache_any) = caches_map.get(col_id) {
                TN::get_cache_size_for_col(cache_any.as_ref(), *col_id)
            } else {
                "N/A".to_string()
            };

            let table_name: String = TN::try_from(*col_id).map_or_else(
                |_| format!("Invalid Col ID ({})", col_id),
                |table_instance| {
                    let static_str: &'static str = table_instance.into();
                    static_str.to_string()
                },
            );

            println!(
                "{:<12} | {:<28} | {:>10} | {:>9.2}% | {:>10} | {:>10} | {:>10} | {:>10} | {:>10} | {:>10}",
                db_name,
                table_name,
                cache_size_str,
                hit_rate,
                hits,
                misses,
                metrics.puts.load(Ordering::Relaxed),
                metrics.evictions.load(Ordering::Relaxed),
                metrics.pops.load(Ordering::Relaxed),
                metrics.not_pops.load(Ordering::Relaxed),
            );
        }
        println!("{:-<width$}", "", width = TABLE_WIDTH);
    }
}

impl<TN: TableNameTrait> DatabaseTrait<TN> for WrappedRocksDb<TN> {
    // type TableID = u32;
    type WriteSchema = HybridWriteSchemaNoSubkey<TN>;

    fn view<T: TableSchema<TableName = TN>>(self: &Arc<Self>) -> Result<TableReader<'static, T>> {
        let col_id: u32 = T::NAME.into();

        if let Some(cache_capacity) = TN::get_cache_capacity(col_id) {
            let mut caches_map = self.caches.lock();
            let mut metrics_map = self.metrics.lock();

            let cache_any = caches_map.entry(col_id).or_insert_with(|| {
                let new_cache: LruCache<Box<T::Key>, Option<Box<T::Value>>> =
                    LruCache::new(NonZeroUsize::new(cache_capacity).unwrap());
                Arc::new(Mutex::new(new_cache))
            });

            let cache_typed = cache_any
                .clone()
                .downcast::<Mutex<LruCache<Box<T::Key>, Option<Box<T::Value>>>>>()
                .expect("Cache type mismatch. This should not happen.");

            let metrics = metrics_map
                .entry(col_id)
                .or_insert_with(|| Arc::new(CacheMetrics::default()));

            Ok(Arc::new(CachedRocksDBColumn {
                col: col_id,
                inner: self.inner.clone(),
                cache: cache_typed,
                metrics: metrics.clone(),
                epoch: self.epoch.clone(),
            }))
        } else {
            Ok(Arc::new(UncachedRocksDBColumn {
                col: col_id,
                inner: self.inner.clone(),
            }))
        }
    }

    fn write_schema() -> Self::WriteSchema {
        Self::WriteSchema::new()
    }

    fn commit(&self, changes: Self::WriteSchema) -> Result<()> {
        let ops = changes.drain();
        let mut tx = kvdb::DBTransaction::new();
        for op in &ops {
            let col_id = op.col_id().into();
            if let Some(v) = op.raw_value() {
                tx.put_vec(col_id, op.raw_key(), v.to_vec());
            } else {
                tx.delete(col_id, op.raw_key())
            }
        }

        // The caches change after the database, both inside the batch.
        let _batch = BatchInProgress::start(&self.epoch);
        KeyValueDB::write(&*self.inner, tx)?;
        let caches_map = self.caches.lock();
        let metrics_map = self.metrics.lock();
        for op in &ops {
            let col_id = op.col_id().into();
            if let Some(cache_any) = caches_map.get(&col_id) {
                let metrics = metrics_map
                    .get(&col_id)
                    .expect("Metrics should exist if cache exists");
                TN::apply_cache_update_policy(col_id, op.as_ref(), cache_any, metrics);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use kvdb::KeyValueDB;

    use super::open_database;
    use crate::middlewares::{clear_dir, clear_dir_then_create};

    /// A database made with fewer columns opens with more: the new columns are
    /// added, the data kept.
    #[test]
    fn test_open_a_database_made_with_fewer_columns() {
        let path = "__test_open_a_database_made_with_fewer_columns";
        clear_dir_then_create(path);
        {
            let db = open_database(9, path).unwrap();
            let mut tx = db.transaction();
            tx.put(8, b"key", b"in col 8");
            db.write(tx).unwrap();
        }
        {
            let db = open_database(12, path).unwrap();
            assert_eq!(db.num_columns(), 12);
            assert_eq!(
                db.get(8, b"key").unwrap().as_deref(),
                Some(&b"in col 8"[..])
            );
            let mut tx = db.transaction();
            tx.put(11, b"key", b"in col 11");
            db.write(tx).unwrap();
        }
        let db = open_database(12, path).unwrap();
        assert_eq!(
            db.get(11, b"key").unwrap().as_deref(),
            Some(&b"in col 11"[..])
        );
        drop(db);
        clear_dir(path);
    }

    use std::{borrow::Cow, sync::atomic::Ordering, sync::Arc};

    use std::any::Any;

    use ethereum_types::H256;

    use super::{test_hooks, CacheMetrics, WrappedRocksDb};
    use crate::backends::{
        DatabaseTrait, GenericWriteOperation, TableNameTrait, TableSchema, WriteSchemaTrait,
    };

    /// A database with one cached table, whose writes invalidate the cache.
    #[derive(Debug, PartialEq, Eq, Clone, Copy)]
    enum CachedTableName {
        Numbers,
    }

    impl TableNameTrait for CachedTableName {
        fn num_tables() -> u32 {
            1
        }

        fn get_cache_size_for_col(_cache_any: &dyn Any, _col_id: u32) -> String {
            "N/A".to_string()
        }

        fn get_cache_capacity(col_id: u32) -> Option<usize> {
            (col_id == 0).then_some(1_000)
        }

        fn apply_cache_update_policy(
            _col_id: u32,
            op: &dyn GenericWriteOperation<Self>,
            cache_any: &Arc<dyn Any + Send + Sync>,
            metrics: &Arc<CacheMetrics>,
        ) {
            op.invalidate_in_cache(cache_any, metrics);
        }
    }

    impl From<CachedTableName> for u32 {
        fn from(_: CachedTableName) -> Self {
            0
        }
    }

    impl TryFrom<u32> for CachedTableName {
        type Error = ();

        fn try_from(value: u32) -> Result<Self, Self::Error> {
            (value == 0).then_some(CachedTableName::Numbers).ok_or(())
        }
    }

    impl From<CachedTableName> for &'static str {
        fn from(_: CachedTableName) -> Self {
            "numbers"
        }
    }

    #[derive(Clone, Copy)]
    struct NumberTable;

    impl TableSchema for NumberTable {
        type TableName = CachedTableName;
        const NAME: CachedTableName = CachedTableName::Numbers;
        type Key = H256;
        type Value = u64;
    }

    fn write_number(db: &WrappedRocksDb<CachedTableName>, id: H256, n: u64) {
        let write_schema = WrappedRocksDb::<CachedTableName>::write_schema();
        write_schema.write::<NumberTable>((Cow::Owned(id), Some(Cow::Owned(n))));
        db.commit(write_schema).unwrap();
    }

    /// A read that misses the cache, reads the database, and has a batch
    /// written before it fills the cache: the value it read is not cached, so
    /// the next read sees the batch. Without a quiet miss, a later one fills.
    #[test]
    fn test_a_read_overlapping_a_batch_does_not_cache_its_value() {
        let path = "__test_a_read_overlapping_a_batch_does_not_cache_its_value";
        clear_dir_then_create(path);
        {
            let db = Arc::new(WrappedRocksDb::<CachedTableName>::open(path).unwrap());
            let table = db.view::<NumberTable>().unwrap();
            let id = H256::repeat_byte(1);
            let get = || table.get(&id).unwrap().map(|n| n.into_owned());
            write_number(&db, id, 1);

            let writer = db.clone();
            test_hooks::set_after_miss_read(move || write_number(&writer, id, 2));
            assert_eq!(get(), Some(1));
            assert_eq!(get(), Some(2));

            // The second read missed without overlap and filled: now a hit.
            let metrics = db.metrics.lock()[&CachedTableName::Numbers.into()].clone();
            let hits = metrics.hits.load(Ordering::Relaxed);
            assert_eq!(get(), Some(2));
            assert_eq!(metrics.hits.load(Ordering::Relaxed), hits + 1);
        }
        clear_dir(path);
    }
}
