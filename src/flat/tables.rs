//! The tables of the store: a historical database and a pending database,
//! holding one versioned key-value schema, [`FlatKeyValues`].

use std::{any::Any, sync::Arc};

use lru::LruCache;
use parking_lot::Mutex;

use super::value::StoredValue;
use crate::{
    backends::{CacheMetrics, GenericWriteOperation, TableNameTrait, TableSchema},
    middlewares::{
        self,
        table_schema::VersionedKeyValueSchema,
        ChangeKey, HistoricalTables, HistoryNumber,
    },
};

/// The tables of the historical database. Their column ids are part of the
/// format on disk.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum FlatHistoricalTable {
    CommitId,
    HistoryNumber,
    HistoryChange,
    HistoryIndex,
    ReadableRange,
    /// The import being written, if any.
    ImportInProgress,
    /// The changes that make garbage once the floor is above them, see
    /// [`OverwriteLogTable`].
    OverwriteLog,
    /// The latest confirmation whose history was written, see
    /// [`super::confirm`].
    ConfirmInProgress,
}

const HISTORICAL_TABLES: [FlatHistoricalTable; 8] = {
    use FlatHistoricalTable::*;
    [
        CommitId,
        HistoryNumber,
        HistoryChange,
        HistoryIndex,
        ReadableRange,
        ImportInProgress,
        OverwriteLog,
        ConfirmInProgress,
    ]
};

/// The versioned key-value schema: keys and values are byte strings, a
/// deletion is a tombstone (see [`StoredValue`]).
#[derive(Clone, Copy, Debug)]
pub struct FlatKeyValues;

impl VersionedKeyValueSchema for FlatKeyValues {
    type HistoricalTableName = FlatHistoricalTable;
    const HISTORY_CHANGE_TABLE: FlatHistoricalTable = FlatHistoricalTable::HistoryChange;
    const HISTORY_INDEX_TABLE: FlatHistoricalTable = FlatHistoricalTable::HistoryIndex;

    type PendingTableName = FlatPendingTable;
    const PENDING_SNAPSHOT_TABLE: FlatPendingTable = FlatPendingTable::Snapshots;
    const PENDING_WAL_TABLE: FlatPendingTable = FlatPendingTable::Wal;

    type Key = Box<[u8]>;
    type Value = StoredValue;

    const HAS_TOMBSTONES: bool = true;

    fn is_tombstone(value: &StoredValue) -> bool {
        value.is_tombstone()
    }
}

/// The overwrite log: a row (history number, key) for each change confirmed
/// to history that overwrites or deletes a version of the key, or that is a
/// deletion itself (a tombstone). Once the floor is above the row, the
/// versions it makes garbage can go: the history collection reads this table
/// instead of every change below the floor (see [`super::gc`]). The rows have
/// no value.
#[derive(Clone, Copy)]
pub(super) struct OverwriteLogTable;

impl TableSchema for OverwriteLogTable {
    type TableName = FlatHistoricalTable;
    const NAME: FlatHistoricalTable = FlatHistoricalTable::OverwriteLog;
    type Key = ChangeKey<HistoryNumber, Box<[u8]>>;
    type Value = Box<[u8]>;
}

pub type CommitIdTable = middlewares::CommitIDSchema<FlatHistoricalTable>;
pub type HistoryNumberTable = middlewares::HistoryNumberSchema<FlatHistoricalTable>;
pub type ReadableRangeTable = middlewares::ReadableRangeSchema<FlatHistoricalTable>;

impl HistoricalTables for FlatHistoricalTable {
    const COMMIT_ID: Self = FlatHistoricalTable::CommitId;
    const HISTORY_NUMBER: Self = FlatHistoricalTable::HistoryNumber;
    const READABLE_RANGE: Self = FlatHistoricalTable::ReadableRange;
}

const COMMIT_ID_CACHE_CAPACITY: usize = 1_000;
/// The memory budget of a column of the pending db, in MiB: its write buffers
/// are a quarter of it each. Sharing 8 GiB between its two columns would give
/// write buffers of 1 GiB. The pending db is read only when the store is
/// opened and by the pending cleanup, which reads the records it deletes.
const PENDING_COLUMN_MEMORY_BUDGET_MIB: usize = 1024;
/// The WAL of each db, in MiB, past which RocksDB flushes the columns that
/// hold its oldest file. The commit tables take a row per commit and would
/// fill their write buffers only after a very long time; until they flush,
/// RocksDB keeps every WAL file written since, which then grows by the writes
/// of all columns.
const MAX_TOTAL_WAL_SIZE_MIB: u64 = 1024;
/// The memory budget of the commit tables, the changes and the indices, in
/// MiB each: 8 GiB shared between them.
const MAIN_COLUMN_MEMORY_BUDGET_MIB: usize = 2048;
/// The memory budget of the overwrite log, in MiB. Its rows are short and
/// mostly deleted soon after they are written.
const OVERWRITE_LOG_MEMORY_BUDGET_MIB: usize = 256;
/// The memory budget of the small tables, in MiB.
const SMALL_COLUMN_MEMORY_BUDGET_MIB: usize = 8;

fn cache_len<T: TableSchema>(cache_any: &dyn Any) -> String {
    cache_any
        .downcast_ref::<Mutex<LruCache<Box<T::Key>, Option<Box<T::Value>>>>>()
        .map(|c| c.lock().len())
        .unwrap_or_default()
        .to_string()
}

impl TableNameTrait for FlatHistoricalTable {
    fn num_tables() -> u32 {
        HISTORICAL_TABLES.len() as u32
    }

    fn column_memory_budget_mib(col_id: u32) -> usize {
        use FlatHistoricalTable::*;
        match FlatHistoricalTable::try_from(col_id) {
            Ok(CommitId | HistoryNumber | HistoryChange | HistoryIndex) => {
                MAIN_COLUMN_MEMORY_BUDGET_MIB
            }
            Ok(OverwriteLog) => OVERWRITE_LOG_MEMORY_BUDGET_MIB,
            // The readable ranges and the import marker are small.
            Ok(ReadableRange | ImportInProgress | ConfirmInProgress) | Err(()) => {
                SMALL_COLUMN_MEMORY_BUDGET_MIB
            }
        }
    }

    fn max_total_wal_size_mib() -> Option<u64> {
        Some(MAX_TOTAL_WAL_SIZE_MIB)
    }

    /// The history indices: a read of a key's latest value is one lookup of
    /// its latest record, and the keys read are spread over the whole table.
    fn is_point_read_column(col_id: u32) -> bool {
        FlatHistoricalTable::try_from(col_id) == Ok(FlatHistoricalTable::HistoryIndex)
    }

    fn get_cache_size_for_col(cache_any: &dyn Any, col_id: u32) -> String {
        match FlatHistoricalTable::try_from(col_id) {
            Ok(FlatHistoricalTable::CommitId) => cache_len::<CommitIdTable>(cache_any),
            _ => "N/A".to_string(),
        }
    }

    /// The commit ids are cached; a write invalidates the entry of its key.
    /// The history indices are not: their reads are spread over all keys, and
    /// the block cache of the db holds them.
    fn get_cache_capacity(col_id: u32) -> Option<usize> {
        match FlatHistoricalTable::try_from(col_id) {
            Ok(FlatHistoricalTable::CommitId) => Some(COMMIT_ID_CACHE_CAPACITY),
            _ => None,
        }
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

impl From<FlatHistoricalTable> for u32 {
    fn from(t: FlatHistoricalTable) -> Self {
        t as u32
    }
}

impl TryFrom<u32> for FlatHistoricalTable {
    type Error = ();

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        HISTORICAL_TABLES.get(value as usize).copied().ok_or(())
    }
}

impl From<FlatHistoricalTable> for &'static str {
    fn from(t: FlatHistoricalTable) -> Self {
        use FlatHistoricalTable::*;
        match t {
            CommitId => "commit_id",
            HistoryNumber => "history_number",
            HistoryChange => "history_change",
            HistoryIndex => "history_index",
            ReadableRange => "readable_range",
            ImportInProgress => "import_in_progress",
            OverwriteLog => "overwrite_log",
            ConfirmInProgress => "confirm_in_progress",
        }
    }
}

/// The tables of the pending database. Their column ids are part of the
/// format on disk.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum FlatPendingTable {
    Snapshots,
    Wal,
}

impl TableNameTrait for FlatPendingTable {
    fn num_tables() -> u32 {
        2
    }

    fn column_memory_budget_mib(_col_id: u32) -> usize {
        PENDING_COLUMN_MEMORY_BUDGET_MIB
    }

    fn max_total_wal_size_mib() -> Option<u64> {
        Some(MAX_TOTAL_WAL_SIZE_MIB)
    }

    fn get_cache_size_for_col(_cache_any: &dyn Any, _col_id: u32) -> String {
        "N/A".to_string()
    }

    fn get_cache_capacity(_col_id: u32) -> Option<usize> {
        None
    }

    fn apply_cache_update_policy(
        _col_id: u32,
        _op: &dyn GenericWriteOperation<Self>,
        _cache_any: &Arc<dyn Any + Send + Sync>,
        _metrics: &Arc<CacheMetrics>,
    ) {
    }
}

impl From<FlatPendingTable> for u32 {
    fn from(t: FlatPendingTable) -> Self {
        t as u32
    }
}

impl TryFrom<u32> for FlatPendingTable {
    type Error = ();

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(FlatPendingTable::Snapshots),
            1 => Ok(FlatPendingTable::Wal),
            _ => Err(()),
        }
    }
}

impl From<FlatPendingTable> for &'static str {
    fn from(t: FlatPendingTable) -> Self {
        match t {
            FlatPendingTable::Snapshots => "pending_snapshots",
            FlatPendingTable::Wal => "pending_wal",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_column_ids() {
        for (i, table) in HISTORICAL_TABLES.iter().enumerate() {
            assert_eq!(u32::from(*table), i as u32);
            assert_eq!(FlatHistoricalTable::try_from(i as u32), Ok(*table));
        }
        assert!(FlatHistoricalTable::try_from(HISTORICAL_TABLES.len() as u32).is_err());
        for i in 0..FlatPendingTable::num_tables() {
            assert_eq!(u32::from(FlatPendingTable::try_from(i).unwrap()), i);
        }
        assert!(FlatPendingTable::try_from(2).is_err());
    }
}
