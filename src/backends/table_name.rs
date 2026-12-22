use std::{any::Any, sync::Arc};

use super::{impls::kvdb_rocksdb::CacheMetrics, write_schema::GenericWriteOperation};

pub trait TableNameTrait:
    Send + Sync + 'static + Copy + Into<u32> + Into<&'static str> + TryFrom<u32, Error = ()>
{
    /// Returns the total number of Column Families in the Historical DB.
    /// This value can be used directly to configure a RocksDB instance.
    fn num_tables() -> u32;

    /// Columns `0..num_budgeted_tables()` share the memory budget of the db;
    /// the rest are small tables with a small fixed budget each.
    fn num_budgeted_tables() -> u32 {
        Self::num_tables()
    }

    /// The memory budget of column `col_id`, in MiB. RocksDB sizes the write
    /// buffers of the column from it (a quarter of it each), and the block
    /// cache of the db from the sum over all columns (a third of it). By
    /// default the budgeted columns share 8 GiB and the others get 8 MiB.
    fn column_memory_budget_mib(col_id: u32) -> usize {
        const TOTAL_MEMORY_BUDGET: usize = 8 * 1024;
        const SMALL_COLUMN_MEMORY_BUDGET: usize = 8;
        if col_id < Self::num_budgeted_tables() {
            TOTAL_MEMORY_BUDGET / Self::num_budgeted_tables() as usize
        } else {
            SMALL_COLUMN_MEMORY_BUDGET
        }
    }

    /// The WAL size, in MiB, past which RocksDB flushes the columns that hold
    /// its oldest file. `None`: RocksDB's default, four times the write
    /// buffers of all columns.
    fn max_total_wal_size_mib() -> Option<u64> {
        None
    }

    /// Whether column `col_id` is read by point lookups of keys spread over
    /// the whole table: RocksDB then stores it in small uncompressed blocks
    /// and keeps a bloom filter in each memtable, so that a lookup decodes
    /// less of a block it misses and skips the memtables without the key.
    fn is_point_read_column(_col_id: u32) -> bool {
        false
    }

    fn get_cache_size_for_col(cache_any: &dyn Any, col_id: u32) -> String;

    /// Returns the cache capacity for a given column, if it is cacheable.
    ///
    /// Returns `Some(capacity)` if the column should be cached,
    /// or `None` if it is not cacheable.
    fn get_cache_capacity(col_id: u32) -> Option<usize>;

    /// Applies the appropriate cache update policy for a given column.
    fn apply_cache_update_policy(
        col_id: u32,
        op: &dyn GenericWriteOperation<Self>,
        cache_any: &Arc<dyn Any + Send + Sync>,
        metrics: &Arc<CacheMetrics>,
    ) where
        Self: Sized;
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum MockTableName {
    MockTable1,
    MockTable2,
    MockTable3,
}

#[cfg(test)]
impl TableNameTrait for MockTableName {
    fn num_tables() -> u32 {
        3
    }

    fn get_cache_size_for_col(_cache_any: &dyn Any, _col_id: u32) -> String {
        "N/A".to_string()
    }

    fn get_cache_capacity(col_id: u32) -> Option<usize> {
        None
    }

    fn apply_cache_update_policy(
        _col_id: u32,
        _op: &dyn GenericWriteOperation<Self>,
        _cache_any: &Arc<dyn Any + Send + Sync>,
        _metrics: &Arc<CacheMetrics>,
    ) where
        Self: Sized,
    {
    }
}

#[cfg(test)]
impl From<MockTableName> for u32 {
    fn from(t: MockTableName) -> Self {
        use MockTableName::*;
        match t {
            MockTable1 => 0,
            MockTable2 => 1,
            MockTable3 => 2,
        }
    }
}

#[cfg(test)]
impl TryFrom<u32> for MockTableName {
    type Error = ();

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        use MockTableName::*;
        match value {
            0 => Ok(MockTable1),
            1 => Ok(MockTable2),
            2 => Ok(MockTable3),
            _ => Err(()),
        }
    }
}

#[cfg(test)]
impl From<MockTableName> for &'static str {
    fn from(t: MockTableName) -> Self {
        use MockTableName::*;
        match t {
            MockTable1 => "mock_table1",
            MockTable2 => "mock_table2",
            MockTable3 => "mock_table3",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mock_get_cache_capacity_exhaustive() {
        // Test valid col_id
        for i in 0..MockTableName::num_tables() {
            let table_name = MockTableName::try_from(i).unwrap();

            assert_eq!(
                MockTableName::get_cache_capacity(i),
                None,
                "get_cache_capacity should be None for all MockTableName variants, but was Some for {:?} (col_id {})",
                table_name,
                i
            );
        }

        // Test invalid col_id
        assert_eq!(
            MockTableName::get_cache_capacity(99),
            None,
            "get_cache_capacity should return None for an invalid col_id on MockTableName"
        );
    }
}
