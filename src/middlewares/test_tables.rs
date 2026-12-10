//! The tables of the middleware's own tests: a historical database and a
//! pending database, holding one versioned key-value schema.

use std::{any::Any, sync::Arc};

use crate::backends::{CacheMetrics, GenericWriteOperation, TableNameTrait};

use super::HistoricalTables;

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum TestHistoricalTable {
    CommitID,
    HistoryNumber,
    ReadableRange,
    HistoryChange,
    HistoryIndex,
}

impl HistoricalTables for TestHistoricalTable {
    const COMMIT_ID: Self = TestHistoricalTable::CommitID;
    const HISTORY_NUMBER: Self = TestHistoricalTable::HistoryNumber;
    const READABLE_RANGE: Self = TestHistoricalTable::ReadableRange;
}

impl TableNameTrait for TestHistoricalTable {
    fn num_tables() -> u32 {
        5
    }

    fn get_cache_size_for_col(_cache_any: &dyn Any, _col_id: u32) -> String {
        "N/A".to_string()
    }

    /// The commit ids and the history indices are cached, so that the tests
    /// go through the cache.
    fn get_cache_capacity(col_id: u32) -> Option<usize> {
        match TestHistoricalTable::try_from(col_id) {
            Ok(TestHistoricalTable::CommitID) => Some(1_000),
            Ok(TestHistoricalTable::HistoryIndex) => Some(10_000),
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

impl From<TestHistoricalTable> for u32 {
    fn from(t: TestHistoricalTable) -> Self {
        t as u32
    }
}

impl TryFrom<u32> for TestHistoricalTable {
    type Error = ();

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        use TestHistoricalTable::*;
        [
            CommitID,
            HistoryNumber,
            ReadableRange,
            HistoryChange,
            HistoryIndex,
        ]
        .get(value as usize)
        .copied()
        .ok_or(())
    }
}

impl From<TestHistoricalTable> for &'static str {
    fn from(t: TestHistoricalTable) -> Self {
        use TestHistoricalTable::*;
        match t {
            CommitID => "commit_id",
            HistoryNumber => "history_number",
            ReadableRange => "readable_range",
            HistoryChange => "history_change",
            HistoryIndex => "history_index",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum TestPendingTable {
    Snapshots,
    Wal,
}

impl TableNameTrait for TestPendingTable {
    fn num_tables() -> u32 {
        2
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

impl From<TestPendingTable> for u32 {
    fn from(t: TestPendingTable) -> Self {
        t as u32
    }
}

impl TryFrom<u32> for TestPendingTable {
    type Error = ();

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(TestPendingTable::Snapshots),
            1 => Ok(TestPendingTable::Wal),
            _ => Err(()),
        }
    }
}

impl From<TestPendingTable> for &'static str {
    fn from(t: TestPendingTable) -> Self {
        match t {
            TestPendingTable::Snapshots => "pending_snapshots",
            TestPendingTable::Wal => "pending_wal",
        }
    }
}

/// The table items of a `VersionedKeyValueSchema` stored in the test tables.
macro_rules! test_schema_tables {
    () => {
        type HistoricalTableName = $crate::middlewares::test_tables::TestHistoricalTable;
        const HISTORY_CHANGE_TABLE: Self::HistoricalTableName =
            $crate::middlewares::test_tables::TestHistoricalTable::HistoryChange;
        const HISTORY_INDEX_TABLE: Self::HistoricalTableName =
            $crate::middlewares::test_tables::TestHistoricalTable::HistoryIndex;
        type PendingTableName = $crate::middlewares::test_tables::TestPendingTable;
        const PENDING_SNAPSHOT_TABLE: Self::PendingTableName =
            $crate::middlewares::test_tables::TestPendingTable::Snapshots;
        const PENDING_WAL_TABLE: Self::PendingTableName =
            $crate::middlewares::test_tables::TestPendingTable::Wal;
    };
}
pub(crate) use test_schema_tables;
