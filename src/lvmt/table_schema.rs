use super::{
    table_name::{HistoricalTableName, PendingTableName, VersionedKVName},
    types::{AllocationKeyInfo, AmtId, AmtNodeId, CurvePointWithVersion, LvmtValue},
};
use crate::middlewares::table_schema::VersionedKeyValueSchema;

/// An LVMT schema, stored in the tables of `VersionedKVName::$name`.
macro_rules! define_key_value_schema {
    ($type:ident, table: $name:ident, key: $key:ty, value: $value:ty $(,)?) => {
        #[derive(Clone, Copy, Debug)]
        pub struct $type;

        impl VersionedKeyValueSchema for $type {
            type HistoricalTableName = HistoricalTableName;
            const HISTORY_CHANGE_TABLE: HistoricalTableName =
                HistoricalTableName::HistoryChange(VersionedKVName::$name);
            const HISTORY_INDEX_TABLE: HistoricalTableName =
                HistoricalTableName::HistoryIndex(VersionedKVName::$name);

            type PendingTableName = PendingTableName;
            const PENDING_SNAPSHOT_TABLE: PendingTableName =
                PendingTableName::Snapshots(VersionedKVName::$name);
            const PENDING_WAL_TABLE: PendingTableName =
                PendingTableName::Wal(VersionedKVName::$name);

            type Key = $key;
            type Value = $value;
        }
    };
}

define_key_value_schema! {
    FlatKeyValue,
    table: FlatKV,
    key: Box<[u8]>,
    value: LvmtValue,
}

define_key_value_schema! {
    AmtNodes,
    table: AmtNode,
    key: AmtId,
    value: CurvePointWithVersion,
}

define_key_value_schema! {
    SlotAllocations,
    table: SlotAllocation,
    key: AmtNodeId,
    value: AllocationKeyInfo,
}
