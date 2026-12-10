use super::{
    super::{Decode, Encode, PendingKeyValueSchema, TableSchema},
    snapshot_key::SnapshotKey,
    snapshot_value::SnapshotValue,
    wal_key::WalKey,
    wal_value::WalValue,
};

#[derive(Clone, Copy)]
pub struct SnapshotsTable<S: PendingKeyValueSchema>(S);

impl<S: PendingKeyValueSchema> TableSchema for SnapshotsTable<S>
where
    SnapshotValue<S>: Encode + Decode + ToOwned<Owned = SnapshotValue<S>>,
{
    type TableName = S::TableName;
    const NAME: S::TableName = S::SNAPSHOT_TABLE;
    type Key = SnapshotKey<S>;
    type Value = SnapshotValue<S>;
}

#[derive(Clone, Copy)]
pub struct WalTable<S: PendingKeyValueSchema>(S);

impl<S: PendingKeyValueSchema> TableSchema for WalTable<S> {
    type TableName = S::TableName;
    const NAME: S::TableName = S::WAL_TABLE;
    type Key = WalKey<S>;
    type Value = WalValue<S>;
}
