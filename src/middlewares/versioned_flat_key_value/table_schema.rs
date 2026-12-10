use std::{fmt::Debug, hash::Hash};

use crate::{
    backends::{
        serde::{Decode, Encode},
        TableKey, TableNameTrait, TableSchema, TableValue,
    },
    middlewares::HistoricalTables,
    traits::{KeyValueStoreIterable, KeyValueStoreRead},
};

use super::{history_indices::HistoryIndices, HistoryChangeKey, HistoryIndexKey};

pub trait VersionedKeyValueSchema: 'static + Copy + Send + Sync + Debug
where
    HistoryChangeKey<Self::Key>: TableKey,
    HistoryIndexKey<Self::Key>: TableKey,
{
    /// The table names of the historical database the schema is stored in.
    type HistoricalTableName: HistoricalTables;
    /// The table of the schema's historical changes (see [`HistoryChangeTable`]).
    const HISTORY_CHANGE_TABLE: Self::HistoricalTableName;
    /// The table of the schema's history indices (see [`HistoryIndicesTable`]).
    const HISTORY_INDEX_TABLE: Self::HistoricalTableName;

    /// The table names of the pending database the schema is persisted in.
    type PendingTableName: TableNameTrait;
    /// The table of the schema's pending snapshots.
    const PENDING_SNAPSHOT_TABLE: Self::PendingTableName;
    /// The table of the schema's pending write-ahead log.
    const PENDING_WAL_TABLE: Self::PendingTableName;

    type Key: TableKey + ToOwned<Owned = Self::Key> + Clone + Hash;
    type Value: TableValue + ToOwned<Owned = Self::Value> + Clone + Eq + Encode + Decode;

    /// Whether some values of the schema are tombstones: values the schema's
    /// user reads as "no value". The middleware never stores a deletion (see
    /// [`super::truncate_history_from`]); a schema whose keys can be deleted
    /// stores a tombstone instead, which [`super::gc_history_below`] reclaims.
    const HAS_TOMBSTONES: bool = false;

    /// Whether `value` is a tombstone; only called if [`Self::HAS_TOMBSTONES`].
    fn is_tombstone(_value: &Self::Value) -> bool {
        false
    }
}

/// Marker for keys whose `Ord` agrees with the byte order of their `Encode` output.
///
/// Range scans merge the pending part (a `BTreeMap` ordered by `Ord`) with the
/// historical part (a database ordered by encoded bytes), so the two orders must
/// coincide; in particular a key must sort before every key it is a proper prefix of.
pub trait EncodingOrderedKey {}

impl EncodingOrderedKey for Box<[u8]> {}

#[derive(Clone, Copy)]
pub struct HistoryChangeTable<T: VersionedKeyValueSchema>(T);

impl<T: VersionedKeyValueSchema> TableSchema for HistoryChangeTable<T> {
    type TableName = T::HistoricalTableName;
    const NAME: T::HistoricalTableName = T::HISTORY_CHANGE_TABLE;
    type Key = HistoryChangeKey<T::Key>;
    type Value = T::Value;
}

#[derive(Clone, Copy)]
pub struct HistoryIndicesTable<T: VersionedKeyValueSchema>(T);

impl<T: VersionedKeyValueSchema> TableSchema for HistoryIndicesTable<T> {
    type TableName = T::HistoricalTableName;
    const NAME: T::HistoricalTableName = T::HISTORY_INDEX_TABLE;
    type Key = HistoryIndexKey<T::Key>;
    type Value = HistoryIndices<T::Value>;
}

pub type KeyValueSnapshotRead<'a, T> = dyn 'a
    + KeyValueStoreRead<<T as VersionedKeyValueSchema>::Key, <T as VersionedKeyValueSchema>::Value>;

pub type KeyValueSnapshotIterable<'a, T> = dyn 'a
    + KeyValueStoreIterable<
        <T as VersionedKeyValueSchema>::Key,
        <T as VersionedKeyValueSchema>::Value,
    >;
