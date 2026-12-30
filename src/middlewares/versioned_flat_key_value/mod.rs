#[cfg(fuzzing)]
pub mod history_indices;

#[cfg(not(fuzzing))]
mod history_indices;

mod history_indices_cache;
mod history_scan;
mod manager_impl;

#[cfg(fuzzing)]
pub mod pending_part;

#[cfg(not(fuzzing))]
mod pending_part;

mod serde;
pub mod table_schema;
#[cfg(any(test, fuzzing))]
pub mod tests;
#[cfg(test)]
mod gc_tests;
#[cfg(test)]
mod truncate_tests;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

pub use history_indices::{BitmapValidationError, PushError};
pub use history_scan::scan_history;
pub use manager_impl::SnapshotView;
use nonempty::NonEmpty;
#[cfg(test)]
pub use pending_part::{pending_cleanup_test_hooks, snapshot_heights};
pub use pending_part::TreeWithTracker;
pub use pending_part::{
    pending_schema::{PendingKeyValueConfig, RecoverMap},
    primitives_clear_pending_in_batches, primitives_clear_pending_schema,
    primitives_gc_until_height, PENDING_CLEANUP_RECORDS_PER_BATCH,
    primitives_initialize_empty_schema, primitives_recover_schema,
    primitives_verify_no_newer_records, primitives_verify_schema_is_empty, BootstrapError,
    CurrentPrune, DeferredSnapshot, Garbage, PendingError, RecoveryError, RootChanged,
    SnapshotReadError, CHANGE_ROOTS_PER_SNAPSHOT,
};

#[cfg(any(test, fuzzing))]
pub use tests::{
    clear_dir, clear_dir_then_create, gen_random_commit_id, gen_updates, get_rng_for_test,
};

use self::history_indices::{HistoryIndices, LATEST};
use self::history_indices_cache::HistoryIndexCache;
use self::table_schema::{HistoryChangeTable, HistoryIndicesTable, VersionedKeyValueSchema};
pub use pending_part::VersionedMap;

use super::commit_id_schema::{
    readable_range_containing, HistoryNumberSchema, ReadableRangeSchema,
};
use super::ChangeKey;
use super::{CommitIDSchema, HistoricalTables};
use crate::backends::{serde::Encode, DatabaseTrait, TableRead, TableReader, WriteSchemaTrait};
use crate::errors::Result;
use crate::middlewares::commit_id_schema::{height_to_history_number, history_number_to_height};
use crate::middlewares::{CommitID, HistoryNumber, KeyValueStoreBulks};
use crate::traits::KeyValueStoreBulksTrait;
use crate::StorageError;

pub type VersionedStoreCache<Schema, P> = VersionedMap<PendingKeyValueConfig<Schema, CommitID>, P>;

/// Key for accessing version history records in storage.
///
/// Consists of two components:
/// 1. The database `key` being tracked
/// 2. A version specifier which is either:
///    - `LATEST` for the latest (mutable) record
///    - An `end_version_number` for a previous (immutable) record
///
/// Used in conjunction with [`history_indices::HistoryIndices`] to maintain version history through chained records.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
pub struct HistoryIndexKey<K: Clone>(K, HistoryNumber);

impl<K: Clone> HistoryIndexKey<K> {
    pub fn key(&self) -> &K {
        &self.0
    }

    /// The version specifier: the end of a previous record, or [`LATEST`].
    pub fn end(&self) -> HistoryNumber {
        self.1
    }
}

pub type HistoryChangeKey<K> = ChangeKey<HistoryNumber, K>;

impl<K: Clone> HistoryIndexKey<K> {
    /// The key of the latest record of `key`. Test-only.
    #[cfg(test)]
    pub fn latest_of(key: K) -> Self {
        Self(key, LATEST)
    }

    pub fn is_latest(&self) -> bool {
        self.1 == LATEST
    }
}

/// # Atomicity Guarantee
///
/// When performing a single logical operation that spans multiple `VersionedKeyValueSchema`
/// types (i.e., different `T`s), the caller holds the responsibility for ensuring
/// the atomicity of the database write.
///
/// To achieve this, all writes related to that operation **must** be submitted via the
/// **same** `pending_write_schema` instance provided to the functions of this store.
pub struct VersionedStore<
    'cache,
    'db,
    T: VersionedKeyValueSchema,
    P: DatabaseTrait<T::PendingTableName>,
> {
    pending_part: &'cache mut VersionedMap<PendingKeyValueConfig<T, CommitID>, P>,
    history_index_table: TableReader<'db, HistoryIndicesTable<T>>,
    commit_id_table: TableReader<'db, CommitIDSchema<T::HistoricalTableName>>,
    history_number_table: TableReader<'db, HistoryNumberSchema<T::HistoricalTableName>>,
    change_history_table: KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
    readable_range_table: TableReader<'db, ReadableRangeSchema<T::HistoricalTableName>>,
}

/// Read-only variant of [`VersionedStore`] that holds a shared reference to the pending part.
///
/// This enables concurrent read access when the outer storage is protected by an `RwLock`.
pub struct VersionedStoreReader<
    'cache,
    'db,
    T: VersionedKeyValueSchema,
    P: DatabaseTrait<T::PendingTableName>,
> {
    pending_part: PendingPartRef<'cache, T, P>,
    history_index_table: TableReader<'db, HistoryIndicesTable<T>>,
    commit_id_table: TableReader<'db, CommitIDSchema<T::HistoricalTableName>>,
    history_number_table: TableReader<'db, HistoryNumberSchema<T::HistoricalTableName>>,
    change_history_table: KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
    readable_range_table: TableReader<'db, ReadableRangeSchema<T::HistoricalTableName>>,
}

/// The pending part a [`VersionedStoreReader`] reads: the store's, or none, for
/// a reader of historical commits that holds no borrow of the store (see
/// [`VersionedStoreReader::without_pending_part`]). Without one, no commit is
/// pending, the historical tip is the one given, and every historical read
/// takes the lookup of a previous version, which is right at any historical
/// commit, also while the tip moves up.
enum PendingPartRef<'cache, T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>> {
    Shared(&'cache VersionedMap<PendingKeyValueConfig<T, CommitID>, P>),
    Without { tip: Option<(CommitID, u64)> },
}

impl<T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>> Clone
    for PendingPartRef<'_, T, P>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>> Copy
    for PendingPartRef<'_, T, P>
{
}

impl<'cache, T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>>
    PendingPartRef<'cache, T, P>
{
    fn shared(&self) -> Option<&'cache VersionedMap<PendingKeyValueConfig<T, CommitID>, P>> {
        match self {
            PendingPartRef::Shared(map) => Some(map),
            PendingPartRef::Without { .. } => None,
        }
    }

    fn contains_commit_id(&self, commit: &CommitID) -> bool {
        self.shared()
            .is_some_and(|map| map.contains_commit_id(commit))
    }

    fn get_height_of_commit(&self, commit: &CommitID) -> Option<u64> {
        self.shared()?.get_height_of_commit(commit)
    }

    /// The historical tip.
    fn get_parent_of_root(&self) -> Option<CommitID> {
        match self {
            PendingPartRef::Shared(map) => map.get_parent_of_root(),
            PendingPartRef::Without { tip } => tip.map(|(commit, _)| commit),
        }
    }

    /// Whether `commit` is the tip of a store's pending part, so that reads at
    /// it may take a key's latest record directly.
    fn is_latest(&self, commit: &CommitID) -> bool {
        matches!(self, PendingPartRef::Shared(map) if map.get_parent_of_root() == Some(*commit))
    }

    fn get_height_of_root(&self) -> u64 {
        match self {
            PendingPartRef::Shared(map) => map.get_height_of_root(),
            PendingPartRef::Without { tip } => tip.map_or(0, |(_, height)| height + 1),
        }
    }

    fn checkout_current(&self, commit: CommitID) -> pending_part::pending_schema::Result<()> {
        match self.shared() {
            Some(map) => map.checkout_current(commit),
            None => Err(PendingError::CommitIDNotFound(format!("{:?}", commit))),
        }
    }
}

impl<'cache, 'db, T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>>
    VersionedStore<'cache, 'db, T, P>
{
    pub fn is_in_historical_part(&self, commit: &CommitID) -> Result<bool> {
        if self.commit_id_table.get(commit)?.is_some() {
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// See [`VersionedStoreReader::query_commit_existence`].
    pub fn query_commit_existence(&self, commit: &CommitID) -> Result<bool> {
        self.as_reader().query_commit_existence(commit)
    }

    /// See [`VersionedStoreReader::readable_range_of`].
    pub fn readable_range_of(&self, commit: &CommitID) -> Result<Option<(u64, u64)>> {
        self.as_reader().readable_range_of(commit)
    }

    pub fn get_height_of_root(&self) -> u64 {
        self.pending_part.get_height_of_root()
    }

    /// The ids of all pending commits, in no particular order.
    pub fn pending_commit_ids(&self) -> Vec<CommitID> {
        self.pending_part.pending_commit_ids()
    }

    /// A read-only view sharing this store's pending part and tables.
    pub fn as_reader(&self) -> VersionedStoreReader<'_, 'db, T, P> {
        VersionedStoreReader {
            pending_part: PendingPartRef::Shared(&*self.pending_part),
            history_index_table: self.history_index_table.clone(),
            commit_id_table: self.commit_id_table.clone(),
            history_number_table: self.history_number_table.clone(),
            change_history_table: self.change_history_table.clone(),
            readable_range_table: self.readable_range_table.clone(),
        }
    }

    /// See [`VersionedStoreReader::get_latest_historical_commit`].
    pub fn get_latest_historical_commit(&self) -> Option<CommitID> {
        self.as_reader().get_latest_historical_commit()
    }

    /// See [`VersionedStoreReader::get_pending_path_changes`].
    pub fn get_pending_path_changes(
        &self,
        commit: &CommitID,
        filter: impl Fn(&T::Key) -> bool,
    ) -> Result<Option<HashMap<T::Key, Option<T::Value>>>> {
        self.as_reader().get_pending_path_changes(commit, filter)
    }

    /// See [`VersionedStoreReader::get_commit_height`].
    pub fn get_commit_height(&self, commit: &CommitID) -> Result<Option<u64>> {
        self.as_reader().get_commit_height(commit)
    }

    /// See [`VersionedStoreReader::get_ancestor_at_height`].
    pub fn get_ancestor_at_height(&self, commit: &CommitID, height: u64) -> Result<CommitID> {
        self.as_reader().get_ancestor_at_height(commit, height)
    }

    /// See [`VersionedStoreReader::get_historical_changes_by_number`].
    pub(crate) fn get_historical_changes_by_number(
        &self,
        history_number: HistoryNumber,
        from: T::Key,
    ) -> Result<Vec<(T::Key, T::Value)>> {
        self.as_reader()
            .get_historical_changes_by_number(history_number, from)
    }

    /// See [`VersionedStoreReader::get_historical_commit_changes`].
    pub(crate) fn get_historical_commit_changes(
        &self,
        commit: &CommitID,
        from: T::Key,
    ) -> Result<Vec<(T::Key, T::Value)>> {
        self.as_reader().get_historical_commit_changes(commit, from)
    }

    pub fn checkout_current(&self, commit: CommitID) -> Result<()> {
        Ok(self.pending_part.checkout_current(commit)?)
    }

    /// # Atomicity
    /// To ensure atomicity when writing to multiple schemas, see the main documentation
    /// on [`VersionedStore`].
    pub fn make_pivot(
        &mut self,
        commit_id: CommitID,
        pending_write_schema: &P::WriteSchema,
    ) -> Result<bool> {
        Ok(self
            .pending_part
            .make_pivot(commit_id, pending_write_schema)?)
    }

    pub fn new<D: DatabaseTrait<T::HistoricalTableName>>(
        db: Arc<D>,
        pending_part: &'cache mut VersionedMap<PendingKeyValueConfig<T, CommitID>, P>,
    ) -> Result<Self> {
        let history_index_table = db.view::<HistoryIndicesTable<T>>()?;
        let commit_id_table = db.view::<CommitIDSchema<T::HistoricalTableName>>()?;
        let history_number_table = db.view::<HistoryNumberSchema<T::HistoricalTableName>>()?;
        let change_history_table = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<T>>()?);
        let readable_range_table = db.view::<ReadableRangeSchema<T::HistoricalTableName>>()?;

        let versioned_store = VersionedStore {
            pending_part,
            history_index_table,
            commit_id_table,
            history_number_table,
            change_history_table,
            readable_range_table,
        };

        Ok(versioned_store)
    }

    /// # Atomicity
    /// To ensure atomicity when writing to multiple schemas, see the main documentation
    /// on [`VersionedStore`].
    pub fn add_to_pending_part(
        &mut self,
        parent_commit: Option<CommitID>,
        commit: CommitID,
        updates: impl IntoIterator<Item = (T::Key, Option<T::Value>)>,
        pending_write_schema: &P::WriteSchema,
    ) -> Result<()> {
        if self.commit_id_table.get(&commit)?.is_some() {
            return Err(StorageError::CommitIdAlreadyExistsInHistory);
        }

        Ok(self
            .pending_part
            .add_node(updates, commit, parent_commit, pending_write_schema)?)
    }

    pub(crate) fn get_history_number_by_commit_id(
        &self,
        commit: CommitID,
    ) -> Result<HistoryNumber> {
        if let Some(value) = self.commit_id_table.get(&commit)? {
            Ok(value.into_owned())
        } else {
            Err(StorageError::CommitIDNotFound)
        }
    }

    /// See [`get_last_modified`].
    pub fn get_with_last_modified(
        &self,
        commit: &CommitID,
        key: &T::Key,
    ) -> Result<Option<(CommitID, Option<T::Value>)>> {
        self.as_reader().get_with_last_modified(commit, key)
    }

    fn get_historical_part(
        &self,
        query_version_number: HistoryNumber,
        key: &T::Key,
        is_latest: bool,
    ) -> Result<Option<T::Value>> {
        if is_latest {
            get_versioned_key_latest(
                query_version_number,
                key,
                &self.history_index_table,
                &self.change_history_table,
            )
        } else {
            get_versioned_key_previous(
                query_version_number,
                key,
                &self.history_index_table,
                &self.change_history_table,
            )
        }
    }
}

impl<'cache, T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>>
    VersionedStoreReader<'cache, '_, T, P>
{
    /// The latest historical commit (the parent of the pending root), if any.
    pub fn get_latest_historical_commit(&self) -> Option<CommitID> {
        self.pending_part.get_parent_of_root()
    }

    /// If `commit` is in the pending part, returns the value as of `commit` (`None`
    /// if deleted) of every key accepted by `filter` that is modified on the pending
    /// path from the pending root to `commit`. Keys not in the result have their
    /// value at [`Self::get_latest_historical_commit`].
    ///
    /// Unlike a pending [`SnapshotView`], this does not check out `commit`, so it
    /// leaves the shared current state alone. Returns `Ok(None)` if `commit` is not
    /// in the pending part.
    pub fn get_pending_path_changes(
        &self,
        commit: &CommitID,
        filter: impl Fn(&T::Key) -> bool,
    ) -> Result<Option<HashMap<T::Key, Option<T::Value>>>> {
        let Some(pending_part) = self
            .pending_part
            .shared()
            .filter(|map| map.contains_commit_id(commit))
        else {
            return Ok(None);
        };
        let changes = pending_part.get_path_changes(commit, filter)?;
        Ok(Some(
            changes
                .into_iter()
                .map(|(key, value)| (key, value.into_option()))
                .collect(),
        ))
    }

    /// Like [`Self::get_pending_path_changes`], for the keys in `range`, in
    /// key order; read from the checked-out state if `commit` is checked out.
    /// The checkout is not changed.
    pub fn get_pending_path_changes_in_range(
        &self,
        commit: &CommitID,
        range: impl std::ops::RangeBounds<T::Key>,
    ) -> Result<Option<BTreeMap<T::Key, Option<T::Value>>>> {
        let Some(pending_part) = self
            .pending_part
            .shared()
            .filter(|map| map.contains_commit_id(commit))
        else {
            return Ok(None);
        };
        let changes = pending_part.get_path_changes_in_range(commit, range)?;
        Ok(Some(
            changes
                .into_iter()
                .map(|(key, value)| (key, value.into_option()))
                .collect(),
        ))
    }

    /// The history number of `commit`, if it is a historical commit.
    pub fn get_history_number(&self, commit: &CommitID) -> Result<Option<HistoryNumber>> {
        Ok(self.commit_id_table.get(commit)?.map(|n| n.into_owned()))
    }

    /// The parent of the pending root: the latest historical commit, if any.
    pub fn get_parent_of_root(&self) -> Option<CommitID> {
        self.pending_part.get_parent_of_root()
    }

    /// The historical commit with the given history number, if any.
    pub(crate) fn get_commit_id_by_history_number(
        &self,
        history_number: HistoryNumber,
    ) -> Result<Option<CommitID>> {
        Ok(self
            .history_number_table
            .get(&history_number)?
            .map(|c| c.into_owned()))
    }

    /// The height of `commit` (pending or historical), or `None` if unknown.
    pub fn get_commit_height(&self, commit: &CommitID) -> Result<Option<u64>> {
        if let Some(height) = self.pending_part.get_height_of_commit(commit) {
            return Ok(Some(height));
        }
        Ok(self
            .commit_id_table
            .get(commit)?
            .map(|n| history_number_to_height(n.into_owned())))
    }

    /// The ancestor-or-self of `commit` at `height`. `commit` must be known and
    /// `height` no greater than its height.
    pub fn get_ancestor_at_height(&self, commit: &CommitID, height: u64) -> Result<CommitID> {
        if let Some(pending_part) = self.pending_part.shared() {
            if pending_part.contains_commit_id(commit) && height >= self.get_height_of_root() {
                return Ok(pending_part.get_ancestor_commit_at_height(height, *commit)?);
            }
        }
        let own = self
            .get_commit_height(commit)?
            .ok_or(StorageError::CommitIDNotFound)?;
        if height > own {
            return Err(StorageError::CommitIDNotFound);
        }
        // Below the pending root, every chain goes through the historical part.
        self.get_commit_id_by_history_number(height_to_history_number(height))?
            .ok_or(StorageError::CommitIDNotFound)
    }

    /// Like [`Self::get_historical_commit_changes`], by history number.
    pub(crate) fn get_historical_changes_by_number(
        &self,
        history_number: HistoryNumber,
        from: T::Key,
    ) -> Result<Vec<(T::Key, T::Value)>> {
        self.change_history_table.iter_commit(history_number, from)
    }

    /// All `(key, value)` changes written by `commit`, which must be in the
    /// historical part. Deletions are not included (the change table keeps no row
    /// for them). `from` is a key encoding no greater than any key of the schema.
    pub(crate) fn get_historical_commit_changes(
        &self,
        commit: &CommitID,
        from: T::Key,
    ) -> Result<Vec<(T::Key, T::Value)>> {
        let history_number = self.get_history_number_by_commit_id(*commit)?;
        self.change_history_table.iter_commit(history_number, from)
    }

    pub fn is_in_historical_part(&self, commit: &CommitID) -> Result<bool> {
        if self.commit_id_table.get(commit)?.is_some() {
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Whether the state at `commit` is in the store and readable: `commit` is
    /// pending, or historical at a height in a readable range (see
    /// [`ReadableRangeSchema`]).
    pub fn query_commit_existence(&self, commit: &CommitID) -> Result<bool> {
        if self.pending_part.contains_commit_id(commit) {
            return Ok(true);
        }
        Ok(self.readable_range_of(commit)?.is_some())
    }

    /// The readable range of heights `[start, end]` containing `commit`, or
    /// `None` if the state at `commit` is not readable or `commit` is unknown. A
    /// pending commit is in the open range at the top.
    pub fn readable_range_of(&self, commit: &CommitID) -> Result<Option<(u64, u64)>> {
        let height = if let Some(height) = self.pending_part.get_height_of_commit(commit) {
            height
        } else {
            match self.commit_id_table.get(commit)? {
                Some(n) => history_number_to_height(n.into_owned()),
                None => return Ok(None),
            }
        };
        readable_range_containing(&*self.readable_range_table, height)
    }

    /// Errs with [`StorageError::StateUnavailable`] unless the state at the
    /// historical commit `commit`, at `history_number`, is readable.
    pub(super) fn check_readable(
        &self,
        commit: &CommitID,
        history_number: HistoryNumber,
    ) -> Result<()> {
        if self.pending_part.is_latest(commit)
            || readable_range_containing(
                &*self.readable_range_table,
                history_number_to_height(history_number),
            )?
            .is_some()
        {
            Ok(())
        } else {
            Err(StorageError::StateUnavailable(*commit))
        }
    }

    pub fn get_height_of_root(&self) -> u64 {
        self.pending_part.get_height_of_root()
    }

    pub fn checkout_current(&self, commit: CommitID) -> Result<()> {
        Ok(self.pending_part.checkout_current(commit)?)
    }

    pub fn new<D: DatabaseTrait<T::HistoricalTableName>>(
        db: Arc<D>,
        pending_part: &'cache VersionedMap<PendingKeyValueConfig<T, CommitID>, P>,
    ) -> Result<Self> {
        let history_index_table = db.view::<HistoryIndicesTable<T>>()?;
        let commit_id_table = db.view::<CommitIDSchema<T::HistoricalTableName>>()?;
        let history_number_table = db.view::<HistoryNumberSchema<T::HistoricalTableName>>()?;
        let change_history_table = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<T>>()?);
        let readable_range_table = db.view::<ReadableRangeSchema<T::HistoricalTableName>>()?;

        Ok(VersionedStoreReader {
            pending_part: PendingPartRef::Shared(pending_part),
            history_index_table,
            commit_id_table,
            history_number_table,
            change_history_table,
            readable_range_table,
        })
    }

    /// A reader of the historical part alone, holding no borrow of a pending
    /// part: no commit is pending, the historical tip is `tip` (see
    /// [`historical_tip`]), and reads at a historical commit do not depend on
    /// it, so commits and confirmations may go on while the reader is used.
    pub fn without_pending_part<D: DatabaseTrait<T::HistoricalTableName>>(
        db: Arc<D>,
        tip: Option<(CommitID, u64)>,
    ) -> Result<Self> {
        Ok(VersionedStoreReader {
            pending_part: PendingPartRef::Without { tip },
            history_index_table: db.view::<HistoryIndicesTable<T>>()?,
            commit_id_table: db.view::<CommitIDSchema<T::HistoricalTableName>>()?,
            history_number_table: db.view::<HistoryNumberSchema<T::HistoricalTableName>>()?,
            change_history_table: KeyValueStoreBulks::new(db.view::<HistoryChangeTable<T>>()?),
            readable_range_table: db.view::<ReadableRangeSchema<T::HistoricalTableName>>()?,
        })
    }

    /// See [`get_last_modified`].
    pub fn get_with_last_modified(
        &self,
        commit: &CommitID,
        key: &T::Key,
    ) -> Result<Option<(CommitID, Option<T::Value>)>> {
        if !self.pending_part.contains_commit_id(commit) {
            let history_number = self.get_history_number_by_commit_id(*commit)?;
            self.check_readable(commit, history_number)?;
        }
        get_last_modified(
            self.pending_part,
            &self.commit_id_table,
            &self.history_number_table,
            &self.history_index_table,
            &self.change_history_table,
            commit,
            key,
        )
    }

    pub(crate) fn get_history_number_by_commit_id(
        &self,
        commit: CommitID,
    ) -> Result<HistoryNumber> {
        if let Some(value) = self.commit_id_table.get(&commit)? {
            Ok(value.into_owned())
        } else {
            Err(StorageError::CommitIDNotFound)
        }
    }

    pub(crate) fn get_historical_part(
        &self,
        query_version_number: HistoryNumber,
        key: &T::Key,
        is_latest: bool,
    ) -> Result<Option<T::Value>> {
        if is_latest {
            get_versioned_key_latest(
                query_version_number,
                key,
                &self.history_index_table,
                &self.change_history_table,
            )
        } else {
            get_versioned_key_previous(
                query_version_number,
                key,
                &self.history_index_table,
                &self.change_history_table,
            )
        }
    }
}

/// Returns the value for the key at the maximum version_number such that
/// version_number <= the latest_version_number in the historical part.
/// If there is no such version_number, returns `None`.
// # Algorithm Explanation
// - If the lastest record exists, since the latest record has at least one
//   version_number, and all recorded version_numbers are <= latest_version_number,
//   we can always obtain the value from the lastest record.
// - If the latest record does not exists, then there is no record for this key.
// Therefore, there is no need to view previous records.
//
// While an import is written above the historical tip (see
// `confirm_maps_at_heights_to_history`), the latest record of a key it wrote
// has versions above the tip: then the value is found as for a previous version.
fn get_versioned_key_latest<'db, T: VersionedKeyValueSchema>(
    latest_version_number: HistoryNumber,
    key: &T::Key,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
) -> Result<Option<T::Value>> {
    Ok(get_versioned_key_latest_with_version(
        latest_version_number,
        key,
        history_index_table,
        change_history_table,
    )?
    .and_then(|(_, value)| value))
}

/// Returns the value for the key at the maximum version_number such that
/// version_number <= the query_version_number in the historical part.
/// If there is no such version_number, returns `None`.
// # Algorithm Explanation
// Find the record with the minimum version specifier such that the version specifier >= query_version_number.
// Since LATEST >= query_version_number, if no such record, there is no record for this key.
// If there is such record,
// - If there is a previous_record before this record, then the previous_version_specifier < query_version_number,
//   and previous_version_specifier is the start_version_number of this record.
//   I.e., the start_version_number of this record < query_version_number <= the version specifier of this record.
//   Thus, we can always obtain the value from this record.
// - If there is no previous_record before this record, version_number can only be within this record or non-existing.
// Therefore, there is no need to view previous records before this record.
fn get_versioned_key_previous<'db, T: VersionedKeyValueSchema>(
    query_version_number: HistoryNumber,
    key: &T::Key,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
) -> Result<Option<T::Value>> {
    // dbg!(query_version_number, key);
    let range_query_key = HistoryIndexKey(key.clone(), query_version_number);

    // dbg!(&range_query_key);
    // for miao in history_index_table.iter_from_start()? {
    //     dbg!(miao);
    // }
    // dbg!(history_index_table.iter(&range_query_key)?.next());
    match history_index_table.iter(&range_query_key)?.next() {
        None => Ok(None),
        Some(Err(e)) => Err(e.into()),
        Some(Ok((k, _))) if &k.as_ref().0 != key => Ok(None),
        Some(Ok((k, indices))) => {
            let HistoryIndexKey(_, end_history_number) = k.as_ref();
            if let Some(found_version_number) = indices
                .as_ref()
                .last_le(query_version_number, *end_history_number)?
            {
                change_history_table.get_versioned_key(&found_version_number, key)
            } else {
                Ok(None)
            }
        }
    }
}

/// Like [`get_versioned_key_latest`], but also returns the history number at which
/// the returned value was written.
fn get_versioned_key_latest_with_version<'db, T: VersionedKeyValueSchema>(
    latest_version_number: HistoryNumber,
    key: &T::Key,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
) -> Result<Option<(HistoryNumber, Option<T::Value>)>> {
    let range_query_key = HistoryIndexKey(key.clone(), LATEST);
    let Some(history_indices) = history_index_table.get(&range_query_key)? else {
        return Ok(None);
    };
    let history_indices = history_indices.into_owned();
    if let HistoryIndices::Latest {
        start_version_number,
        range_encoding,
        ..
    } = &history_indices
    {
        if start_version_number + range_encoding.max_offset() > latest_version_number {
            return get_versioned_key_previous_with_version(
                latest_version_number,
                key,
                history_index_table,
                change_history_table,
            );
        }
    }
    Ok(Some(
        history_indices.get_latest_value_with_version(latest_version_number)?,
    ))
}

/// Like [`get_versioned_key_previous`], but also returns the history number at which
/// the returned value was written (the value is `None` if that change deleted the key).
///
/// A version whose change row is missing reads as `None`, not as an error: a
/// collection of the flat store may remove a tombstone below its floor while a
/// read at the floor or above holds the index record naming it (see
/// `crate::flat`'s collection). Reading `None` there is what the tombstone read.
fn get_versioned_key_previous_with_version<'db, T: VersionedKeyValueSchema>(
    query_version_number: HistoryNumber,
    key: &T::Key,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
) -> Result<Option<(HistoryNumber, Option<T::Value>)>> {
    let range_query_key = HistoryIndexKey(key.clone(), query_version_number);
    match history_index_table.iter(&range_query_key)?.next() {
        None => Ok(None),
        Some(Err(e)) => Err(e.into()),
        Some(Ok((k, _))) if &k.as_ref().0 != key => Ok(None),
        Some(Ok((k, indices))) => {
            let HistoryIndexKey(_, end_history_number) = k.as_ref();
            match indices
                .as_ref()
                .last_le(query_version_number, *end_history_number)?
            {
                Some(found_version_number) => Ok(Some((
                    found_version_number,
                    change_history_table.get_versioned_key(&found_version_number, key)?,
                ))),
                None => Ok(None),
            }
        }
    }
}

/// The latest historical commit and its height, read from the historical db:
/// the parent of the pending root, which the pending part also knows.
pub fn historical_tip<H: HistoricalTables, D: DatabaseTrait<H>>(
    db: &Arc<D>,
) -> Result<Option<(CommitID, u64)>> {
    let table = db.view::<HistoryNumberSchema<H>>()?;
    let last = table.iter_rev_from_end()?.next().transpose()?;
    Ok(last.map(|(n, c)| (c.into_owned(), history_number_to_height(n.into_owned()))))
}

/// Returns the commit at which `key` was last modified as of `commit`, i.e. the
/// closest ancestor-or-self of `commit` that wrote `key`, together with the value
/// written there (`None` if that write deleted the key).
///
/// Returns `Ok(None)` if `key` was never written up to `commit`, and
/// `Err(CommitIDNotFound)` if `commit` is unknown.
#[allow(clippy::too_many_arguments)]
fn get_last_modified<'db, T: VersionedKeyValueSchema, P: DatabaseTrait<T::PendingTableName>>(
    pending_part: PendingPartRef<'_, T, P>,
    commit_id_table: &TableReader<'db, CommitIDSchema<T::HistoricalTableName>>,
    history_number_table: &TableReader<'db, HistoryNumberSchema<T::HistoricalTableName>>,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
    commit: &CommitID,
    key: &T::Key,
) -> Result<Option<(CommitID, Option<T::Value>)>> {
    let history_number_of = |commit: &CommitID| -> Result<HistoryNumber> {
        match commit_id_table.get(commit)? {
            Some(value) => Ok(value.into_owned()),
            None => Err(StorageError::CommitIDNotFound),
        }
    };

    let (history_number, is_latest) = if let Some(map) = pending_part
        .shared()
        .filter(|map| map.contains_commit_id(commit))
    {
        if let Some((modified_at, value)) = map.get_versioned_key_with_commit(commit, key)? {
            return Ok(Some((modified_at, value.into_option())));
        }
        // Not modified in the pending part: fall back to the latest historical version.
        match pending_part.get_parent_of_root() {
            Some(latest_history_commit) => (history_number_of(&latest_history_commit)?, true),
            None => return Ok(None),
        }
    } else {
        let history_number = history_number_of(commit)?;
        (history_number, pending_part.is_latest(commit))
    };

    let found = if is_latest {
        get_versioned_key_latest_with_version(
            history_number,
            key,
            history_index_table,
            change_history_table,
        )?
    } else {
        get_versioned_key_previous_with_version(
            history_number,
            key,
            history_index_table,
            change_history_table,
        )?
    };

    match found {
        None => Ok(None),
        Some((modified_at, value)) => match history_number_table.get(&modified_at)? {
            Some(commit_id) => Ok(Some((commit_id.into_owned(), value))),
            None => Err(StorageError::CorruptedHistoryIndices(format!(
                "history number {} has no commit id",
                modified_at
            ))),
        },
    }
}

/// Collects all exsiting keys in the range of [lower_bound_incl, upper_bound_excl) and their values
/// at the view of `query_version_number`.
fn iter_history_range<'db, T>(
    query_version_number: HistoryNumber,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
    is_latest: bool,
    lower_bound_incl: T::Key,
    upper_bound_excl: Option<T::Key>,
) -> Result<BTreeMap<T::Key, T::Value>>
where
    T: VersionedKeyValueSchema,
{
    let range_query_key = HistoryIndexKey(lower_bound_incl.clone(), 0);
    let (history_index_key, _) = match history_index_table.iter(&range_query_key)?.next() {
        Some(item) => item.unwrap(),
        None => return Ok(BTreeMap::new()),
    };
    let HistoryIndexKey(mut key, _) = history_index_key.as_ref().clone();

    let mut history_map = BTreeMap::new();

    loop {
        // check whether key is in range
        if let Some(ref upper_bound_excl_inner) = upper_bound_excl {
            if &key >= upper_bound_excl_inner {
                break;
            }
        }

        let value = if is_latest {
            get_versioned_key_latest(
                query_version_number,
                &key,
                history_index_table,
                change_history_table,
            )?
        } else {
            get_versioned_key_previous(
                query_version_number,
                &key,
                history_index_table,
                change_history_table,
            )?
        };

        if let Some(existing_value) = value {
            history_map.insert(key.clone(), existing_value);
        }

        let range_query_key = HistoryIndexKey(key.clone(), LATEST);
        let mut find_next_key_iter = history_index_table.iter(&range_query_key)?;

        let this_key = match find_next_key_iter.next().transpose()? {
            Some((this_historical_index_key, _)) => this_historical_index_key.as_ref().0.clone(),
            None => break,
        };
        assert_eq!(this_key, key, "The latest record of a key should exist when there is at least one record of that key.");

        let next_key = match find_next_key_iter.next().transpose()? {
            Some((next_historical_index_key, _)) => next_historical_index_key.0.clone(),
            None => break,
        };
        assert_ne!(next_key, key, "Iterator should have moved to a different key after processing the lastest record for the current key.");

        key = next_key;
    }

    Ok(history_map)
}

fn iter_history<'db, T: VersionedKeyValueSchema>(
    query_version_number: HistoryNumber,
    history_index_table: &TableReader<'db, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'db, HistoryChangeTable<T>>,
    is_latest: bool,
) -> Result<BTreeMap<T::Key, T::Value>> {
    let (history_index_key, _) = match history_index_table.iter_from_start()?.next() {
        Some(item) => item.unwrap(),
        None => return Ok(BTreeMap::new()),
    };

    let HistoryIndexKey(mut key, _) = history_index_key.as_ref().clone();

    let mut history_map = BTreeMap::new();

    loop {
        let value = if is_latest {
            get_versioned_key_latest(
                query_version_number,
                &key,
                history_index_table,
                change_history_table,
            )?
        } else {
            get_versioned_key_previous(
                query_version_number,
                &key,
                history_index_table,
                change_history_table,
            )?
        };

        if let Some(existing_value) = value {
            history_map.insert(key.clone(), existing_value);
        }

        let range_query_key = HistoryIndexKey(key.clone(), LATEST);
        let mut find_next_key_iter = history_index_table.iter(&range_query_key)?;

        let this_key = match find_next_key_iter.next().transpose()? {
            Some((this_historical_index_key, _)) => this_historical_index_key.as_ref().0.clone(),
            None => break,
        };
        assert_eq!(this_key, key, "The latest record of a key should exist when there is at least one record of that key.");

        let next_key = match find_next_key_iter.next().transpose()? {
            Some((next_historical_index_key, _)) => next_historical_index_key.0.clone(),
            None => break,
        };
        assert_ne!(next_key, key, "Iterator should have moved to a different key after processing the lastest record for the current key.");

        key = next_key;
    }

    Ok(history_map)
}

/// # Atomicity
/// To ensure atomicity when writing to multiple schemas, see the main documentation
/// on [`VersionedStore`].
pub fn confirmed_pending_to_history<
    D: DatabaseTrait<T::HistoricalTableName>,
    P: DatabaseTrait<T::PendingTableName>,
    T: VersionedKeyValueSchema,
>(
    historical_db: Arc<D>,
    pending_part: &mut VersionedMap<PendingKeyValueConfig<T, CommitID>, P>,
    new_root_commit_id: CommitID,
    historical_write_schema: &D::WriteSchema,
    pending_write_schema: &P::WriteSchema,
) -> Result<()> {
    let maybe_confirmed_path =
        pending_part.change_root(new_root_commit_id, pending_write_schema)?;

    if let Some(confirmed_path) = maybe_confirmed_path {
        confirm_ids_to_history::<_, D>(
            historical_db.clone(),
            confirmed_path.start_height,
            &confirmed_path.commit_ids,
            historical_write_schema,
        )?;

        confirm_maps_to_history::<D, T>(
            historical_db.clone(),
            confirmed_path.start_height,
            confirmed_path.key_value_maps,
            historical_write_schema,
        )?;
    }

    Ok(())
}

pub fn confirm_maps_to_history<
    D: DatabaseTrait<T::HistoricalTableName>,
    T: VersionedKeyValueSchema,
>(
    db: Arc<D>,
    to_confirm_start_height: u64,
    to_confirm_maps: NonEmpty<HashMap<T::Key, impl Into<Option<T::Value>>>>,
    historical_write_schema: &D::WriteSchema,
) -> Result<()> {
    confirm_maps_at_heights_to_history::<D, T>(
        db,
        to_confirm_maps
            .into_iter()
            .enumerate()
            .map(|(delta_height, map)| (to_confirm_start_height + delta_height as u64, map)),
        historical_write_schema,
    )
}

/// Like [`confirm_maps_to_history`], but each map at a given height, the heights
/// increasing and not necessarily consecutive. Heights in between get no change.
pub fn confirm_maps_at_heights_to_history<
    D: DatabaseTrait<T::HistoricalTableName>,
    T: VersionedKeyValueSchema,
>(
    db: Arc<D>,
    to_confirm_maps: impl IntoIterator<Item = (u64, HashMap<T::Key, impl Into<Option<T::Value>>>)>,
    historical_write_schema: &D::WriteSchema,
) -> Result<()> {
    confirm_maps_at_heights_to_history_noting::<D, T>(
        db,
        to_confirm_maps,
        historical_write_schema,
        |_, _, _, _| {},
    )
}

/// Like [`confirm_maps_at_heights_to_history`], and calls `note` on each
/// change confirmed: its history number, its key, its value, and whether the
/// key had a version before it.
pub fn confirm_maps_at_heights_to_history_noting<
    D: DatabaseTrait<T::HistoricalTableName>,
    T: VersionedKeyValueSchema,
>(
    db: Arc<D>,
    to_confirm_maps: impl IntoIterator<Item = (u64, HashMap<T::Key, impl Into<Option<T::Value>>>)>,
    historical_write_schema: &D::WriteSchema,
    mut note: impl FnMut(HistoryNumber, &T::Key, Option<&T::Value>, bool),
) -> Result<()> {
    let history_index_table = db.view::<HistoryIndicesTable<T>>()?;
    let change_history_table = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<T>>()?);

    let mut history_index_cache = HistoryIndexCache::new();
    let mut previous_height = None;
    for (height, updates) in to_confirm_maps {
        assert!(
            previous_height < Some(height),
            "heights to confirm must increase"
        );
        previous_height = Some(height);
        let history_number = height_to_history_number(height);

        let commit_data = updates
            .into_iter()
            .map(|(k, v)| {
                let value = v.into();
                let had_previous = history_index_cache.insert(
                    k.clone(),
                    value.clone(),
                    history_number,
                    &*history_index_table,
                )?;
                note(history_number, &k, value.as_ref(), had_previous);
                Ok((k, value))
            })
            .collect::<Result<Vec<_>>>()?;

        change_history_table.commit(
            history_number,
            commit_data.into_iter(),
            &historical_write_schema,
        )?;
    }

    let history_indices_table_op = history_index_cache.into_write_batch();
    historical_write_schema
        .write_batch::<HistoryIndicesTable<T>>(history_indices_table_op.into_iter());

    Ok(())
}

/// Removes from the history of `T` every change at history number `first` and
/// above, in one batch: see [`truncate_history_batch`]. `from` is a key encoding
/// no greater than any key of the schema.
///
/// The batch is as large as the changes removed: use
/// [`truncate_history_batch`] where they may be many.
pub fn truncate_history_from<
    D: DatabaseTrait<T::HistoricalTableName>,
    T: VersionedKeyValueSchema,
>(
    db: Arc<D>,
    first: HistoryNumber,
    from: T::Key,
    historical_write_schema: &D::WriteSchema,
) -> Result<()> {
    let unlimited = TruncateLimits {
        rows: usize::MAX,
        bytes: usize::MAX,
    };
    let next = truncate_history_batch::<D, T>(
        &db,
        first,
        ChangeKey::new(first, from),
        unlimited,
        historical_write_schema,
    )?;
    debug_assert!(next.is_none());
    Ok(())
}

/// How much [`truncate_history_batch`] does at most (one change row at least).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TruncateLimits {
    /// Change rows removed.
    pub rows: usize,
    /// Bytes of the index records written again (they hold values): no other
    /// key is looked at once they reach this.
    pub bytes: usize,
}

/// A batch of the removal, from the history of `T`, of every change at history
/// number `first` and above: their change rows, and those versions in the index
/// chains of the keys they changed (a key first written at `first` or above
/// loses its chain). Goes through the change rows from `from` up, within
/// `limits`; returns where the next batch starts, `None` if this is the last.
///
/// The first change row of a key takes all its versions at `first` and above
/// out of its index chain; its other rows, met later, may be left with no
/// version in the index. So between two batches:
/// - the versions below `first` are read as before, by their history number;
/// - nothing may be written at `first` or above until the last batch is
///   committed;
/// - a removal stopped there is done again from `first`, or gone on with.
///
/// The keys to rewrite are found from the change rows, so `T` must never store
/// a deletion (the change table keeps no row for one).
/// All batches together cost time linear in the changes removed and the index
/// records rewritten.
pub fn truncate_history_batch<
    D: DatabaseTrait<T::HistoricalTableName>,
    T: VersionedKeyValueSchema,
>(
    db: &Arc<D>,
    first: HistoryNumber,
    from: HistoryChangeKey<T::Key>,
    limits: TruncateLimits,
    historical_write_schema: &D::WriteSchema,
) -> Result<Option<HistoryChangeKey<T::Key>>> {
    debug_assert!(from.commit() >= first);
    let history_index_table = db.view::<HistoryIndicesTable<T>>()?;
    let change_rows = db.view::<HistoryChangeTable<T>>()?;
    let change_history_table = KeyValueStoreBulks::new(change_rows.clone());

    // The keys whose chains are cut in this batch: `db` does not show it yet.
    let mut cut = BTreeSet::new();
    let (mut rows, mut bytes) = (0, 0);
    for item in change_rows.iter(&from)? {
        let row = item?.0.into_owned();
        if rows > 0 && (rows >= limits.rows || bytes >= limits.bytes) {
            return Ok(Some(row));
        }
        rows += 1;
        if !cut.contains(row.key()) {
            bytes += truncate_key_from::<D, T>(
                &history_index_table,
                &change_history_table,
                row.key(),
                first,
                historical_write_schema,
            )?;
            cut.insert(row.key().clone());
        }
        historical_write_schema.write::<HistoryChangeTable<T>>((Cow::Owned(row), None));
    }
    Ok(None)
}

/// Takes the versions of `key` at history number `first` and above out of its
/// index chain, if it has any. Returns the bytes of the index records written.
fn truncate_key_from<D: DatabaseTrait<T::HistoricalTableName>, T: VersionedKeyValueSchema>(
    history_index_table: &TableReader<'_, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'_, HistoryChangeTable<T>>,
    key: &T::Key,
    first: HistoryNumber,
    historical_write_schema: &D::WriteSchema,
) -> Result<usize> {
    // The records ending at `first` or above: the first one keeps its
    // versions below `first` and becomes the latest record, the others go.
    // A record starts with the end of the one before, and holds a version after
    // it: the latest record is the only one of them if it starts below `first`,
    // or holds one version.
    let latest_key = HistoryIndexKey(key.clone(), LATEST);
    let Some(latest) = history_index_table.get(&latest_key)? else {
        // The key was first written at `first` or above, and an earlier batch
        // removed its chain.
        return Ok(0);
    };
    let latest = latest.into_owned();
    let HistoryIndices::Latest {
        start_version_number: start,
        range_encoding,
        ..
    } = &latest
    else {
        return Err(StorageError::CorruptedHistoryIndices(
            "the latest index record of a key is a previous record".to_string(),
        ));
    };
    if start + range_encoding.max_offset() < first {
        // Cut by an earlier batch.
        return Ok(0);
    }
    let mut records = vec![];
    if *start < first || range_encoding.max_offset() == 0 {
        records.push((LATEST, latest));
    } else {
        for item in history_index_table.iter(&HistoryIndexKey(key.clone(), first))? {
            let (index_key, record) = item?;
            let HistoryIndexKey(record_key, end) = index_key.as_ref();
            if record_key != key {
                break;
            }
            records.push((*end, record.into_owned()));
        }
    }
    let (end, record) = records.first().expect("the latest record at least");
    let versions = match first.checked_sub(1) {
        Some(n) => record.collect_versions_le(n, *end)?,
        None => vec![],
    };

    let mut writes: Vec<(HistoryNumber, HistoryIndices<T::Value>)> = vec![];
    let previous = match versions.as_slice() {
        [start] => history_index_table
            .get(&HistoryIndexKey(key.clone(), *start))?
            .map(|record| (*start, record.into_owned())),
        _ => None,
    };
    if let Some((end, HistoryIndices::Previous(range_encoding))) = previous {
        // Only the start is kept, the end of the record before: that record
        // becomes the latest again, as before the push that closed it.
        records.push((end, HistoryIndices::Previous(range_encoding.clone())));
        let value = change_history_table.get_versioned_key(&end, key)?;
        writes.push((
            LATEST,
            HistoryIndices::Latest {
                start_version_number: end - range_encoding.max_offset(),
                range_encoding,
                latest_value: value,
            },
        ));
    } else if let Some((&start, rest)) = versions.split_first() {
        let last = *versions.last().expect("non-empty");
        let value = change_history_table.get_versioned_key(&last, key)?;
        let mut latest = HistoryIndices::new(start, value.clone());
        for version in rest {
            if let Some(previous) = latest.push(*version, value.clone())? {
                writes.push((
                    previous.end_version_number,
                    HistoryIndices::Previous(previous.range_encoding),
                ));
            }
        }
        writes.push((LATEST, latest));
    }
    for (end, _) in &records {
        if !writes.iter().any(|(e, _)| e == end) {
            historical_write_schema.write::<HistoryIndicesTable<T>>((
                Cow::Owned(HistoryIndexKey(key.clone(), *end)),
                None,
            ));
        }
    }
    let mut bytes = 0;
    for (end, record) in writes {
        bytes += record.encode().len();
        historical_write_schema.write::<HistoryIndicesTable<T>>((
            Cow::Owned(HistoryIndexKey(key.clone(), end)),
            Some(Cow::Owned(record)),
        ));
    }
    Ok(bytes)
}

/// Garbage-collects the history of `T` below history number `floor`: every key
/// changed at a history number in `[first, floor)` keeps, of its versions below
/// `floor`, only the last one if it has none at `floor` (the one the state at
/// `floor` and above reads); the other versions below `floor` leave its index
/// chain, with their change rows. `first` is where the last collection
/// stopped: keys not changed since keep their versions below it, the last
/// ones already. `from` is a key encoding no greater than any key of the
/// schema.
///
/// If that last version below `floor` is a tombstone (see
/// [`VersionedKeyValueSchema::is_tombstone`]), it goes too: the state at
/// `floor` and above reads no value for the key either way. A tombstone at
/// `floor` itself stays, until a later collection whose `floor` is above it.
///
/// Returns the history numbers in `[first, floor)` of the versions kept, of
/// the keys `counts` accepts. Requires that `T` never stores a deletion, as
/// [`truncate_history_from`].
pub fn gc_history_below<D: DatabaseTrait<T::HistoricalTableName>, T: VersionedKeyValueSchema>(
    db: Arc<D>,
    first: HistoryNumber,
    floor: HistoryNumber,
    from: T::Key,
    counts: impl Fn(&T::Key) -> bool,
    historical_write_schema: &D::WriteSchema,
) -> Result<std::collections::BTreeSet<HistoryNumber>> {
    let history_index_table = db.view::<HistoryIndicesTable<T>>()?;
    let change_history_table = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<T>>()?);
    let mut keys = BTreeMap::new();
    for (history_number, key) in change_history_table.keys_from_commit(first, from)? {
        if history_number >= floor {
            break;
        }
        keys.insert(key, ());
    }

    let mut kept = std::collections::BTreeSet::new();
    for key in keys.into_keys() {
        let collected = gc_key_below::<D, T>(
            &history_index_table,
            &change_history_table,
            &key,
            floor,
            usize::MAX,
            historical_write_schema,
        )?;
        let last_le_floor = collected.last_le_floor.ok_or_else(|| {
            StorageError::CorruptedHistoryIndices(format!(
                "a change below history number {floor} without an index record"
            ))
        })?;
        if collected.kept && last_le_floor < floor && last_le_floor >= first && counts(&key) {
            kept.insert(last_le_floor);
        }
    }
    Ok(kept)
}

/// What [`gc_key_below`] did to a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyCollection {
    /// The last version of the key at or below `floor`; `None` if it has none
    /// (nothing was done). `None` too when the collection stopped early (see
    /// [`Self::done`]).
    pub last_le_floor: Option<HistoryNumber>,
    /// Whether that version stays (it is not a tombstone below `floor`).
    pub kept: bool,
    /// Whether the key holds no garbage below `floor` any more; `false` if the
    /// collection stopped at `max_removed` versions, the oldest ones.
    pub done: bool,
    /// The number of versions removed.
    pub removed: usize,
}

/// Garbage-collects the history of `key` below history number `floor`, as
/// [`gc_history_below`] does for each key: of its versions below `floor`, only
/// the last one stays if it has none at `floor`, and that one goes too if it
/// is a tombstone. Removes at most `max_removed` versions, the oldest ones: if
/// there are more, [`KeyCollection::done`] is `false` and a later call removes
/// the rest. Reads only the index records of `key` holding the versions it
/// removes and the first one reaching `floor`.
///
/// The versions it removes are not read at `floor` and above: a read there
/// finds the version it reads in the index (or, from an index record read
/// before this collection, finds a removed tombstone, whose change row is
/// gone: it reads `None`, the value of a tombstone).
pub fn gc_key_below<D: DatabaseTrait<T::HistoricalTableName>, T: VersionedKeyValueSchema>(
    history_index_table: &TableReader<'_, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'_, HistoryChangeTable<T>>,
    key: &T::Key,
    floor: HistoryNumber,
    max_removed: usize,
    historical_write_schema: &D::WriteSchema,
) -> Result<KeyCollection> {
    // The records up to the first one reaching `floor`, with their versions;
    // fewer if their versions at or below `floor` are more than `max_removed`
    // already, and none of them reaches `floor`. A record starts with the end
    // of the one before: `le_floor` holds each version once, in order.
    let mut records = vec![];
    let mut le_floor: Vec<HistoryNumber> = vec![];
    let mut reached = false;
    for item in history_index_table.iter(&HistoryIndexKey(key.clone(), 0))? {
        let (index_key, record) = item?;
        let HistoryIndexKey(record_key, end) = index_key.as_ref();
        if record_key != key {
            break;
        }
        let record = record.into_owned();
        let versions = record.collect_versions_le(*end, *end)?;
        for v in versions.iter().filter(|v| **v <= floor) {
            if le_floor.last().map_or(true, |last| last < v) {
                le_floor.push(*v);
            }
        }
        reached = *end >= floor;
        records.push((*end, record, versions));
        if reached || le_floor.len() > max_removed {
            break;
        }
    }
    // Stops at `max_removed` versions, the oldest: the last one at or below
    // `floor` is above them.
    let stop_early = || {
        (
            le_floor[max_removed],
            KeyCollection {
                last_le_floor: None,
                kept: true,
                done: false,
                removed: max_removed,
            },
        )
    };
    let (keep_from, outcome) = if !reached && le_floor.len() > max_removed {
        stop_early()
    } else {
        let Some(&last_le_floor) = le_floor.last() else {
            return Ok(KeyCollection {
                last_le_floor: None,
                kept: false,
                done: true,
                removed: 0,
            });
        };
        let reclaim = T::HAS_TOMBSTONES
            && last_le_floor < floor
            && change_history_table
                .get_versioned_key(&last_le_floor, key)?
                .is_some_and(|value| T::is_tombstone(&value));
        let keep_from = if reclaim {
            floor
        } else {
            last_le_floor.min(floor)
        };
        let removable = le_floor.iter().filter(|v| **v < keep_from).count();
        if removable > max_removed {
            stop_early()
        } else {
            let outcome = KeyCollection {
                last_le_floor: Some(last_le_floor),
                kept: !reclaim,
                done: true,
                removed: removable,
            };
            (keep_from, outcome)
        }
    };

    let mut removed = std::collections::BTreeSet::new();
    for (end, record, versions) in records {
        let (old, new): (Vec<u64>, Vec<u64>) = versions.into_iter().partition(|v| *v < keep_from);
        if old.is_empty() {
            continue;
        }
        removed.extend(old);
        let index_key = |end| Cow::Owned(HistoryIndexKey(key.clone(), end));
        // A record whose kept versions are its end alone: the next record
        // starts with it.
        let is_latest = matches!(record, HistoryIndices::Latest { .. });
        if new.is_empty() || (!is_latest && new == [end]) {
            historical_write_schema.write::<HistoryIndicesTable<T>>((index_key(end), None));
            continue;
        }
        let latest_value = match &record {
            HistoryIndices::Latest { latest_value, .. } => latest_value.clone(),
            HistoryIndices::Previous(_) => None,
        };
        let mut rebuilt = HistoryIndices::new(new[0], latest_value.clone());
        let mut writes = vec![];
        for version in &new[1..] {
            if let Some(previous) = rebuilt.push(*version, latest_value.clone())? {
                writes.push((
                    previous.end_version_number,
                    HistoryIndices::Previous(previous.range_encoding),
                ));
            }
        }
        let last = match rebuilt {
            HistoryIndices::Latest { range_encoding, .. } if !is_latest => {
                HistoryIndices::Previous(range_encoding)
            }
            latest => latest,
        };
        writes.push((end, last));
        for (e, r) in writes {
            historical_write_schema
                .write::<HistoryIndicesTable<T>>((index_key(e), Some(Cow::Owned(r))));
        }
    }
    for version in removed {
        change_history_table.commit(
            version,
            std::iter::once((key.clone(), None)),
            historical_write_schema,
        )?;
    }
    Ok(outcome)
}

/// Removes the commit id rows of the historical commits at history number
/// `first` and above, in one batch; returns their ids.
pub fn truncate_ids_from<H: HistoricalTables, D: DatabaseTrait<H>>(
    db: Arc<D>,
    first: HistoryNumber,
    historical_write_schema: &D::WriteSchema,
) -> Result<Vec<CommitID>> {
    let (removed, next) =
        truncate_ids_batch::<H, D>(&db, first, usize::MAX, historical_write_schema)?;
    debug_assert!(next.is_none());
    Ok(removed)
}

/// Removes the commit id rows of at most `limit` historical commits (one at
/// least), from history number `from` up; returns their ids, and where the next
/// batch starts, `None` if this is the last.
pub fn truncate_ids_batch<H: HistoricalTables, D: DatabaseTrait<H>>(
    db: &Arc<D>,
    from: HistoryNumber,
    limit: usize,
    historical_write_schema: &D::WriteSchema,
) -> Result<(Vec<CommitID>, Option<HistoryNumber>)> {
    let history_number_table = db.view::<HistoryNumberSchema<H>>()?;
    let mut removed = vec![];
    for item in history_number_table.iter(&from)? {
        let (history_number, commit) = item?;
        let (history_number, commit) = (history_number.into_owned(), commit.into_owned());
        if removed.len() >= limit.max(1) {
            return Ok((removed, Some(history_number)));
        }
        historical_write_schema.write::<HistoryNumberSchema<H>>((Cow::Owned(history_number), None));
        historical_write_schema.write::<CommitIDSchema<H>>((Cow::Owned(commit), None));
        removed.push(commit);
    }
    Ok((removed, None))
}

pub fn confirm_ids_to_history<H: HistoricalTables, D: DatabaseTrait<H>>(
    db: Arc<D>,
    to_confirm_start_height: u64,
    to_confirm_ids: &NonEmpty<CommitID>,
    historical_write_schema: &D::WriteSchema,
) -> Result<()> {
    let commit_id_table = db.view::<CommitIDSchema<H>>()?;
    let history_number_table = db.view::<HistoryNumberSchema<H>>()?;

    for (delta_height, confirmed_commit_id) in to_confirm_ids.iter().enumerate() {
        let height = to_confirm_start_height + delta_height as u64;
        let history_number = height_to_history_number(height);

        if commit_id_table.get(confirmed_commit_id)?.is_some()
            || history_number_table.get(&history_number)?.is_some()
        {
            return Err(StorageError::ConsistencyCheckFailure);
        }

        let commit_id_table_op = (
            Cow::Owned(*confirmed_commit_id),
            Some(Cow::Owned(history_number)),
        );
        historical_write_schema.write::<CommitIDSchema<H>>(commit_id_table_op);

        let history_number_table_op = (
            Cow::Owned(history_number),
            Some(Cow::Owned(*confirmed_commit_id)),
        );
        historical_write_schema.write::<HistoryNumberSchema<H>>(history_number_table_op);
    }

    Ok(())
}
