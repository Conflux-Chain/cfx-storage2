//! Opening the store, committing, reading, confirming to history, truncating
//! and garbage-collecting the history.

use std::{
    borrow::Cow,
    fs,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use parking_lot::Mutex;

use super::{
    confirm::{confirm_marker, historical_commit_at, remove_confirm_marker},
    gc::{history_floor, remove_log_from},
    history::{
        begin_prefix_iter, prefix_range, readable_history_number, FlatHistory, HistoryShared,
        PrefixIter,
    },
    import::ImportInProgressTable,
    tables::{FlatHistoricalTable, FlatKeyValues, FlatPendingTable, ReadableRangeTable},
    value::StoredValue,
    FlatError, Result,
};
use crate::{
    backends::{
        impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, RocksDbMemory, TableRead,
        WriteSchemaTrait,
    },
    errors::StorageError,
    middlewares::{
        height_to_history_number, historical_tip, primitives_clear_pending_schema,
        primitives_gc_until_height, primitives_initialize_empty_schema, primitives_recover_schema,
        primitives_verify_no_newer_records, primitives_verify_schema_is_empty,
        readable_range_containing, truncate_history_from, truncate_ids_from, CommitID,
        DeferredSnapshot, PendingKeyValueConfig, RecoveryError, TreeWithTracker, VersionedStore,
        VersionedStoreCache, VersionedStoreReader, PENDING_CLEANUP_RECORDS_PER_BATCH,
    },
    traits::KeyValueStoreRead,
};

pub(super) type PendingSchema = PendingKeyValueConfig<FlatKeyValues, CommitID>;

/// A multi-version flat key-value store: one version per commit, the commits
/// forming a tree whose root part is confirmed to a history (a chain); keys and
/// values are byte strings.
///
/// Writes take `&mut self`, reads `&self`: share it behind a lock such as
/// `RwLock`. The long writes return their slow part as a task to run after
/// releasing the lock ([`Self::prepare_confirm`] and
/// [`Self::finish_confirm`], [`Self::pending_cleanup`]).
pub struct FlatStorage<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> {
    pub(super) historical_db: Arc<D>,
    pub(super) pending_db: Arc<P>,
    pub(super) cache: VersionedStoreCache<FlatKeyValues, P>,
    /// Shared with the [`PendingCleanup`]s it hands out.
    last_gc_height: Arc<AtomicU64>,
    /// Shared with the [`PendingSnapshot`]s it hands out: the height of the
    /// latest pending snapshot they wrote, held while one is written.
    snapshot_written_height: Arc<Mutex<u64>>,
    /// Shared with the detached readers of the history, see [`super::history`].
    pub(super) history: Arc<HistoryShared>,
    /// The import being written, if any: its session (see [`super::import`]).
    pub(super) importing: Option<u64>,
    /// The number of imports begun since the store was opened.
    pub(super) import_sessions: u64,
    /// Where to stop a write as if the process stopped there.
    #[cfg(test)]
    pub(super) crash_at: Option<CrashPoint>,
}

/// A point between two commits of a write, where a test stops it.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum CrashPoint {
    /// A confirmation, after this many batches of its history are committed.
    ConfirmAfterBatch(usize),
    /// A confirmation, after its history is all committed, before the
    /// pending db is.
    ConfirmBeforePendingCommit,
    /// A truncation, after the historical db is committed.
    TruncateAfterHistoricalCommit,
}

#[cfg(test)]
pub(super) fn crashed() -> FlatError {
    StorageError::InvalidConfig("crashed".to_string()).into()
}

#[cfg(test)]
fn is_crashed(e: &FlatError) -> bool {
    matches!(e, FlatError::Storage(StorageError::InvalidConfig(why)) if why == "crashed")
}

#[cfg(test)]
thread_local! {
    /// Where to stop the confirmation finished by the next opening of a store
    /// on this thread, see [`FlatStorage::new`].
    pub(super) static CRASH_ON_OPEN: std::cell::Cell<Option<CrashPoint>> =
        const { std::cell::Cell::new(None) };
}

/// Why [`FlatStorage::from_bootstrap`] clears the pending db.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ClearPending {
    /// The pending db could not be recovered: an anomaly.
    AfterFailedRecovery,
    /// A truncation or an import reopens the store on its historical tip.
    Reopen,
}

/// The memory RocksDB may take for each database of the store, see
/// [`FlatStorage::open_paths_with_memory`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlatMemory {
    pub historical: RocksDbMemory,
    pub pending: RocksDbMemory,
}

impl FlatStorage<WrappedRocksDb<FlatHistoricalTable>, WrappedRocksDb<FlatPendingTable>> {
    /// Opens the store in two RocksDB databases at these paths (created if
    /// missing), see [`Self::new`].
    pub fn open_paths(
        historical_db_path: impl AsRef<Path>,
        pending_db_path: impl AsRef<Path>,
    ) -> Result<Self> {
        Self::open_paths_with_memory(historical_db_path, pending_db_path, None)
    }

    /// [`Self::open_paths`]; with `memory`, the block cache and the write
    /// buffers of each database are those of `memory`, in place of those
    /// RocksDB derives from the memory budgets of the tables (see
    /// [`crate::backends::TableNameTrait::column_memory_budget_mib`]). See
    /// [`WrappedRocksDb::open_with_memory`] for
    /// how far RocksDB keeps to them: a batch goes to a memtable whole, so the
    /// write buffers stay within `memory` only with batches much smaller than
    /// those of a table (see [`super::ConfirmLimits`],
    /// [`super::ReclaimLimits`] and the chunks of an import).
    pub fn open_paths_with_memory(
        historical_db_path: impl AsRef<Path>,
        pending_db_path: impl AsRef<Path>,
        memory: Option<FlatMemory>,
    ) -> Result<Self> {
        let (historical_db_path, pending_db_path) =
            (historical_db_path.as_ref(), pending_db_path.as_ref());
        fs::create_dir_all(historical_db_path)?;
        fs::create_dir_all(pending_db_path)?;
        if fs::canonicalize(historical_db_path)? == fs::canonicalize(pending_db_path)? {
            return Err(StorageError::InvalidConfig(
                "the historical and the pending databases are at the same path".to_string(),
            )
            .into());
        }
        let historical_db =
            WrappedRocksDb::open_with_memory(historical_db_path, memory.map(|m| m.historical))?;
        let pending_db =
            WrappedRocksDb::open_with_memory(pending_db_path, memory.map(|m| m.pending))?;
        Self::new(Arc::new(historical_db), Arc::new(pending_db))
    }
}

// Opening.
impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Opens the store:
    /// - with an empty pending db, the pending part starts on the historical tip;
    /// - otherwise the pending part is recovered from the pending db; after a
    ///   stop in a confirmation whose history was written in part or in full,
    ///   the history is ahead of the pending db: the pending part is recovered
    ///   on the old root and the confirmation is finished (see
    ///   [`super::confirm`]);
    /// - if the recovery fails (data the recovery cannot explain: a corruption
    ///   or a bug, logged as an error), the pending part is cleared and starts
    ///   on the historical tip.
    ///
    /// Then an import that was not finished is removed (see
    /// [`Self::abort_import`]).
    pub fn new(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        let mut storage = Self::open(historical_db, pending_db)?;
        if storage.abort_import()? {
            log::warn!("Removed an import of the flat store that was not finished.");
        }
        Ok(storage)
    }

    fn open(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        if primitives_verify_schema_is_empty::<PendingSchema, P>(&pending_db).is_ok() {
            return Self::from_empty_pending(historical_db, pending_db);
        }
        match Self::from_recovery(historical_db.clone(), pending_db.clone()) {
            Ok(storage) => Ok(storage),
            Err(e) => {
                // The pending db behind the history: a stop in a confirmation.
                if matches!(
                    e,
                    FlatError::Storage(StorageError::RecoveryError(
                        RecoveryError::NoValidSnapshotFound
                    ))
                ) {
                    match Self::finish_stopped_confirm(historical_db.clone(), pending_db.clone()) {
                        Ok(Some(storage)) => return Ok(storage),
                        Ok(None) => {}
                        #[cfg(test)]
                        Err(e) if is_crashed(&e) => return Err(e),
                        Err(e) => log::error!(
                            "Failed to finish the confirmation of the flat store stopped \
                            midway: {e}."
                        ),
                    }
                }
                log::error!(
                    "Failed to recover the pending part of the flat store: {e}. Clearing it: \
                    ALL UNCONFIRMED COMMITS ARE LOST."
                );
                Self::from_bootstrap(historical_db, pending_db, ClearPending::AfterFailedRecovery)
            }
        }
    }

    /// The parent of the pending root (the historical tip) and the height of the
    /// pending root.
    fn root_from_history(historical_db: &Arc<D>) -> Result<(Option<CommitID>, u64)> {
        Ok(match historical_tip(historical_db)? {
            Some((tip, height)) => (Some(tip), height + 1),
            None => (None, 0),
        })
    }

    fn from_recovery(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        let (parent_of_root, height_of_root) = Self::root_from_history(&historical_db)?;
        Self::from_recovery_at(historical_db, pending_db, parent_of_root, height_of_root)
    }

    /// If the history is ahead of the pending db, after a stop in a
    /// confirmation (its marker names a new root above the historical tip,
    /// and an old root at or below it): recovers the pending part on the old
    /// root and finishes the confirmation. `None` if the history is not
    /// ahead of the pending db by a confirmation.
    fn finish_stopped_confirm(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Option<Self>> {
        let Some(marker) = confirm_marker(&historical_db)? else {
            return Ok(None);
        };
        let Some((_, tip)) = historical_tip(&historical_db)? else {
            return Ok(None);
        };
        if !(marker.start_height <= tip && tip < marker.new_root_height) {
            return Ok(None);
        }
        let parent_of_root = match marker.start_height {
            0 => None,
            height => Some(
                historical_commit_at(&historical_db, height - 1)?
                    .ok_or(StorageError::ConsistencyCheckFailure)?,
            ),
        };
        let mut storage = Self::from_recovery_at(
            historical_db,
            pending_db,
            parent_of_root,
            marker.start_height,
        )?;
        #[cfg(test)]
        {
            storage.crash_at = CRASH_ON_OPEN.take();
        }
        log::warn!(
            "Finishing the confirmation of the flat store to height {} stopped midway, its \
            history written up to height {tip}.",
            marker.new_root_height
        );
        storage.resume_confirm(marker.new_root)?;
        Ok(Some(storage))
    }

    fn from_recovery_at(
        historical_db: Arc<D>,
        pending_db: Arc<P>,
        parent_of_root: Option<CommitID>,
        height_of_root: u64,
    ) -> Result<Self> {
        let write_schema = P::write_schema();
        let tree = primitives_recover_schema::<PendingSchema, P>(
            &pending_db,
            &write_schema,
            parent_of_root,
            height_of_root,
        )?;
        pending_db.commit(write_schema)?;
        primitives_verify_no_newer_records::<PendingSchema, P>(
            &pending_db,
            height_of_root,
            &tree.tracker,
        )?;
        Ok(Self::with_pending_part(historical_db, pending_db, tree))
    }

    fn from_bootstrap(
        historical_db: Arc<D>,
        pending_db: Arc<P>,
        why: ClearPending,
    ) -> Result<Self> {
        match why {
            ClearPending::AfterFailedRecovery => {
                log::warn!("Clearing the pending db of the flat store after a failed recovery.")
            }
            ClearPending::Reopen => log::info!(
                "Reopening the flat store on its historical tip: the pending part is dropped."
            ),
        }
        let write_schema = P::write_schema();
        primitives_clear_pending_schema::<PendingSchema, P>(&pending_db, &write_schema)?;
        pending_db.commit(write_schema)?;
        Self::from_empty_pending(historical_db, pending_db)
    }

    fn from_empty_pending(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        let (parent_of_root, height_of_root) = Self::root_from_history(&historical_db)?;
        primitives_verify_schema_is_empty::<PendingSchema, P>(&pending_db)?;
        let write_schema = P::write_schema();
        let tree = primitives_initialize_empty_schema::<PendingSchema>(
            &write_schema,
            parent_of_root,
            height_of_root,
        );
        pending_db.commit(write_schema)?;
        Ok(Self::with_pending_part(historical_db, pending_db, tree))
    }

    fn with_pending_part(
        historical_db: Arc<D>,
        pending_db: Arc<P>,
        tree: TreeWithTracker<PendingSchema>,
    ) -> Self {
        Self {
            historical_db,
            pending_db,
            cache: VersionedStoreCache::from_initialized_state(tree),
            last_gc_height: Arc::new(AtomicU64::new(0)),
            snapshot_written_height: Arc::new(Mutex::new(0)),
            history: Default::default(),
            importing: None,
            import_sessions: 0,
            #[cfg(test)]
            crash_at: None,
        }
    }

    /// Drops the pending part and starts it again on the historical tip, after
    /// the history changed below it.
    pub(super) fn reopen(&mut self) -> Result<()> {
        let reopened = Self::from_bootstrap(
            self.historical_db.clone(),
            self.pending_db.clone(),
            ClearPending::Reopen,
        )?;
        self.cache = reopened.cache;
        Ok(())
    }
}

// Committing and reading.
impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Adds the commit `commit` on `parent` (`None`: the first commit of an
    /// empty store), changing the keys of `changes`: `Some(value)` writes the
    /// value, `None` deletes the key. A key appearing twice takes its last
    /// change.
    pub fn commit(
        &mut self,
        parent: Option<CommitID>,
        commit: CommitID,
        changes: impl IntoIterator<Item = (Box<[u8]>, Option<Box<[u8]>>)>,
    ) -> Result<()> {
        let write_schema = P::write_schema();
        let mut store = VersionedStore::new(self.historical_db.clone(), &mut self.cache)?;
        store.add_to_pending_part(
            parent,
            commit,
            changes
                .into_iter()
                .map(|(key, value)| (key, Some(StoredValue::from_option(value.as_deref())))),
            &write_schema,
        )?;
        self.pending_db.commit(write_schema)?;
        Ok(())
    }

    /// A reader of the store, see [`FlatReader`].
    pub fn as_reader(&self) -> Result<FlatReader<'_, D, P>> {
        Ok(FlatReader {
            storage: self,
            inner: VersionedStoreReader::new(self.historical_db.clone(), &self.cache)?,
        })
    }

    /// The value of `key` in the state of `commit`, see [`FlatReader::get`].
    pub fn get(&self, commit: &CommitID, key: &[u8]) -> Result<Option<Box<[u8]>>> {
        self.as_reader()?.get(commit, key)
    }

    /// Makes `commit` (a pending commit) the current checkout, see
    /// [`FlatReader::checkout_current`].
    pub fn checkout_current(&self, commit: CommitID) -> Result<()> {
        self.as_reader()?.checkout_current(commit)
    }

    /// The latest historical commit and its height, if any: the parent of the
    /// pending root. The historical db may hold commits above it, still
    /// pending, while a confirmation writes their history (see
    /// [`super::confirm`]).
    pub fn historical_tip(&self) -> Result<Option<(CommitID, u64)>> {
        Ok(self
            .cache
            .get_parent_of_root()
            .map(|tip| (tip, self.cache.get_height_of_root() - 1)))
    }

    /// The lowest readable height (0 if nothing was ever collected).
    pub fn history_floor(&self) -> Result<u64> {
        history_floor(&self.historical_db)
    }

    /// The height of the pending root: the commits at this height and above
    /// are pending.
    pub fn height_of_pending_root(&self) -> u64 {
        self.cache.get_height_of_root()
    }

    /// The commit checked out, if any (see [`FlatReader::checkout_current`]).
    pub fn checked_out(&self) -> Option<CommitID> {
        self.cache.checked_out()
    }

    /// Reads of the history detached from the store: exports.
    pub fn history(&self) -> FlatHistory<D> {
        FlatHistory {
            db: self.historical_db.clone(),
            shared: self.history.clone(),
        }
    }

    /// Begins an iteration over the keys starting with `prefix` (empty: all
    /// keys) in the state of `commit`, pending or historical (readable), in
    /// key order; see [`PrefixIter::next_batch`]. Deleted keys are not
    /// listed.
    ///
    /// The changes of the pending part on the path to `commit` are taken now
    /// (from the checked-out state if `commit` is checked out, else from the
    /// pending part; the checkout is not changed), and the history is read at
    /// the version below them, pinned for the iteration. The iteration holds
    /// no borrow of the store: its batches run outside the lock around it, and
    /// read the state of `commit` as of now whatever is committed or confirmed
    /// meanwhile. A truncation or an import step in between makes the next
    /// batch fail instead.
    pub fn iter_prefix(&self, commit: &CommitID, prefix: &[u8]) -> Result<PrefixIter<D>> {
        let _batch = self.history.lock.read();
        let reader = self.as_reader()?;
        let (version, pending) = match reader
            .inner
            .get_pending_path_changes_in_range(commit, prefix_range(prefix))?
        {
            Some(changes) => {
                let version = match reader.inner.get_parent_of_root() {
                    Some(tip) => Some(
                        reader
                            .inner
                            .get_history_number(&tip)?
                            .ok_or(StorageError::ConsistencyCheckFailure)?,
                    ),
                    None => None,
                };
                let changes = changes
                    .into_iter()
                    .map(|(key, value)| (key, value.unwrap_or_else(StoredValue::tombstone)))
                    .collect();
                (version, changes)
            }
            None => (
                Some(readable_history_number(&self.historical_db, commit)?),
                Default::default(),
            ),
        };
        Ok(begin_prefix_iter(self.history(), prefix, version, pending))
    }
}

/// Reads of the store, borrowing it.
pub struct FlatReader<'a, D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>
{
    pub(super) storage: &'a FlatStorage<D, P>,
    pub(super) inner: VersionedStoreReader<'a, 'static, FlatKeyValues, P>,
}

impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>
    FlatReader<'_, D, P>
{
    /// The value of `key` in the state of `commit`, a pending commit or a
    /// historical one whose state is readable (at the floor or above, see
    /// [`FlatStorage::gc_history`]); `None` if the key has no value there.
    ///
    /// A pending commit that is the current checkout (see
    /// [`Self::checkout_current`]) is read from the checkout, other pending
    /// commits through the pending part; neither changes the checkout.
    pub fn get(&self, commit: &CommitID, key: &[u8]) -> Result<Option<Box<[u8]>>> {
        let view = self.inner.get_versioned_store(commit, false)?;
        Ok(view.get(&Box::from(key))?.and_then(StoredValue::into_value))
    }

    /// Makes `commit` (a pending commit) the current checkout: the pending
    /// commit read fastest. Changing it costs time linear in the changes
    /// between the two commits.
    pub fn checkout_current(&self, commit: CommitID) -> Result<()> {
        Ok(self.inner.checkout_current(commit)?)
    }

    /// Whether the state of `commit` is readable: pending, or historical at the
    /// floor or above.
    pub fn is_readable(&self, commit: &CommitID) -> Result<bool> {
        Ok(self.inner.query_commit_existence(commit)?)
    }

    /// The height of `commit`, pending or historical.
    pub fn commit_height(&self, commit: &CommitID) -> Result<Option<u64>> {
        Ok(self.inner.get_commit_height(commit)?)
    }
}

// Confirming to history.
impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Confirms to history the ancestor of `pivot` at `height` and the pending
    /// commits below it, which becomes the pending root; the forks off the
    /// confirmed path are dropped. See [`Self::confirm_deferring_snapshot`].
    pub fn confirm(&mut self, height: u64, pivot: CommitID) -> Result<()> {
        match self.confirm_deferring_snapshot(height, pivot)? {
            Some(snapshot) => snapshot.run(),
            None => Ok(()),
        }
    }

    /// Like [`Self::confirm`], but if the pending part is due for a snapshot
    /// (once every [`super::CHANGE_ROOTS_PER_SNAPSHOT`]
    /// confirmations), only copies it in memory and returns it, to write with
    /// [`PendingSnapshot::run`] after releasing the lock around the store.
    ///
    /// The same as [`Self::prepare_confirm`], [`super::FlatConfirm::run`] and
    /// [`Self::finish_confirm`] in a row, holding the store the whole time.
    pub fn confirm_deferring_snapshot(
        &mut self,
        height: u64,
        pivot: CommitID,
    ) -> Result<Option<PendingSnapshot<P>>> {
        let Some(mut confirm) = self.prepare_confirm(height, pivot)? else {
            return Ok(None);
        };
        confirm.run()?;
        Ok(self.finish_confirm(confirm)?.into_snapshot())
    }

    /// The snapshot `snapshot` of the pending part, taken by the root change
    /// just committed to both dbs, to write later.
    pub(super) fn pending_snapshot(
        &self,
        snapshot: DeferredSnapshot<PendingSchema>,
    ) -> PendingSnapshot<P> {
        // Only now that the root change is committed to both dbs may its
        // snapshot be written, see [`DeferredSnapshot`].
        PendingSnapshot {
            pending_db: self.pending_db.clone(),
            height: self.cache.get_height_of_root(),
            snapshot,
            written_height: self.snapshot_written_height.clone(),
        }
    }

    /// The cleanup due on the pending db (old snapshots and their write-ahead
    /// log), or `None` if there is nothing to clean since the last one. It
    /// holds no borrow of the store: run it after releasing the lock around it.
    pub fn pending_cleanup(&self) -> Result<Option<PendingCleanup<P>>> {
        // Some margin below the pending root.
        const SAFETY_HEIGHT_DIFF: u64 = 5;
        let durable_height = self
            .cache
            .get_height_of_root()
            .saturating_sub(SAFETY_HEIGHT_DIFF);
        let from_height = self.last_gc_height.load(Ordering::Acquire);
        if durable_height == 0 || from_height >= durable_height {
            return Ok(None);
        }
        Ok(Some(PendingCleanup {
            pending_db: self.pending_db.clone(),
            from_height,
            durable_height,
            last_gc_height: self.last_gc_height.clone(),
            limits: PendingCleanupLimits::default(),
        }))
    }
}

/// A snapshot of the pending part due after a confirmation, detached from the
/// store, see [`FlatStorage::confirm_deferring_snapshot`].
///
/// Until it is written, the store logs its writes relative to it all the
/// same: a recovery then starts from the previous snapshot and replays more of
/// the log. So it may run at any time, concurrently with anything, or never.
pub struct PendingSnapshot<P: DatabaseTrait<FlatPendingTable>> {
    pending_db: Arc<P>,
    /// The height of the pending root in the snapshot.
    height: u64,
    snapshot: DeferredSnapshot<PendingSchema>,
    written_height: Arc<Mutex<u64>>,
}

impl<P: DatabaseTrait<FlatPendingTable>> PendingSnapshot<P> {
    /// Writes the snapshot; does nothing if a later one was written already
    /// (whose cleanup may have deleted the log this one is the base of).
    pub fn run(self) -> Result<()> {
        let mut written_height = self.written_height.lock();
        if *written_height >= self.height {
            return Ok(());
        }
        let write_schema = P::write_schema();
        self.snapshot.write(&write_schema);
        self.pending_db.commit(write_schema)?;
        *written_height = self.height;
        Ok(())
    }
}

/// How much a batch of [`PendingCleanup::run`] deletes at most: `records`
/// records of the pending db (at least one). The batch is built in memory,
/// then committed: its memory grows with `records`, not with the records the
/// cleanup deletes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingCleanupLimits {
    pub records: usize,
}

impl Default for PendingCleanupLimits {
    /// 65536 records.
    fn default() -> Self {
        Self {
            records: PENDING_CLEANUP_RECORDS_PER_BATCH,
        }
    }
}

/// A cleanup of the pending db, detached from the store, see
/// [`FlatStorage::pending_cleanup`].
pub struct PendingCleanup<P: DatabaseTrait<FlatPendingTable>> {
    pending_db: Arc<P>,
    from_height: u64,
    durable_height: u64,
    last_gc_height: Arc<AtomicU64>,
    limits: PendingCleanupLimits,
}

impl<P: DatabaseTrait<FlatPendingTable>> PendingCleanup<P> {
    /// The same cleanup with batches of these limits.
    pub fn with_limits(mut self, limits: PendingCleanupLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Deletes the pending snapshots older than the latest one at or below the
    /// durable height, with their log, in batches (see
    /// [`PendingCleanupLimits`]); a stop between two batches leaves the rest
    /// to the next cleanup. Several may run at once.
    pub fn run(self) -> Result<()> {
        let kept = primitives_gc_until_height::<PendingSchema, _>(
            &self.pending_db,
            self.durable_height,
            self.from_height,
            self.limits.records,
        )?;
        if let Some(kept) = kept {
            self.last_gc_height.fetch_max(kept, Ordering::AcqRel);
        }
        Ok(())
    }
}

// Truncating and garbage-collecting the history.
impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Truncates the history to `height`: the commit at `height` becomes the
    /// historical tip, everything above it (historical and pending) is removed,
    /// and the pending part starts again on it. The state at `height` must be
    /// readable. Costs time linear in the changes removed.
    ///
    /// The historical db is written in one batch, then the pending db is
    /// cleared: after a stop in between, the pending part no longer matches
    /// the historical tip when the store is opened, and is cleared then.
    pub fn truncate_history(&mut self, height: u64) -> Result<()> {
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        let (tip, tip_height) = self
            .historical_tip()?
            .ok_or(StorageError::CommitIDNotFound)?;
        if height > tip_height {
            return Err(StorageError::CommitIDNotFound.into());
        }
        let reader = self.as_reader()?;
        let target = reader.inner.get_ancestor_at_height(&tip, height)?;
        if !reader.is_readable(&target)? {
            return Err(StorageError::StateUnavailable(target).into());
        }
        drop(reader);
        history.count_rewrite();
        self.remove_history_from(Some(height), D::write_schema())
    }

    /// Removes the history above `keep` (`None`: all of it), writing also the
    /// writes already in `write_schema`, then reopens the store on the new tip.
    /// Call holding the history lock exclusively, the rewrite counted.
    /// The readable range holding `keep` becomes the open one at the top.
    pub(super) fn remove_history_from(
        &mut self,
        keep: Option<u64>,
        write_schema: D::WriteSchema,
    ) -> Result<()> {
        let db = self.historical_db.clone();
        let history = self.history.clone();
        let mut cursor = history.writes.lock();
        let first = keep.map_or(0, |h| height_to_history_number(h) + 1);
        remove_log_from(&db, first, &write_schema)?;
        // An import being written is above the tip: removed too. So is the
        // history of a confirmation not finished: it ends.
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), None));
        remove_confirm_marker::<D>(&write_schema);
        self.importing = None;
        truncate_history_from::<D, FlatKeyValues>(
            db.clone(),
            first,
            Box::from(&[][..]),
            &write_schema,
        )?;
        truncate_ids_from::<_, D>(db.clone(), first, &write_schema)?;

        let ranges = db.view::<ReadableRangeTable>()?;
        let mut open_from = None;
        if let Some(height) = keep {
            if ranges.iter_from_start()?.next().is_some() {
                let (start, _) = readable_range_containing(&*ranges, height)?
                    .ok_or(StorageError::ConsistencyCheckFailure)?;
                open_from = Some(start);
            }
        }
        for item in ranges.iter(&keep.unwrap_or(0))? {
            let (end, _) = item?;
            write_schema.write::<ReadableRangeTable>((Cow::Owned(*end), None));
        }
        if let Some(start) = open_from {
            write_schema
                .write::<ReadableRangeTable>((Cow::Owned(u64::MAX), Some(Cow::Owned(start))));
        }
        db.commit(write_schema)?;
        cursor.rewind_to(first);
        drop(cursor);
        #[cfg(test)]
        if self.crash_at == Some(CrashPoint::TruncateAfterHistoricalCommit) {
            return Err(crashed());
        }
        self.reopen()
    }
}
