use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fs,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use parking_lot::Mutex;

use crate::lvmt::table_name::{HistoricalTableName, HistoryNumberSchema, PendingTableName};
use crate::{
    backends::{impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, TableRead, WriteSchemaTrait},
    lvmt::Result,
    middlewares::{
        confirm_ids_to_history, confirm_maps_to_history, height_to_history_number,
        history_number_to_height, primitives_clear_pending_schema, primitives_gc_until_height,
        primitives_initialize_empty_schema, primitives_recover_schema,
        primitives_verify_no_newer_records, primitives_verify_schema_is_empty, CommitID,
        DeferredSnapshot, KeyValueStoreBulks, PendingKeyValueConfig, TreeWithTracker,
        VersionedStore, VersionedStoreCache, VersionedStoreReader,
        PENDING_CLEANUP_RECORDS_PER_BATCH,
    },
    StorageError,
};

use super::{
    auth_changes::AuthChangeTable,
    checkpoint::{ProofConfig, RootLeafCheckpointTable, RootLeafVersions},
    storage::{delete_discarded_commit_rows, LvmtStore, LvmtStoreReader, ProofTables},
    table_schema::{AmtNodes, FlatKeyValue, SlotAllocations},
    types::{AmtId, CurvePointWithVersion},
};
use crate::types::ValueEntry;

/// Why [`LvmtStorage::from_bootstrap`] clears the pending db.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum ClearPending {
    /// The pending db could not be recovered: an anomaly.
    AfterFailedRecovery,
    /// A truncation or an import reopens the store on its historical tip:
    /// the normal path.
    Reopen,
}

pub struct LvmtStorage<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> {
    pub(super) historical_db: Arc<D>,

    pub(super) pending_db: Arc<P>,

    pub(super) key_value_cache: VersionedStoreCache<FlatKeyValue, P>,
    pub(super) amt_node_cache: VersionedStoreCache<AmtNodes, P>,
    pub(super) slot_alloc_cache: VersionedStoreCache<SlotAllocations, P>,

    /// Shared with the [`PendingCleanup`]s it hands out, which may outlive a borrow
    /// of the storage.
    last_gc_height: Arc<AtomicU64>,

    /// Shared with the [`PendingSnapshot`]s it hands out: the height of the latest
    /// pending snapshot they wrote, held while one is written.
    snapshot_written_height: Arc<Mutex<u64>>,

    proof_config: ProofConfig,

    /// The heights kept readable for exports, see [`Self::pin_export`].
    pub(super) export_pins: super::gc::ExportPins,

    /// Shared with the [`super::HistoricalReader`]s it hands out.
    pub(super) export_gate: Arc<super::export_reader::ExportGate>,
}

impl LvmtStorage<WrappedRocksDb<HistoricalTableName>, WrappedRocksDb<PendingTableName>> {
    /// Creates a new `Arc<LvmtStorage>` instance directly from file paths for RocksDB.
    ///
    /// This is a convenience constructor for the most common use case. It handles:
    /// - Creating the database directories if they don't exist.
    /// - **Validating that the historical and pending paths are not the same.**
    /// - Opening the RocksDB instances.
    /// - Calling the generic `new` constructor for initialization/recovery.
    ///
    /// # Errors
    ///
    /// This function will return an error if:
    /// - The paths are identical.
    /// - Directory creation fails.
    /// - The database files cannot be opened.
    /// - The internal recovery/initialization logic fails.
    pub fn new_from_paths<P: AsRef<Path>>(
        historical_db_path: P,
        pending_db_path: P,
    ) -> Result<Self> {
        fs::create_dir_all(historical_db_path.as_ref()).map_err(|e| {
            StorageError::DbInitError(format!("Failed to create historical db path: {}", e))
        })?;
        fs::create_dir_all(pending_db_path.as_ref()).map_err(|e| {
            StorageError::DbInitError(format!("Failed to create pending db path: {}", e))
        })?;

        let historical_canon_path = fs::canonicalize(historical_db_path.as_ref()).map_err(|e| {
            StorageError::DbInitError(format!("Failed to canonicalize historical path: {}", e))
        })?;
        let pending_canon_path = fs::canonicalize(pending_db_path.as_ref()).map_err(|e| {
            StorageError::DbInitError(format!("Failed to canonicalize pending path: {}", e))
        })?;
        if historical_canon_path == pending_canon_path {
            return Err(StorageError::InvalidConfig(
                "Historical and pending database paths cannot be the same.".to_string(),
            )
            .into());
        }

        let historical_db = WrappedRocksDb::open(historical_db_path).map_err(|e| {
            StorageError::DbInitError(format!("Failed to open historical db: {}", e))
        })?;
        let pending_db = WrappedRocksDb::open(pending_db_path)
            .map_err(|e| StorageError::DbInitError(format!("Failed to open pending db: {}", e)))?;

        let storage = Self::new(Arc::new(historical_db), Arc::new(pending_db))?;

        Ok(storage)
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// Creates a new LvmtStorage instance, automatically handling recovery or initialization.
    ///
    /// This function first checks the state of the `pending_db`.
    /// - If `pending_db` is empty, it initializes from the latest state of `historical_db`.
    /// - If `pending_db` is not empty, it attempts to recover the state from it.
    /// - If recovery fails, it automatically falls back to bootstrap mode: clearing the `pending_db`
    ///   and re-initializing it. In this case, all unconfirmed commits in the `pending_db` will be lost.
    ///
    /// An import that did not finish (stopped while its chunks were written) is
    /// then removed: the store goes back to the import's base.
    pub fn new(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        let mut storage = Self::open(historical_db, pending_db)?;
        if storage.abort_import()? {
            log::warn!("removed an import that did not finish");
        }
        Ok(storage)
    }

    fn open(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        if Self::is_pending_db_empty(&pending_db)? {
            // Scenario 1: The pending_db is empty, so initialize directly using the 'from_empty' logic.
            Self::from_empty_pending(historical_db, pending_db)
        } else {
            // Scenario 2: The pending_db is not empty, so attempt recovery.
            // Note: We clone the Arcs here because if 'from_recovery' fails, we need to
            // pass ownership of the Arcs to 'from_bootstrap'. Cloning an Arc is cheap
            // (it only increments the reference count).
            match Self::from_recovery(historical_db.clone(), pending_db.clone()) {
                Ok(instance) => Ok(instance),
                Err(e) => {
                    // Scenario 3: Recovery failed, fall back to bootstrap mode.
                    // Log a critical error. This situation is severe because it implies data loss
                    // (unconfirmed commits) and suggests a potential data corruption or a bug that
                    // should not happen in principle.
                    // We use `error!` as it's the highest severity level in the standard `log` crate.
                    // We don't `panic!` because the system is designed to recover by bootstrapping,
                    // and panicking would prevent this automatic recovery.
                    log::error!(
                        "Failed to recover from pending database: {}. This is a critical event. \
                        Falling back to bootstrap mode. ALL UNCONFIRMED COMMITS in the pending database will be LOST.",
                        e
                    );
                    Self::from_bootstrap(
                        historical_db,
                        pending_db,
                        ClearPending::AfterFailedRecovery,
                    )
                }
            }
        }
    }

    /// Checks if the `pending_db` is empty.
    ///
    /// It is considered empty if all relevant data schemas contain no entries.
    fn is_pending_db_empty(pending_db: &Arc<P>) -> Result<bool> {
        let kv_is_empty = primitives_verify_schema_is_empty::<
            PendingKeyValueConfig<FlatKeyValue, CommitID>,
            P,
        >(pending_db)
        .is_ok();
        let amt_is_empty = primitives_verify_schema_is_empty::<
            PendingKeyValueConfig<AmtNodes, CommitID>,
            P,
        >(pending_db)
        .is_ok();
        let slot_is_empty = primitives_verify_schema_is_empty::<
            PendingKeyValueConfig<SlotAllocations, CommitID>,
            P,
        >(pending_db)
        .is_ok();

        // The entire pending_db is considered empty only if all its component schemas are empty.
        // If a situation arises where some schemas are empty and others are not, this indicates
        // an inconsistent state. In such a case, this function will return `false`, correctly
        // triggering the recovery process (and potentially a bootstrap if recovery fails).
        Ok(kv_is_empty && amt_is_empty && slot_is_empty)
    }

    #[cfg(fuzzing)]
    pub fn from_recovery_for_fuzzing(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        Self::from_recovery(historical_db, pending_db)
    }

    /// Creates a new LvmtStorage instance, opening databases and running the recovery process.
    pub(super) fn from_recovery(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        let (expected_parent_of_root, expected_height_of_root) =
            Self::get_latest_from_history(&historical_db)?;

        // Create a single WriteSchema for the entire atomic recovery operation.
        let pending_write_schema = P::write_schema();

        // Run the recovery process for each schema type.
        // All database modifications will be collected in the *same* write_schema.
        let kv_tree_with_tracker =
            primitives_recover_schema::<PendingKeyValueConfig<FlatKeyValue, CommitID>, P>(
                &pending_db,
                &pending_write_schema,
                expected_parent_of_root,
                expected_height_of_root,
            )?;
        let amt_tree_with_tracker =
            primitives_recover_schema::<PendingKeyValueConfig<AmtNodes, CommitID>, P>(
                &pending_db,
                &pending_write_schema,
                expected_parent_of_root,
                expected_height_of_root,
            )?;
        let slot_tree_with_tracker =
            primitives_recover_schema::<PendingKeyValueConfig<SlotAllocations, CommitID>, P>(
                &pending_db,
                &pending_write_schema,
                expected_parent_of_root,
                expected_height_of_root,
            )?;

        // Atomically commit all changes (cleanups, initial snapshots) to the pending DB.
        pending_db.commit(pending_write_schema)?;

        // Verify consistency of three tree_with_tracker and the pending_db
        Self::verify_recovery_consistency(
            &kv_tree_with_tracker,
            &amt_tree_with_tracker,
            &slot_tree_with_tracker,
            &pending_db,
            expected_height_of_root,
        )?;

        // Initialization is complete. Now, create the in-memory VersionedMap instances.
        let key_value_cache = VersionedStoreCache::from_initialized_state(kv_tree_with_tracker);
        let amt_node_cache = VersionedStoreCache::from_initialized_state(amt_tree_with_tracker);
        let slot_alloc_cache = VersionedStoreCache::from_initialized_state(slot_tree_with_tracker);

        Ok(Self {
            historical_db,
            pending_db,
            key_value_cache,
            amt_node_cache,
            slot_alloc_cache,
            last_gc_height: Arc::new(AtomicU64::new(0)),
            snapshot_written_height: Arc::new(Mutex::new(0)),
            proof_config: ProofConfig::default(),
            export_pins: Default::default(),
            export_gate: Default::default(),
        })
    }

    #[cfg(fuzzing)]
    pub fn from_bootstrap_for_fuzzing(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        Self::from_bootstrap(historical_db, pending_db, ClearPending::AfterFailedRecovery)
    }

    /// Performs a bootstrap recovery.
    ///
    /// This function is used in scenarios where `from_recovery` fails (e.g., when the pending_db
    /// state lags behind the historical_db, making it untrustworthy). It completely clears the
    /// `pending_db`, and then creates a new, clean pending component based on the current state
    /// of `historical_db`.
    ///
    /// **Warning**: This operation will destroy all unconfirmed commits in `pending_db`.
    ///
    /// Also the normal way to reopen the store on its historical tip after a
    /// truncation or an import (`why`: [`ClearPending::Reopen`]), which is
    /// logged at INFO; after a failed recovery, each cleared schema is logged
    /// at WARN.
    pub(super) fn from_bootstrap(
        historical_db: Arc<D>,
        pending_db: Arc<P>,
        why: ClearPending,
    ) -> Result<Self> {
        match why {
            ClearPending::AfterFailedRecovery => {
                for schema in ["FlatKV", "AmtNode", "SlotAllocation"] {
                    log::warn!(
                        "Clearing all pending data for schema {schema} as a remediation step \
                        after a failed recovery, to discard potentially inconsistent data."
                    );
                }
            }
            ClearPending::Reopen => log::info!(
                "Reopening the store on its historical tip: the pending part is dropped \
                (normal after a truncation or a snapshot import)."
            ),
        }
        // 1. Clear the entire pending database.
        // Create a single WriteSchema for the entire atomic clearup operation.
        let pending_write_schema = P::write_schema();
        primitives_clear_pending_schema::<PendingKeyValueConfig<FlatKeyValue, CommitID>, P>(
            &pending_db,
            &pending_write_schema,
        )?;
        primitives_clear_pending_schema::<PendingKeyValueConfig<AmtNodes, CommitID>, P>(
            &pending_db,
            &pending_write_schema,
        )?;
        primitives_clear_pending_schema::<PendingKeyValueConfig<SlotAllocations, CommitID>, P>(
            &pending_db,
            &pending_write_schema,
        )?;
        pending_db.commit(pending_write_schema)?;

        // 2. After clearing, this is equivalent to starting from an empty pending_db.
        Self::from_empty_pending(historical_db, pending_db)
    }

    #[cfg(fuzzing)]
    pub fn from_empty_pending_for_fuzzing(
        historical_db: Arc<D>,
        pending_db: Arc<P>,
    ) -> Result<Self> {
        Self::from_empty_pending(historical_db, pending_db)
    }

    /// Creates a new LvmtStorage instance. It is the caller's responsibility to ensure that the `pending_db` is empty.
    pub(super) fn from_empty_pending(historical_db: Arc<D>, pending_db: Arc<P>) -> Result<Self> {
        let (expected_parent_of_root, expected_height_of_root) =
            Self::get_latest_from_history(&historical_db)?;

        // Verify the `pending_db` is empty for each schema type.
        primitives_verify_schema_is_empty::<PendingKeyValueConfig<FlatKeyValue, CommitID>, P>(
            &pending_db,
        )?;
        primitives_verify_schema_is_empty::<PendingKeyValueConfig<AmtNodes, CommitID>, P>(
            &pending_db,
        )?;
        primitives_verify_schema_is_empty::<PendingKeyValueConfig<SlotAllocations, CommitID>, P>(
            &pending_db,
        )?;

        // Create a single WriteSchema for the entire atomic bootstrap operation.
        let pending_write_schema = P::write_schema();

        // Run the boostrap process for each schema type.
        // All database modifications will be collected in the *same* write_schema.
        let kv_tree_with_tracker =
            primitives_initialize_empty_schema::<PendingKeyValueConfig<FlatKeyValue, CommitID>>(
                &pending_write_schema,
                expected_parent_of_root,
                expected_height_of_root,
            );
        let amt_tree_with_tracker =
            primitives_initialize_empty_schema::<PendingKeyValueConfig<AmtNodes, CommitID>>(
                &pending_write_schema,
                expected_parent_of_root,
                expected_height_of_root,
            );
        let slot_tree_with_tracker =
            primitives_initialize_empty_schema::<PendingKeyValueConfig<SlotAllocations, CommitID>>(
                &pending_write_schema,
                expected_parent_of_root,
                expected_height_of_root,
            );

        // Atomically commit all changes (initial snapshots) to the pending DB.
        pending_db.commit(pending_write_schema)?;

        // Verify consistency of three tree_with_tracker and the pending_db
        Self::verify_recovery_consistency(
            &kv_tree_with_tracker,
            &amt_tree_with_tracker,
            &slot_tree_with_tracker,
            &pending_db,
            expected_height_of_root,
        )?;

        // Initialization is complete. Now, create the in-memory VersionedMap instances.
        let key_value_cache = VersionedStoreCache::from_initialized_state(kv_tree_with_tracker);
        let amt_node_cache = VersionedStoreCache::from_initialized_state(amt_tree_with_tracker);
        let slot_alloc_cache = VersionedStoreCache::from_initialized_state(slot_tree_with_tracker);

        Ok(Self {
            historical_db,
            pending_db,
            key_value_cache,
            amt_node_cache,
            slot_alloc_cache,
            last_gc_height: Arc::new(AtomicU64::new(0)),
            snapshot_written_height: Arc::new(Mutex::new(0)),
            proof_config: ProofConfig::default(),
            export_pins: Default::default(),
            export_gate: Default::default(),
        })
    }

    fn get_latest_from_history(historical_db: &Arc<D>) -> Result<(Option<CommitID>, u64)> {
        let history_number_table = Arc::new(historical_db.view::<HistoryNumberSchema>()?);
        let (parent_of_root_commit_id, history_number_of_root) =
            match history_number_table.iter_rev_from_end()?.next() {
                Some(latest) => {
                    let (parent_of_root_history_number, parent_of_root_cid) = latest?;
                    (
                        Some(*parent_of_root_cid.as_ref()),
                        parent_of_root_history_number.as_ref() + 1,
                    )
                }
                None => (None, 0),
            };
        let height_of_root = history_number_to_height(history_number_of_root);
        Ok((parent_of_root_commit_id, height_of_root))
    }

    fn verify_recovery_consistency(
        kv_tree_with_tracker: &TreeWithTracker<PendingKeyValueConfig<FlatKeyValue, CommitID>>,
        amt_tree_with_tracker: &TreeWithTracker<PendingKeyValueConfig<AmtNodes, CommitID>>,
        slot_tree_with_tracker: &TreeWithTracker<PendingKeyValueConfig<SlotAllocations, CommitID>>,
        pending_db: &Arc<P>,
        expected_height_of_root: u64,
    ) -> Result<()> {
        if kv_tree_with_tracker.tracker != amt_tree_with_tracker.tracker
            || kv_tree_with_tracker.tracker != slot_tree_with_tracker.tracker
        {
            return Err(crate::StorageError::InconsistentPendingFromRecovery.into());
        }

        let tracker = &kv_tree_with_tracker.tracker;
        primitives_verify_no_newer_records::<PendingKeyValueConfig<FlatKeyValue, CommitID>, P>(
            pending_db,
            expected_height_of_root,
            tracker,
        )?;
        primitives_verify_no_newer_records::<PendingKeyValueConfig<AmtNodes, CommitID>, P>(
            pending_db,
            expected_height_of_root,
            tracker,
        )?;
        primitives_verify_no_newer_records::<PendingKeyValueConfig<SlotAllocations, CommitID>, P>(
            pending_db,
            expected_height_of_root,
            tracker,
        )?;

        Ok(())
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    fn get_durable_height(&self) -> Result<u64> {
        let (_, height_of_pending_root) = Self::get_latest_from_history(&self.historical_db)?;
        // TODO: safety_height_diff should be a parameter
        let safety_height_diff = 5;
        let durable_height = height_of_pending_root.saturating_sub(safety_height_diff);
        Ok(durable_height)
    }

    /// Performs background garbage collection on the pending persistence layer:
    /// [`pending_cleanup`](Self::pending_cleanup) followed by
    /// [`PendingCleanup::run`].
    ///
    /// Takes only a shared borrow, but running it under a read lock around the
    /// storage still stalls readers: with a fair lock such as parking_lot's
    /// `RwLock`, a writer waiting for the lock blocks readers arriving after it. To
    /// keep the cleanup off the lock, take the task with
    /// [`pending_cleanup`](Self::pending_cleanup) under the lock and call
    /// [`PendingCleanup::run`] after releasing it.
    pub fn background_cleanup(&self) -> Result<()> {
        match self.pending_cleanup()? {
            Some(cleanup) => cleanup.run(),
            None => Ok(()),
        }
    }

    /// The garbage collection due on the pending persistence layer, or `None` if
    /// there is nothing to clean since the last one.
    ///
    /// The returned task holds no borrow of the storage, so it can run anywhere,
    /// concurrently with any operation on the storage. It deletes only the pending
    /// part's snapshots older than the latest one at or below `durable_height`, with
    /// their WAL records, which no operation reads or writes: those records are only
    /// read by recovery, which starts from the latest snapshot at or below the
    /// height of the pending root (at least `durable_height`, and it only grows),
    /// and new records are always written under the latest snapshot ID, whose
    /// snapshot may not be written yet (see [`PendingSnapshot`]).
    pub fn pending_cleanup(&self) -> Result<Option<PendingCleanup<P>>> {
        let durable_height = self.get_durable_height()?;
        let from_height = self.last_gc_height.load(Ordering::Acquire);
        if durable_height == 0 || from_height >= durable_height {
            return Ok(None);
        }
        Ok(Some(PendingCleanup {
            pending_db: self.pending_db.clone(),
            from_height,
            durable_height,
            last_gc_height: self.last_gc_height.clone(),
        }))
    }
}

/// A garbage collection of the pending persistence layer, detached from the
/// storage. See [`LvmtStorage::pending_cleanup`].
pub struct PendingCleanup<P: DatabaseTrait<PendingTableName>> {
    pending_db: Arc<P>,
    from_height: u64,
    durable_height: u64,
    last_gc_height: Arc<AtomicU64>,
}

impl<P: DatabaseTrait<PendingTableName>> PendingCleanup<P> {
    /// Deletes the pending part's snapshots older than the latest one at or below
    /// the durable height, with their WAL records, schema by schema, each in
    /// batches of at most `PENDING_CLEANUP_RECORDS_PER_BATCH` records; a stop
    /// between two batches leaves the rest to the next cleanup.
    ///
    /// Running several cleanups at once is safe: their deletions are idempotent,
    /// and the recorded progress only moves forward.
    pub fn run(self) -> Result<()> {
        let kept = [
            primitives_gc_until_height::<PendingKeyValueConfig<FlatKeyValue, CommitID>, _>(
                &self.pending_db,
                self.durable_height,
                self.from_height,
                PENDING_CLEANUP_RECORDS_PER_BATCH,
            )?,
            primitives_gc_until_height::<PendingKeyValueConfig<AmtNodes, CommitID>, _>(
                &self.pending_db,
                self.durable_height,
                self.from_height,
                PENDING_CLEANUP_RECORDS_PER_BATCH,
            )?,
            primitives_gc_until_height::<PendingKeyValueConfig<SlotAllocations, CommitID>, _>(
                &self.pending_db,
                self.durable_height,
                self.from_height,
                PENDING_CLEANUP_RECORDS_PER_BATCH,
            )?,
        ];

        // The next cleanup starts from the kept snapshot, so that it is deleted once
        // a newer one is at or below the durable height. The three schemas see the
        // same `change_root`s and so keep snapshots at the same heights.
        if let [Some(a), Some(b), Some(c)] = kept {
            self.last_gc_height
                .fetch_max(a.min(b).min(c), Ordering::AcqRel);
        }
        Ok(())
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// See [`LvmtStoreReader::commit_dry_run`]: the state root a commit of
    /// `changes` on `base` would get, with a shared borrow and no writes.
    pub fn commit_dry_run(
        &self,
        base: Option<CommitID>,
        changes: impl Iterator<Item = (Box<[u8]>, Option<Box<[u8]>>)>,
        pp: &amt::AmtParams<super::crypto::PE>,
    ) -> Result<super::StateRoot> {
        self.as_reader()?.commit_dry_run(base, changes, pp)
    }

    /// See [`LvmtStoreReader::prepare_commit`]: everything a commit of `changes` on
    /// `base` would write, with a shared borrow and no writes. Commit it with
    /// [`LvmtStore::commit_prepared`] (via [`as_manager`](Self::as_manager)).
    pub fn prepare_commit(
        &self,
        base: Option<CommitID>,
        changes: impl Iterator<Item = (Box<[u8]>, Option<Box<[u8]>>)>,
        pp: &amt::AmtParams<super::crypto::PE>,
    ) -> Result<super::PreparedCommit> {
        self.as_reader()?.prepare_commit(base, changes, pp)
    }

    pub fn proof_config(&self) -> ProofConfig {
        self.proof_config
    }

    /// Sets the knobs of the historical proof reads. Changing the checkpoint
    /// interval of an existing database is allowed: checkpoints at the old interval
    /// are still used while they exist, and missing ones only make reads slower.
    ///
    /// # Panics
    ///
    /// If `checkpoint_interval` is zero.
    pub fn set_proof_config(&mut self, config: ProofConfig) {
        assert!(
            config.checkpoint_interval > 0,
            "checkpoint interval must be positive"
        );
        self.proof_config = config;
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// Creates a read-only view of the storage.
    ///
    /// Unlike [`as_manager`], this only requires `&self`, enabling concurrent
    /// read access when the storage is protected by an `RwLock`.
    pub fn as_reader(&self) -> Result<LvmtStoreReader<'_, '_, P>> {
        let key_value_reader =
            VersionedStoreReader::new(self.historical_db.clone(), &self.key_value_cache)?;
        let amt_node_reader =
            VersionedStoreReader::new(self.historical_db.clone(), &self.amt_node_cache)?;
        let slot_alloc_reader =
            VersionedStoreReader::new(self.historical_db.clone(), &self.slot_alloc_cache)?;
        let auth_changes =
            KeyValueStoreBulks::new(Arc::new(self.pending_db.view::<AuthChangeTable>()?));
        let tables = ProofTables::new(&self.historical_db)?;

        Ok(LvmtStoreReader::new(
            self.pending_db.clone(),
            key_value_reader,
            amt_node_reader,
            slot_alloc_reader,
            auth_changes,
            tables,
            self.proof_config,
        ))
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    pub fn as_manager(&mut self) -> Result<LvmtStore<'_, '_, P>> {
        let key_value_store =
            VersionedStore::new(self.historical_db.clone(), &mut self.key_value_cache)?;
        let amt_node_store =
            VersionedStore::new(self.historical_db.clone(), &mut self.amt_node_cache)?;
        let slot_alloc_store =
            VersionedStore::new(self.historical_db.clone(), &mut self.slot_alloc_cache)?;
        let auth_changes =
            KeyValueStoreBulks::new(Arc::new(self.pending_db.view::<AuthChangeTable>()?));

        let tables = ProofTables::new(&self.historical_db)?;

        Ok(LvmtStore::new(
            self.pending_db.clone(),
            key_value_store,
            amt_node_store,
            slot_alloc_store,
            auth_changes,
            tables,
            self.proof_config,
        ))
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    pub(super) fn commit_to_pending_db(&self, pending_write_schema: P::WriteSchema) -> Result<()> {
        Ok(self.pending_db.commit(pending_write_schema)?)
    }

    pub(super) fn commit_to_historical_db(
        &self,
        write_schema: <D as DatabaseTrait<HistoricalTableName>>::WriteSchema,
    ) -> Result<()> {
        Ok(self.historical_db.commit(write_schema)?)
    }

    /// Promotes an ancestor of `pivot_commit_id` at `new_root_height` to become the new pending root.
    ///
    /// This is a convenience function that determines the new root commit ID based on the
    /// provided `new_root_height` and `pivot_commit_id`, then calls the underlying
    /// `confirmed_pending_to_history_with_commit_id` to execute the full operation.
    ///
    /// **Crucially, this function handles the entire persistence process internally.** Upon
    /// successful return, changes to both the pending and historical components have been
    /// committed to their respective databases. The caller does not need to manage any
    /// database transactions.
    ///
    /// Preconditions:
    /// - `pivot_commit_id` and its ancestor at `new_root_height` must exist in the pending part.
    /// - `new_root_height` must not be greater than the height of `pivot_commit_id`.
    ///
    /// Note: The database commits for the pending and historical parts are not atomic and
    /// a failure between them could lead to an inconsistent state.
    pub fn confirmed_pending_to_history_with_height(
        &mut self,
        new_root_height: u64,
        pivot_commit_id: CommitID,
    ) -> Result<()> {
        let new_root_commit_id = self
            .key_value_cache
            .get_ancestor_commit_at_height(new_root_height, pivot_commit_id)?;

        self.confirmed_pending_to_history_with_commit_id_inner(new_root_commit_id)
    }

    /// Like [`confirmed_pending_to_history_with_height`](Self::confirmed_pending_to_history_with_height),
    /// but if the pending part is due for a new snapshot, does not write it: it
    /// returns it as a task to run after releasing any lock held around the storage.
    ///
    /// A snapshot of the pending part is written once every
    /// [`CHANGE_ROOTS_PER_SNAPSHOT`](crate::middlewares::CHANGE_ROOTS_PER_SNAPSHOT)
    /// confirmations, and costs time linear in the whole pending part. This keeps
    /// only copying the pending part in memory under the borrow, and leaves encoding
    /// and writing the copy to [`PendingSnapshot::run`].
    pub fn confirmed_pending_to_history_with_height_deferring_snapshot(
        &mut self,
        new_root_height: u64,
        pivot_commit_id: CommitID,
    ) -> Result<Option<PendingSnapshot<P>>> {
        let new_root_commit_id = self
            .key_value_cache
            .get_ancestor_commit_at_height(new_root_height, pivot_commit_id)?;

        self.confirm_deferring_snapshot(new_root_commit_id)
    }

    /// Promotes the given `new_root_commit_id` to be the new root of the pending component.
    ///
    /// This process involves two main steps:
    /// 1.  The pending component's in-memory state is updated to reflect the new root, and these
    ///     changes are persisted to the `pending_db`.
    /// 2.  The path of nodes from the old root to the new root's parent is pruned from the
    ///     pending component and moved to the `historical_db`.
    ///
    /// All database write schemas (`pending_write_schema` and `historical_write_schema`) are
    /// created and committed internally within this function.
    ///
    /// An error will be returned if the `new_root_commit_id` does not exist in the pending part.
    ///
    /// **Note**: The commits to the `pending_db` and `historical_db` are not atomic. A failure
    /// between these two operations could result in an inconsistent state.
    pub fn confirmed_pending_to_history_with_commit_id_inner(
        &mut self,
        new_root_commit_id: CommitID,
    ) -> Result<()> {
        match self.confirm_deferring_snapshot(new_root_commit_id)? {
            Some(snapshot) => snapshot.run(),
            None => Ok(()),
        }
    }

    /// [`confirmed_pending_to_history_with_commit_id_inner`](Self::confirmed_pending_to_history_with_commit_id_inner),
    /// returning the pending snapshot due instead of writing it.
    fn confirm_deferring_snapshot(
        &mut self,
        new_root_commit_id: CommitID,
    ) -> Result<Option<PendingSnapshot<P>>> {
        // Root leaf versions at the latest historical commit, if the path to confirm
        // reaches a checkpoint height. Read before the pending root moves, while the
        // latest historical commit still takes the fast lookup path.
        let checkpoint_base = self.checkpoint_base(new_root_commit_id)?;

        let pending_before = self.key_value_cache.pending_commit_ids();

        // pending part
        let pending_write_schema = P::write_schema();

        let maybe_key_value_confirmed_path = self
            .key_value_cache
            .change_root_deferring_snapshot(new_root_commit_id, &pending_write_schema)?;
        let mut snapshot = None;
        if let Some((key_value_confirmed_path, key_value_snapshot)) = maybe_key_value_confirmed_path
        {
            let (amt_node_confirmed_path, amt_node_snapshot) = self
                .amt_node_cache
                .change_root_deferring_snapshot(new_root_commit_id, &pending_write_schema)?
                .expect("AMT node cache should have changed root if key-value cache did");
            let (slot_alloc_confirmed_path, slot_alloc_snapshot) = self
                .slot_alloc_cache
                .change_root_deferring_snapshot(new_root_commit_id, &pending_write_schema)?
                .expect("Slot alloc cache should have changed root if key-value cache did");

            assert!(key_value_confirmed_path.is_same_path(&amt_node_confirmed_path));
            assert!(key_value_confirmed_path.is_same_path(&slot_alloc_confirmed_path));

            if key_value_snapshot.is_some()
                || amt_node_snapshot.is_some()
                || slot_alloc_snapshot.is_some()
            {
                snapshot = Some(PendingSnapshot {
                    pending_db: self.pending_db.clone(),
                    height: key_value_confirmed_path.get_new_height_of_root(),
                    key_value: key_value_snapshot,
                    amt_node: amt_node_snapshot,
                    slot_alloc: slot_alloc_snapshot,
                    written_height: self.snapshot_written_height.clone(),
                });
            }

            // Commits on forks dropped by the root change.
            let kept: HashSet<_> = self
                .key_value_cache
                .pending_commit_ids()
                .into_iter()
                .chain(key_value_confirmed_path.commit_ids.iter().copied())
                .collect();
            delete_discarded_commit_rows(
                &self.pending_db,
                pending_before.into_iter().filter(|c| !kept.contains(c)),
                &pending_write_schema,
            )?;

            let start_height = key_value_confirmed_path.start_height;
            let new_tip_height = key_value_confirmed_path.get_new_height_of_root() - 1;
            let commit_ids = &key_value_confirmed_path.commit_ids;

            self.commit_to_pending_db(pending_write_schema)?;

            // historical part
            let historical_write_schema = D::write_schema();

            confirm_ids_to_history::<_, D>(
                self.historical_db.clone(),
                start_height,
                commit_ids,
                &historical_write_schema,
            )?;

            confirm_maps_to_history::<D, FlatKeyValue>(
                self.historical_db.clone(),
                start_height,
                key_value_confirmed_path.key_value_maps,
                &historical_write_schema,
            )?;
            if let Some(versions) = checkpoint_base {
                self.write_checkpoints(
                    versions,
                    start_height,
                    &amt_node_confirmed_path.key_value_maps,
                    &historical_write_schema,
                );
            }
            self.prune_checkpoints(new_tip_height, &historical_write_schema)?;

            confirm_maps_to_history::<D, AmtNodes>(
                self.historical_db.clone(),
                start_height,
                amt_node_confirmed_path.key_value_maps,
                &historical_write_schema,
            )?;
            confirm_maps_to_history::<D, SlotAllocations>(
                self.historical_db.clone(),
                start_height,
                slot_alloc_confirmed_path.key_value_maps,
                &historical_write_schema,
            )?;

            self.commit_to_historical_db(historical_write_schema)?;
        } // else: nothing is changed and no records are in pending_write_schema, so skip directly

        // Only now that the root change is committed to both dbs may its snapshot be
        // written, see [`DeferredSnapshot`].
        Ok(snapshot)
    }
}

/// A snapshot of the pending part due after a confirmation, detached from the
/// storage. See
/// [`LvmtStorage::confirmed_pending_to_history_with_height_deferring_snapshot`].
///
/// Until it is written, operations on the storage are logged relative to it all
/// the same: recovery then starts from the previous snapshot and replays the WAL
/// records logged since, and the cleanup of old snapshots keeps the previous one.
/// So it may run at any time, concurrently with any operation on the storage, or
/// never; the cost of not running it is a longer recovery and more records kept,
/// until a later snapshot is written.
pub struct PendingSnapshot<P: DatabaseTrait<PendingTableName>> {
    pending_db: Arc<P>,
    /// The height of the pending root in the snapshot.
    height: u64,
    key_value: Option<DeferredSnapshot<PendingKeyValueConfig<FlatKeyValue, CommitID>>>,
    amt_node: Option<DeferredSnapshot<PendingKeyValueConfig<AmtNodes, CommitID>>>,
    slot_alloc: Option<DeferredSnapshot<PendingKeyValueConfig<SlotAllocations, CommitID>>>,
    written_height: Arc<Mutex<u64>>,
}

impl<P: DatabaseTrait<PendingTableName>> PendingSnapshot<P> {
    /// Writes the snapshot to the pending db in one atomic commit.
    ///
    /// Does nothing if a later snapshot was already written: the cleanup of old
    /// snapshots may already have passed this height and deleted the WAL records
    /// relative to it, so it would never be read nor deleted. Snapshots are written
    /// one at a time to keep this check valid.
    pub fn run(self) -> Result<()> {
        let mut written_height = self.written_height.lock();
        if *written_height >= self.height {
            return Ok(());
        }
        // All three schemas share one write schema, committed atomically.
        let write_schema = P::write_schema();
        if let Some(snapshot) = self.key_value {
            snapshot.write(&write_schema);
        }
        if let Some(snapshot) = self.amt_node {
            snapshot.write(&write_schema);
        }
        if let Some(snapshot) = self.slot_alloc {
            snapshot.write(&write_schema);
        }
        self.pending_db.commit(write_schema)?;
        *written_height = self.height;
        Ok(())
    }
}

// Root leaf checkpoints, see [`super::checkpoint`].
impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// The root leaf versions at the latest historical commit if confirming up to
    /// `new_root` (exclusive) passes a checkpoint height, else `None`.
    fn checkpoint_base(&mut self, new_root: CommitID) -> Result<Option<Vec<u64>>> {
        let from = self.amt_node_cache.get_height_of_root();
        let Some(to) = self.amt_node_cache.get_height_of_commit(&new_root) else {
            return Ok(None); // `change_root` reports the error
        };
        let s = self.proof_config.checkpoint_interval;
        let first = from.div_ceil(s) * s;
        if first >= to {
            return Ok(None);
        }
        Ok(Some(match self.amt_node_cache.get_parent_of_root() {
            Some(tip) => self.as_manager()?.get_root_leaf_versions(tip)?,
            None => vec![0; super::checkpoint::ROOT_LEAF_COUNT],
        }))
    }

    /// Rolls `versions` forward over the confirmed commits (`maps[i]` is the AMT
    /// changes at height `start_height + i`) and writes a checkpoint at each
    /// checkpoint height.
    fn write_checkpoints(
        &self,
        mut versions: Vec<u64>,
        start_height: u64,
        maps: &nonempty::NonEmpty<HashMap<AmtId, ValueEntry<CurvePointWithVersion>>>,
        write_schema: &D::WriteSchema,
    ) {
        for (i, map) in maps.iter().enumerate() {
            for (amt_id, point) in map {
                if amt_id.len() == 1 {
                    let point = point.as_opt_ref().expect("AMT nodes are never deleted");
                    versions[amt_id[0] as usize] = point.version;
                }
            }
            let history_number = height_to_history_number(start_height + i as u64);
            if self.proof_config.is_checkpoint(history_number) {
                write_schema.write::<RootLeafCheckpointTable>((
                    Cow::Owned(history_number),
                    Some(Cow::Owned(RootLeafVersions(versions.clone()))),
                ));
            }
        }
    }

    /// Deletes the checkpoints no longer needed once the historical tip is at
    /// `tip_height`.
    fn prune_checkpoints(&self, tip_height: u64, write_schema: &D::WriteSchema) -> Result<()> {
        let below = self
            .proof_config
            .prune_below(height_to_history_number(tip_height));
        let table = self.historical_db.view::<RootLeafCheckpointTable>()?;
        for item in table.iter_from_start()? {
            let (history_number, _) = item?;
            let history_number = history_number.into_owned();
            if history_number >= below {
                break;
            }
            write_schema.write::<RootLeafCheckpointTable>((Cow::Owned(history_number), None));
        }
        Ok(())
    }
}
