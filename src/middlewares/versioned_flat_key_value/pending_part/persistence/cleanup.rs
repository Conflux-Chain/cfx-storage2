pub mod primitives {
    //! Contains low-level, generic primitives for the cleanup process.
    //!
    //! **Warning**: These functions are low-level building blocks. You should generally
    //! prefer the high-level, encapsulated cleanup functions provided by a concrete
    //! store built on the middleware, unless you are building a new composite application
    //! yourself.

    use std::{
        borrow::{Borrow, Cow},
        sync::Arc,
    };

    use log::info;

    use crate::backends::{TableSchema, WriteSchemaTrait};

    use super::super::{
        DatabaseTrait, PendingKeyValueSchema, RecoveryError, Result, SnapshotId, SnapshotKey,
        SnapshotRecordType, SnapshotValue, SnapshotsTable, TableRead, WalKey, WalTable,
    };

    /// The records deleted by one batch of [`gc_until_height`] at most when none is
    /// given.
    pub const DEFAULT_RECORDS_PER_BATCH: usize = 1 << 15;

    /// Background GC: deletes the snapshots, with their WALs, that recovery no longer
    /// needs once the pending root is above `durable_height`.
    ///
    /// Recovery starts from the latest snapshot at or below the height of the pending
    /// root (snapshots are written only once every few `change_root`s), so the latest
    /// snapshot at or below `durable_height` is kept even if it is below it, and only
    /// the older ones are deleted. Snapshots below `from_height` are not looked at.
    ///
    /// Returns the height of the kept snapshot, the `from_height` to pass next time,
    /// or `None` if there is no snapshot from `from_height` up to `durable_height`.
    ///
    /// Commits the deletions itself, in batches of at most `records_per_batch`
    /// records each (at least one), so that its memory does not grow with the
    /// records deleted. A stop between two batches leaves a pending db that
    /// recovers the same, and that the next run cleans up the rest of:
    /// - the WAL records go first: recovery reads none of them, as it starts from
    ///   the kept snapshot or a later one;
    /// - then the records of each deleted snapshot, its meta record last: until
    ///   the meta record goes, the jumps from one snapshot's meta record to the
    ///   next (of the next run, and of recovery) find the snapshot as before; its
    ///   other records are read only if it is the base of recovery, which the kept
    ///   snapshot, at a greater height, is instead.
    ///
    /// Requires durable_height to be provided by the historical part, representing a
    /// "fully persisted and safe" height.
    pub fn gc_until_height<S: PendingKeyValueSchema, P: DatabaseTrait<S::TableName>>(
        db: &Arc<P>,
        durable_height: u64,
        from_height: u64,
        records_per_batch: usize,
    ) -> Result<Option<u64>> {
        info!(
            "Starting background GC for pending schema {:?}. Cleaning up versions from height={} to durable_height={}.",
            Into::<&'static str>::into(S::WAL_TABLE),
            from_height,
            durable_height
        );

        let snapshots_view = db.view::<SnapshotsTable<S>>()?;

        // The snapshots from `from_height` up to `durable_height`. Snapshot records are
        // ordered by height with each snapshot's meta record first, so jump from one
        // snapshot's meta record to the next.
        let mut snapshots = Vec::new();
        let mut next_height = Some(from_height);
        while let Some(height) = next_height {
            let seek_key = SnapshotKey::seek_key_for_height(height);
            let Some(item) = snapshots_view.iter(&seek_key.key)?.next() else {
                break;
            };
            let (key, value) = item?;
            let found = key.as_ref().snapshot_root_height;
            if found > durable_height {
                break;
            }
            let SnapshotValue::MetaValue { snapshot_id, .. } = value.as_ref() else {
                Err(RecoveryError::FirstRecordIsNotMeta)?
            };
            snapshots.push((found, *snapshot_id));
            next_height = found.checked_add(1);
        }
        drop(snapshots_view);

        let Some((&(kept_height, kept_snapshot_id), to_delete)) = snapshots.split_last() else {
            return Ok(None);
        };
        let mut batches = Batches::<S, P>::new(db, records_per_batch);
        // The WAL records of every snapshot ID from the first deleted snapshot up to the
        // kept one, including IDs whose snapshot was never written (see
        // `DeferredSnapshot`): recovery starts from the kept snapshot or a later one.
        // Earlier IDs were deleted by previous cleanups, which kept the first snapshot
        // here.
        if let Some(&(_, first_snapshot_id)) = to_delete.first() {
            let start = WalKey::seek_key_for_snapshot(first_snapshot_id).key;
            batches.delete_from::<WalTable<S>>(&start, |key| {
                (key.snapshot_id < kept_snapshot_id).then_some(true)
            })?;
        }
        for &(height, _) in to_delete {
            let meta = SnapshotKey::seek_key_for_height(height).key;
            batches.delete_from::<SnapshotsTable<S>>(&meta, |key| {
                (key.snapshot_root_height == height)
                    .then_some(!matches!(key.record_type, SnapshotRecordType::Meta))
            })?;
            batches.delete::<SnapshotsTable<S>>(&meta)?;
        }
        batches.finish()?;

        info!(
            "Finished background GC for schema {:?}. Deleted {} old snapshots, kept the one at height {}.",
            Into::<&'static str>::into(S::WAL_TABLE),
            to_delete.len(),
            kept_height,
        );

        Ok(Some(kept_height))
    }

    /// Deletes every record of the pending db (snapshots and WALs) of a schema, in
    /// batches of at most `records_per_batch` records (at least one), committed as
    /// they are filled.
    ///
    /// A stop between two batches leaves a pending db that holds no consistent state,
    /// and that recovery might not tell from one: the caller must record, before, that
    /// it is being cleared, and clear it again after a stop.
    pub fn clear_in_batches<S: PendingKeyValueSchema, P: DatabaseTrait<S::TableName>>(
        db: &Arc<P>,
        records_per_batch: usize,
    ) -> Result<()> {
        let mut batches = Batches::<S, P>::new(db, records_per_batch);
        let start = SnapshotKey::seek_key_for_height(0).key;
        batches.delete_from::<SnapshotsTable<S>>(&start, |_| Some(true))?;
        let start = WalKey::seek_key_for_snapshot(SnapshotId(0)).key;
        batches.delete_from::<WalTable<S>>(&start, |_| Some(true))?;
        batches.finish()
    }

    /// A stop of the cleanups of a thread after some batches, for tests.
    #[cfg(test)]
    pub mod test_hooks {
        use std::cell::Cell;

        /// The message of the error a stopped cleanup returns.
        pub const STOPPED: &str = "pending cleanup stopped";

        thread_local! {
            static STOP_AFTER_BATCHES: Cell<Option<usize>> = const { Cell::new(None) };
        }

        /// The cleanups of this thread return an error right after committing
        /// their `batches`-th batch from now, counted across cleanups.
        pub fn stop_after_batches(batches: Option<usize>) {
            STOP_AFTER_BATCHES.set(batches);
        }

        pub(super) fn stop_now() -> bool {
            match STOP_AFTER_BATCHES.get() {
                Some(1) => {
                    STOP_AFTER_BATCHES.set(None);
                    true
                }
                Some(n) => {
                    STOP_AFTER_BATCHES.set(Some(n - 1));
                    false
                }
                None => false,
            }
        }
    }

    /// Deletions committed in batches of at most `limit` records.
    struct Batches<'a, S: PendingKeyValueSchema, P: DatabaseTrait<S::TableName>> {
        db: &'a Arc<P>,
        write_schema: P::WriteSchema,
        records: usize,
        limit: usize,
    }

    impl<'a, S: PendingKeyValueSchema, P: DatabaseTrait<S::TableName>> Batches<'a, S, P> {
        fn new(db: &'a Arc<P>, limit: usize) -> Self {
            Self {
                db,
                write_schema: P::write_schema(),
                records: 0,
                limit: limit.max(1),
            }
        }

        /// Deletes `key`; returns whether that filled the batch, then committed.
        fn delete<T: TableSchema<TableName = S::TableName>>(
            &mut self,
            key: &T::Key,
        ) -> Result<bool> {
            self.write_schema.write::<T>((Cow::Borrowed(key), None));
            self.records += 1;
            if self.records < self.limit {
                return Ok(false);
            }
            self.commit()?;
            Ok(true)
        }

        fn commit(&mut self) -> Result<()> {
            let write_schema = std::mem::replace(&mut self.write_schema, P::write_schema());
            self.db.commit(write_schema)?;
            self.records = 0;
            #[cfg(test)]
            if test_hooks::stop_now() {
                return Err(crate::errors::StorageError::InvalidConfig(
                    test_hooks::STOPPED.to_string(),
                ));
            }
            Ok(())
        }

        /// Deletes the records of `T` from `start` on, in key order, for which
        /// `select` is `Some(true)`, until it is `None`. After each commit the
        /// iteration starts again from the last key deleted, on a new iterator: an
        /// iterator would keep the memtables it started on in memory, the ones
        /// written by the batches since.
        fn delete_from<T: TableSchema<TableName = S::TableName>>(
            &mut self,
            start: &T::Key,
            mut select: impl FnMut(&T::Key) -> Option<bool>,
        ) -> Result<()> {
            let mut resume: Option<<T::Key as ToOwned>::Owned> = None;
            loop {
                let view = self.db.view::<T>()?;
                let from: &T::Key = resume.as_ref().map_or(start, |k| k.borrow());
                let mut committed = None;
                for item in view.iter(from)? {
                    let (key, _) = item?;
                    let key: &T::Key = key.as_ref();
                    if resume.as_ref().is_some_and(|k| k.borrow() == key) {
                        // The last key deleted, if the view still has it.
                        continue;
                    }
                    match select(key) {
                        None => break,
                        Some(false) => continue,
                        Some(true) => {}
                    }
                    let last = (self.records + 1 >= self.limit).then(|| key.to_owned());
                    if self.delete::<T>(key)? {
                        committed = last;
                        break;
                    }
                }
                match committed {
                    Some(last) => resume = Some(last),
                    None => return Ok(()),
                }
            }
        }

        fn finish(mut self) -> Result<()> {
            if self.records > 0 {
                self.commit()?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        format::{SnapshotsTable, WalTable},
        test_util::{setup_db_with_snapshots_and_wals, TestSchema},
        DatabaseTrait, ModificationId, SnapshotId, TableSchema, WalKey, WalKeySpecificPart,
        WalValue, WrappedInMemoryDb, WriteSchemaTrait,
    };
    use super::primitives::*;
    use crate::backends::serde::Encode;
    use crate::middlewares::test_tables::TestPendingTable;
    use ethereum_types::H256;
    use std::{borrow::Cow, collections::HashMap, sync::Arc};

    type Db = WrappedInMemoryDb<TestPendingTable>;

    // This is the mock data we will use for all GC tests.
    // Format: (height, snapshot_id, num_wal_records, num_snapshot_node_records)
    const TEST_DATA: &[(u64, u64, u64, u64)] = &[
        (10, 1, 2, 1), // height=10, sid=1, 2 WALs, 1 meta + 1 node record = 2 snapshot records
        (20, 2, 3, 2), // height=20, sid=2, 3 WALs, 1 meta + 2 node records = 3 snapshot records
        (30, 3, 1, 1), // height=30, sid=3, 1 WAL,  1 meta + 1 node record = 2 snapshot records
    ];

    /// The batch sizes each case runs with: they all delete the same records.
    const BATCHES: [usize; 5] = [1, 2, 3, 4, usize::MAX];

    /// The records of a table, encoded, in order.
    fn records<T: TableSchema<TableName = TestPendingTable>>(
        db: &Arc<Db>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let view = db.view::<T>().unwrap();
        let records = view
            .iter_from_start()
            .unwrap()
            .map(|item| {
                let (key, value) = item.unwrap();
                (
                    key.as_ref().encode().into_owned(),
                    value.as_ref().encode().into_owned(),
                )
            })
            .collect();
        records
    }

    /// The snapshot and WAL records of `db`.
    fn contents(db: &Arc<Db>) -> (Vec<(Vec<u8>, Vec<u8>)>, Vec<(Vec<u8>, Vec<u8>)>) {
        (
            records::<SnapshotsTable<TestSchema>>(db),
            records::<WalTable<TestSchema>>(db),
        )
    }

    /// Runs `gc_until_height` on `TEST_DATA` with each of [`BATCHES`] and checks the
    /// number of deleted snapshot and WAL records, the returned height of the kept
    /// snapshot, and that the batch size changes nothing.
    fn run_gc_test_case(
        durable_height: u64,
        from_height: u64,
        expected_deleted_snap_records: usize,
        expected_deleted_wal_records: usize,
        expected_kept_height: Option<u64>,
    ) {
        let mut first = None;
        for records_per_batch in BATCHES {
            let db = Arc::new(Db::empty());
            setup_db_with_snapshots_and_wals(&db, TEST_DATA);
            let (snaps_before, wals_before) = contents(&db);

            let kept_height = gc_until_height::<TestSchema, _>(
                &db,
                durable_height,
                from_height,
                records_per_batch,
            )
            .unwrap();

            let after = contents(&db);
            let case = format!(
                "durable_height={durable_height}, from_height={from_height}, \
                 records_per_batch={records_per_batch}"
            );
            assert_eq!(
                snaps_before.len() - after.0.len(),
                expected_deleted_snap_records,
                "deleted snapshot records, {case}"
            );
            assert_eq!(
                wals_before.len() - after.1.len(),
                expected_deleted_wal_records,
                "deleted WAL records, {case}"
            );
            assert_eq!(kept_height, expected_kept_height, "kept snapshot, {case}");
            match &first {
                None => first = Some(after),
                Some(first) => assert_eq!(&after, first, "{case}"),
            }
        }
    }

    // Snapshot records: 2 at h=10, 3 at h=20, 2 at h=30.
    // WAL records: 2 for sid=1, 3 for sid=2, 1 for sid=3.

    #[test]
    fn test_gc_nothing_at_or_below_durable_height() {
        run_gc_test_case(9, 0, 0, 0, None);
    }

    #[test]
    fn test_gc_keeps_the_only_snapshot_at_or_below_durable_height() {
        run_gc_test_case(10, 0, 0, 0, Some(10));
        run_gc_test_case(19, 0, 0, 0, Some(10));
    }

    #[test]
    fn test_gc_keeps_the_latest_snapshot_at_or_below_durable_height() {
        // h=20 is kept, h=10 deleted.
        run_gc_test_case(20, 0, 2, 2, Some(20));
        run_gc_test_case(25, 0, 2, 2, Some(20));
        // h=30 is kept, h=10 and h=20 deleted.
        run_gc_test_case(30, 0, 5, 5, Some(30));
        run_gc_test_case(100, 0, 5, 5, Some(30));
    }

    // --- Tests for the from_height parameter ---

    #[test]
    fn test_gc_from_height_skips_earlier_snapshots() {
        // h=10 is not looked at; h=20 is deleted, h=30 kept.
        run_gc_test_case(31, 15, 3, 3, Some(30));
        // h=20 is the only one looked at, so it is kept.
        run_gc_test_case(25, 15, 0, 0, Some(20));
    }

    #[test]
    fn test_gc_from_height_at_exact_snapshot_height() {
        // The kept snapshot of the previous run is looked at again.
        run_gc_test_case(25, 20, 0, 0, Some(20));
        run_gc_test_case(30, 20, 3, 3, Some(30));
    }

    #[test]
    fn test_gc_from_height_past_all_snapshots() {
        run_gc_test_case(100, 31, 0, 0, None);
    }

    #[test]
    fn test_gc_from_height_above_durable_height() {
        run_gc_test_case(25, 25, 0, 0, None);
        run_gc_test_case(25, 30, 0, 0, None);
    }

    #[test]
    fn test_gc_deletes_the_wal_of_a_snapshot_never_written() {
        // Snapshot ID 2 has WAL records but its snapshot was never written (see
        // `DeferredSnapshot`), and ID 4 is the latest, with records only.
        for records_per_batch in BATCHES {
            let db = Arc::new(Db::empty());
            setup_db_with_snapshots_and_wals(&db, &[(10, 1, 2, 1), (30, 3, 1, 1)]);
            let write_schema = Db::write_schema();
            for (snapshot_id, count) in [(2, 3), (4, 2)] {
                for i in 0..count {
                    write_schema.write::<WalTable<TestSchema>>((
                        Cow::Owned(WalKey {
                            snapshot_id: SnapshotId(snapshot_id),
                            modification_id: ModificationId(i),
                            operation_specific_parts: WalKeySpecificPart::DiscardMeta,
                        }),
                        Some(Cow::Owned(WalValue::MetaValue {
                            commit_id: H256::from_low_u64_be(i + 1),
                            maybe_parent_cid: None,
                            map_value_count: 0,
                        })),
                    ));
                }
            }
            db.commit(write_schema).unwrap();

            let wal_ids = |db: &Arc<Db>| {
                let mut ids = HashMap::new();
                let view = db.view::<WalTable<TestSchema>>().unwrap();
                for item in view.iter_from_start().unwrap() {
                    *ids.entry(item.unwrap().0.snapshot_id).or_insert(0) += 1;
                }
                ids
            };
            let kept = gc_until_height::<TestSchema, _>(&db, 35, 0, records_per_batch).unwrap();
            assert_eq!(kept, Some(30));
            assert_eq!(
                wal_ids(&db),
                HashMap::from([(SnapshotId(3), 1), (SnapshotId(4), 2)])
            );
        }
    }

    /// A cleanup stopped after each of its batches in turn, then run again from the
    /// same height: each stop leaves the meta record of every snapshot that has
    /// records left, and the second run ends where one run without a stop does.
    #[test]
    fn test_gc_stopped_between_batches() {
        let full = {
            let db = Arc::new(Db::empty());
            setup_db_with_snapshots_and_wals(&db, TEST_DATA);
            gc_until_height::<TestSchema, _>(&db, 35, 0, usize::MAX).unwrap();
            contents(&db)
        };
        for records_per_batch in [1, 2, 3] {
            for stop_after in 1.. {
                let db = Arc::new(Db::empty());
                setup_db_with_snapshots_and_wals(&db, TEST_DATA);
                test_hooks::stop_after_batches(Some(stop_after));
                let result = gc_until_height::<TestSchema, _>(&db, 35, 0, records_per_batch);
                test_hooks::stop_after_batches(None);
                let Err(_) = result else {
                    // Fewer batches than `stop_after`.
                    assert_eq!(contents(&db), full);
                    break;
                };
                // Each snapshot with records left still starts with its meta record.
                let view = db.view::<SnapshotsTable<TestSchema>>().unwrap();
                let mut last_height = None;
                for item in view.iter_from_start().unwrap() {
                    let (key, _) = item.unwrap();
                    if last_height != Some(key.snapshot_root_height) {
                        last_height = Some(key.snapshot_root_height);
                        assert!(
                            matches!(key.record_type, super::super::SnapshotRecordType::Meta),
                            "records_per_batch={records_per_batch}, stop_after={stop_after}"
                        );
                    }
                }
                drop(view);
                assert_eq!(
                    gc_until_height::<TestSchema, _>(&db, 35, 0, records_per_batch).unwrap(),
                    Some(30)
                );
                assert_eq!(contents(&db), full);
            }
        }
    }
}
