//! Truncating the historical part of an LVMT store to a height: going back to
//! the common ancestor when the local history is on another fork than an
//! imported commit, or to the base of an import that did not finish
//! ([`LvmtStorage::abort_import`]).
//!
//! The historical part is one chain indexed by height, and every change row
//! starts with its history number, so the changes above the target are found
//! by one scan from there. The pending part is above the historical tip and is
//! dropped with it.

use std::{borrow::Cow, collections::HashSet, sync::Arc};

use crate::lvmt::table_name::{HistoricalTableName, PendingTableName, ReadableRangeSchema};
use crate::{
    backends::{DatabaseTrait, TableRead, WriteSchemaTrait},
    lvmt::Result,
    middlewares::{
        height_to_history_number, readable_range_containing, table_schema::VersionedKeyValueSchema,
        truncate_history_batch, truncate_history_from, truncate_ids_from, ChangeKey, CommitID,
        HistoryNumber, TruncateLimits,
    },
    StorageError,
};

use super::{
    checkpoint::RootLeafCheckpointTable,
    example::LvmtStorage,
    mmr::{creating_leaf, MmrNodeTable, MmrTable},
    snapshot_import::ImportInProgressTable,
    state_root::{AnchorCommitTable, StateRootTable},
    storage::delete_discarded_commit_rows,
    table_schema::{AmtNodes, FlatKeyValue, SlotAllocations},
    types::AmtId,
};

/// Each batch of [`remove_versions_from`].
const REMOVAL_LIMITS: TruncateLimits = TruncateLimits {
    rows: 16384,
    bytes: 4 << 20,
};

/// Removes every version of `T` at history number `first` and above, in batches.
/// `from` is a key encoding no greater than any key of the schema.
fn remove_versions_from<
    D: DatabaseTrait<HistoricalTableName>,
    T: VersionedKeyValueSchema<HistoricalTableName = HistoricalTableName>,
>(
    db: &Arc<D>,
    first: HistoryNumber,
    from: T::Key,
) -> Result<()> {
    let mut next = Some(ChangeKey::new(first, from));
    while let Some(from) = next.take() {
        let write_schema = D::write_schema();
        next = truncate_history_batch::<D, T>(db, first, from, REMOVAL_LIMITS, &write_schema)?;
        db.commit(write_schema)?;
    }
    Ok(())
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// Truncates the historical part to `height`: the commit at `height`
    /// becomes the historical tip, everything above it (historical and pending,
    /// and an import being written) is removed, and the store is reopened on it.
    ///
    /// The state at `height` must be readable (not in the gap below an imported
    /// commit). Costs time linear in the changes removed.
    ///
    /// Crash safety: the historical part is written in one batch, then the rows
    /// of the removed commits in the pending db. A stop in between leaves rows
    /// that nothing refers to; on the next open the pending part no longer
    /// matches the historical tip and is rebuilt empty.
    ///
    /// Refused with [`crate::SnapshotSyncError::ExportBeingPrepared`] while a
    /// [`super::HistoricalReader`] prepares an export; waits for the chunks it
    /// loads (see [`super::export_reader`]).
    pub fn truncate_history(&mut self, height: u64) -> Result<()> {
        let _writing = self.export_gate.begin_exclusive()?;
        {
            let reader = self.as_reader()?;
            let (tip, tip_height) = reader
                .historical_tip()?
                .ok_or(StorageError::CommitIDNotFound)?;
            if height > tip_height {
                return Err(StorageError::CommitIDNotFound.into());
            }
            let target = reader
                .key_value_reader()
                .get_ancestor_at_height(&tip, height)?;
            if !reader.query_commit_existence(&target)? {
                return Err(StorageError::StateUnavailable(target).into());
            }
        }
        self.remove_history_from(Some(height))
    }

    /// Removes the unfinished import being written, if any (see
    /// [`super::snapshot_import`]): the store goes back to the import's base,
    /// or to empty. Returns whether there was one. Run when the store is opened.
    /// Kept apart from a [`super::HistoricalReader`] as a truncation is.
    pub fn abort_import(&mut self) -> Result<bool> {
        let _writing = self.export_gate.begin_exclusive()?;
        self.abort_import_unguarded()
    }

    /// [`Self::abort_import`], for a caller already kept apart from the readers.
    pub(super) fn abort_import_unguarded(&mut self) -> Result<bool> {
        let Some(marker) = self.import_marker()? else {
            return Ok(false);
        };
        self.remove_history_from(marker.base.map(|(_, height)| height))?;
        Ok(true)
    }

    /// Removes everything above `keep` (`None`: everything), see
    /// [`Self::truncate_history`]; the target's readable range becomes the open
    /// one at the top.
    fn remove_history_from(&mut self, keep: Option<u64>) -> Result<()> {
        self.remove_import_versions()?;
        let pending = self.key_value_cache.pending_commit_ids();
        let first = keep.map_or(0, |h| height_to_history_number(h) + 1);
        let db = self.historical_db.clone();
        let write_schema = D::write_schema();
        truncate_history_from::<D, FlatKeyValue>(
            db.clone(),
            first,
            Box::from(&[][..]),
            &write_schema,
        )?;
        truncate_history_from::<D, AmtNodes>(db.clone(), first, AmtId::root(), &write_schema)?;
        truncate_history_from::<D, SlotAllocations>(
            db.clone(),
            first,
            AmtId::root(),
            &write_schema,
        )?;
        let removed = truncate_ids_from::<_, D>(db.clone(), first, &write_schema)?;
        for commit in &removed {
            write_schema.write::<AnchorCommitTable>((Cow::Owned(*commit), None));
        }
        for item in db.view::<MmrNodeTable>()?.iter_from_start()? {
            let (key, _) = item?;
            if creating_leaf(key.0, key.1) >= first {
                write_schema.write::<MmrNodeTable>((Cow::Owned(*key), None));
            }
        }
        let checkpoints = db.view::<RootLeafCheckpointTable>()?;
        for item in checkpoints.iter(&first)? {
            let (n, _) = item?;
            write_schema.write::<RootLeafCheckpointTable>((Cow::Owned(*n), None));
        }
        let ranges = db.view::<ReadableRangeSchema>()?;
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
            write_schema.write::<ReadableRangeSchema>((Cow::Owned(*end), None));
        }
        if let Some(start) = open_from {
            write_schema
                .write::<ReadableRangeSchema>((Cow::Owned(u64::MAX), Some(Cow::Owned(start))));
        }
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), None));
        db.commit(write_schema)?;

        self.discard_pending_part(
            pending.into_iter().chain(removed),
            &HashSet::new(),
            &HashSet::new(),
        )
    }

    /// Removes what the import being written wrote, if any, in batches: its
    /// versions, all above its base, which may be as many as the keys of a state.
    /// Its marker stays: after a stop, opening the store does this again.
    fn remove_import_versions(&self) -> Result<()> {
        let Some(marker) = self.import_marker()? else {
            return Ok(());
        };
        let first = marker
            .base
            .map_or(0, |(_, height)| height_to_history_number(height) + 1);
        remove_versions_from::<D, FlatKeyValue>(&self.historical_db, first, Box::from(&[][..]))?;
        remove_versions_from::<D, AmtNodes>(&self.historical_db, first, AmtId::root())?;
        remove_versions_from::<D, SlotAllocations>(&self.historical_db, first, AmtId::root())
    }

    /// Deletes the per-commit rows in the pending db of `commits` (state root,
    /// MMR entry, auth-change tree), but none of those of `keep` and only the
    /// first two of those of `keep_auth_changes`, then reopens the store on the
    /// historical tip with an empty pending part. Call once the historical part
    /// is written.
    pub(super) fn discard_pending_part(
        &mut self,
        commits: impl IntoIterator<Item = CommitID>,
        keep: &HashSet<CommitID>,
        keep_auth_changes: &HashSet<CommitID>,
    ) -> Result<()> {
        let pending_db: Arc<P> = self.pending_db.clone();
        let write_schema = P::write_schema();
        let mut discarded = vec![];
        for commit in commits.into_iter().filter(|c| !keep.contains(c)) {
            if keep_auth_changes.contains(&commit) {
                write_schema.write::<StateRootTable>((Cow::Owned(commit), None));
                write_schema.write::<MmrTable>((Cow::Owned(commit), None));
            } else {
                discarded.push(commit);
            }
        }
        delete_discarded_commit_rows(&pending_db, discarded, &write_schema)?;
        pending_db.commit(write_schema)?;
        let proof_config = self.proof_config();
        let export_pins = self.export_pins.clone();
        let export_gate = self.export_gate.clone();
        *self = LvmtStorage::from_bootstrap(
            self.historical_db.clone(),
            pending_db,
            super::example::ClearPending::Reopen,
        )?;
        self.set_proof_config(proof_config);
        self.export_pins = export_pins;
        self.export_gate = export_gate;
        Ok(())
    }
}
