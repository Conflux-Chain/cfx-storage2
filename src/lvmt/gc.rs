//! Historical GC: raising the lowest readable height of an LVMT store.
//!
//! After [`LvmtStorage::gc_history`] to `floor`, the store holds, below
//! `floor`, what an import at `floor` would have written: for every item, its
//! last version at or below `floor`, at the height of the commit that wrote it
//! (its anchor), with that commit's id rows, auth-change tree and state root
//! parts ([`AnchorCommitTable`]), and the MMR nodes created below `floor`
//! ([`MmrNodeTable`]), so that proofs at `floor` and above are as before. Every
//! other version below `floor`, and every other commit below it (ids, state
//! root, MMR entry, auth-change tree, root leaf checkpoint), is removed, and
//! the heights below `floor` are no longer readable.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Arc,
};

use parking_lot::Mutex;

use crate::lvmt::table_name::{
    HistoricalTableName, HistoryNumberSchema, PendingTableName, ReadableRangeSchema,
};
use crate::{
    backends::{DatabaseTrait, TableRead, WriteSchemaTrait},
    lvmt::Result,
    middlewares::{gc_history_below, height_to_history_number, CommitID},
    StorageError,
};

use super::{
    checkpoint::RootLeafCheckpointTable,
    example::LvmtStorage,
    mmr::{MmrNodeKey, MmrNodeTable, MmrTable},
    state_root::{AnchorCommitTable, StateRootTable},
    storage::delete_discarded_commit_rows,
    table_schema::{AmtNodes, FlatKeyValue, SlotAllocations},
    types::AmtId,
};

/// The heights of the commits being exported, which GC keeps readable.
pub(super) type ExportPins = Arc<Mutex<BTreeMap<u64, usize>>>;

/// Keeps the state at a height readable while it lives: [`LvmtStorage::gc_history`]
/// does not raise the floor above it. Take one per commit served as a snapshot.
pub struct ExportPin {
    pins: ExportPins,
    height: u64,
}

impl Drop for ExportPin {
    fn drop(&mut self) {
        let mut pins = self.pins.lock();
        if let Some(count) = pins.get_mut(&self.height) {
            *count -= 1;
            if *count == 0 {
                pins.remove(&self.height);
            }
        }
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// Keeps the state at `height` readable until the pin is dropped.
    pub fn pin_export(&self, height: u64) -> ExportPin {
        *self.export_pins.lock().entry(height).or_default() += 1;
        ExportPin {
            pins: self.export_pins.clone(),
            height,
        }
    }

    /// The lowest readable height (0 if nothing was ever collected).
    pub fn history_floor(&self) -> Result<u64> {
        let ranges = self.historical_db.view::<ReadableRangeSchema>()?;
        let first = ranges.iter_from_start()?.next().transpose()?;
        Ok(first.map_or(0, |(_, start)| *start))
    }

    /// Makes `floor` the lowest readable height (see the module docs), lowered
    /// to the historical tip and below the lowest pinned export; returns the
    /// floor applied. Nothing happens if it is not above the current one.
    ///
    /// Costs time linear in the changes below `floor` since the last
    /// collection. Refused while an import is written. Does nothing (returns
    /// the current floor) while a [`super::HistoricalReader`] prepares an
    /// export.
    pub fn gc_history(&mut self, floor: u64) -> Result<u64> {
        if self.import_marker()?.is_some() {
            return Err(StorageError::HistoryGc("an import is being written").into());
        }
        // Not while a historical reader prepares an export (see
        // `super::export_reader`): it reads below its height.
        let Some(_collecting) = self.export_gate.begin_gc() else {
            return self.history_floor();
        };
        let Some((_, tip_height)) = self.as_reader()?.historical_tip()? else {
            return Ok(0);
        };
        let mut floor = floor.min(tip_height);
        if let Some((&pinned, _)) = self.export_pins.lock().iter().next() {
            floor = floor.min(pinned);
        }
        let current = self.history_floor()?;
        if floor <= current {
            return Ok(current);
        }
        let (first, last) = (
            height_to_history_number(current),
            height_to_history_number(floor),
        );

        let db = self.historical_db.clone();
        let write_schema = D::write_schema();
        let mut anchors: BTreeSet<u64> = gc_history_below::<D, FlatKeyValue>(
            db.clone(),
            first,
            last,
            Box::from(&[][..]),
            |_| true,
            &write_schema,
        )?;
        anchors.extend(gc_history_below::<D, AmtNodes>(
            db.clone(),
            first,
            last,
            AmtId::root(),
            |id| !id.is_empty(),
            &write_schema,
        )?);
        gc_history_below::<D, SlotAllocations>(
            db.clone(),
            first,
            last,
            AmtId::root(),
            |_| false,
            &write_schema,
        )?;

        // The commits below the floor: the anchors keep their ids, get their
        // state root parts (read now, while their state is still there), and
        // the MMR nodes they created move to the MMR node table.
        let mut window: Vec<(u64, CommitID)> = vec![];
        for item in db.view::<HistoryNumberSchema>()?.iter(&first)? {
            let (n, c) = item?;
            if *n >= last {
                break;
            }
            window.push((*n, *c));
        }
        let mut kept_anchors = HashSet::new();
        let anchor_rows = db.view::<AnchorCommitTable>()?;
        {
            let reader = self.as_reader()?;
            for (n, c) in &window {
                let mmr_entry = reader.get_mmr_entry(*c)?;
                if anchors.contains(n) {
                    kept_anchors.insert(*c);
                    if anchor_rows.get(c)?.is_none() {
                        let parts = reader.state_root_parts(*c)?;
                        write_schema
                            .write::<AnchorCommitTable>((Cow::Owned(*c), Some(Cow::Owned(parts))));
                    }
                } else {
                    write_schema.write::<HistoryNumberSchema>((Cow::Owned(*n), None));
                    write_schema
                        .write::<crate::lvmt::table_name::CommitIDSchema>((Cow::Owned(*c), None));
                    write_schema.write::<AnchorCommitTable>((Cow::Owned(*c), None));
                }
                if let Some(entry) = mmr_entry {
                    for (level, hash) in entry.created.iter().enumerate() {
                        write_schema.write::<MmrNodeTable>((
                            Cow::Owned(MmrNodeKey(level as u32, *n >> level)),
                            Some(Cow::Owned(*hash)),
                        ));
                    }
                }
            }
        }
        let checkpoints = db.view::<RootLeafCheckpointTable>()?;
        for item in checkpoints.iter_from_start()? {
            let (n, _) = item?;
            if *n >= last {
                break;
            }
            write_schema.write::<RootLeafCheckpointTable>((Cow::Owned(*n), None));
        }

        // The readable ranges, cut at the floor.
        let ranges = db.view::<ReadableRangeSchema>()?;
        let mut rows = vec![];
        for item in ranges.iter_from_start()? {
            let (end, start) = item?;
            rows.push((*start, *end));
        }
        if rows.is_empty() {
            rows.push((0, u64::MAX));
        }
        for (start, end) in rows {
            let row = if end < floor {
                None
            } else {
                Some(Cow::Owned(start.max(floor)))
            };
            write_schema.write::<ReadableRangeSchema>((Cow::Owned(end), row));
        }
        db.commit(write_schema)?;

        // Then the pending db: state roots and MMR entries of the commits below
        // the floor, and the auth-change trees of those that are not anchors.
        let pending_db: Arc<P> = self.pending_db.clone();
        let write_schema = P::write_schema();
        let mut discarded = vec![];
        for (_, c) in &window {
            if kept_anchors.contains(c) {
                write_schema.write::<StateRootTable>((Cow::Owned(*c), None));
                write_schema.write::<MmrTable>((Cow::Owned(*c), None));
            } else {
                discarded.push(*c);
            }
        }
        delete_discarded_commit_rows(&pending_db, discarded, &write_schema)?;
        pending_db.commit(write_schema)?;
        Ok(floor)
    }
}
