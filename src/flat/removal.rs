//! Removing the top of the history, in batches of bounded size: an import that
//! was not finished, or everything above the height a truncation goes back to.
//! Neither the memory of a removal nor the write-ahead log it leaves to replay
//! grows with what it removes.
//!
//! # Stops
//!
//! A removal is not atomic: something written before its first batch, and
//! removed after its last, says that it must be done to the end. Opening the
//! store finds it and does the removal again from the start (what is gone
//! already costs nothing but skipping it).
//! - For an import, its own marker ([`super::import`]). Only versions above the
//!   base go: the history up to the base and the pending part on it are
//!   untouched, before, during and after.
//! - For a [reset](FlatStorage::reset_to) of the store to a height, the
//!   [`ResetMarker`]. Committing it is what makes the height the historical
//!   tip: a stop before leaves the store as it was, one after ends in the store
//!   reset. The removal of the history above the height comes next, then the
//!   pending db is cleared (in batches too) and starts again on the tip, and
//!   the marker goes.
//!
//! Finishing an import, and opening a store whose pending part cannot be
//! recovered, reset the store to its tip: only the pending db is cleared.

use std::{
    borrow::Cow,
    sync::{atomic::Ordering, Arc},
};

use super::{
    confirm::remove_confirm_marker,
    import::ImportInProgressTable,
    storage::{FlatStorage, PendingSchema},
    tables::{
        FlatHistoricalTable, FlatKeyValues, FlatPendingTable, OverwriteLogTable, ReadableRangeTable,
    },
    FlatError, Result,
};
use crate::{
    backends::{
        serde::{Decode, Encode},
        DatabaseTrait, TableRead, TableSchema, WriteSchemaTrait,
    },
    errors::{DecResult, DecodeError, StorageError},
    middlewares::{
        height_to_history_number, primitives_clear_pending_in_batches, readable_range_containing,
        truncate_history_batch, truncate_ids_batch, ChangeKey, HistoryNumber, TruncateLimits,
        PENDING_CLEANUP_RECORDS_PER_BATCH,
    },
};

/// How much a batch of a removal does at most.
#[derive(Clone, Copy, Debug)]
pub(super) struct RemovalLimits {
    /// Changes, rows of the overwrite log, or commits.
    pub rows: usize,
    /// Bytes of the index records written again, which hold values.
    pub bytes: usize,
    /// Records of the pending db.
    pub pending_records: usize,
}

const LIMITS: RemovalLimits = RemovalLimits {
    rows: 16384,
    bytes: 4 << 20,
    pending_records: PENDING_CLEANUP_RECORDS_PER_BATCH,
};

#[cfg(not(test))]
fn limits() -> RemovalLimits {
    LIMITS
}

#[cfg(test)]
fn limits() -> RemovalLimits {
    test_hooks::LIMITS.get().unwrap_or(LIMITS)
}

/// Smaller batches, and stops between them as if the process stopped there.
#[cfg(test)]
pub(super) mod test_hooks {
    use std::cell::Cell;

    use super::RemovalLimits;

    thread_local! {
        pub static LIMITS: Cell<Option<RemovalLimits>> = const { Cell::new(None) };
        /// The removals of this thread stop at their `n`-th step from now.
        pub static STOP_AT_STEP: Cell<Option<usize>> = const { Cell::new(None) };
    }
}

/// A step of a removal was just committed.
fn step() -> Result<()> {
    #[cfg(test)]
    if let Some(n) = test_hooks::STOP_AT_STEP.get() {
        test_hooks::STOP_AT_STEP.set((n > 1).then(|| n - 1));
        if n <= 1 {
            return Err(super::storage::crashed());
        }
    }
    Ok(())
}

/// The store is being reset to `keep`: the commit at this height is the
/// historical tip (`None`: the history is empty), whatever the databases still
/// hold above it, and the pending part is empty.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct ResetMarker {
    pub keep: Option<u64>,
}

impl Encode for ResetMarker {
    fn encode(&self) -> Cow<[u8]> {
        let mut out = vec![self.keep.is_some() as u8];
        out.extend(self.keep.iter().flat_map(|height| height.to_be_bytes()));
        Cow::Owned(out)
    }
}

impl Decode for ResetMarker {
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        let keep = match input {
            [0] => None,
            [1, height @ ..] => Some(u64::from_be_bytes(
                height
                    .try_into()
                    .map_err(|_| DecodeError::IncorrectLength)?,
            )),
            _ => return Err(DecodeError::IncorrectLength),
        };
        Ok(Cow::Owned(ResetMarker { keep }))
    }
}

/// The marker of the reset being done, in the column of the import marker
/// (which is under key 0), under key [`RESET_KEY`].
#[derive(Clone, Copy)]
struct ResetTable;

const RESET_KEY: u64 = 1;

impl TableSchema for ResetTable {
    type TableName = FlatHistoricalTable;
    const NAME: FlatHistoricalTable = FlatHistoricalTable::ImportInProgress;
    type Key = u64;
    type Value = ResetMarker;
}

/// The marker in `db`, if any.
pub(super) fn reset_marker<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
) -> Result<Option<ResetMarker>> {
    Ok(db
        .view::<ResetTable>()?
        .get(&RESET_KEY)?
        .map(|marker| marker.into_owned()))
}

/// Writes the marker, in `write_schema`: once it is committed, the store must
/// be reset ([`FlatStorage::reset_to`], or [`FlatStorage::finish_reset`] when it
/// is opened).
pub(super) fn write_reset_marker<D: DatabaseTrait<FlatHistoricalTable>>(
    keep: Option<u64>,
    write_schema: &D::WriteSchema,
) {
    write_schema.write::<ResetTable>((
        Cow::Owned(RESET_KEY),
        Some(Cow::Owned(ResetMarker { keep })),
    ));
}

/// The first history number above `keep`.
fn first_above(keep: Option<u64>) -> HistoryNumber {
    keep.map_or(0, |height| height_to_history_number(height) + 1)
}

/// Removes every version at history number `first` and above, with its rows of
/// the overwrite log, in batches.
fn remove_versions_from<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
    first: HistoryNumber,
) -> Result<()> {
    let RemovalLimits { rows, bytes, .. } = limits();
    // Each batch looks for its rows with new iterators, from where the last one
    // stopped: they skip no deleted row and keep no old memtable in memory.
    let mut next = Some(ChangeKey::new(first, Box::<[u8]>::default()));
    while let Some(from) = next.take() {
        let write_schema = D::write_schema();
        let mut removed = 0;
        for item in db.view::<OverwriteLogTable>()?.iter(&from)? {
            let row = item?.0.into_owned();
            if removed >= rows.max(1) {
                next = Some(row);
                break;
            }
            write_schema.write::<OverwriteLogTable>((Cow::Owned(row), None));
            removed += 1;
        }
        if removed > 0 {
            db.commit(write_schema)?;
            step()?;
        }
    }
    let mut next = Some(ChangeKey::new(first, Box::<[u8]>::default()));
    while let Some(from) = next.take() {
        let write_schema = D::write_schema();
        next = truncate_history_batch::<D, FlatKeyValues>(
            db,
            first,
            from,
            TruncateLimits { rows, bytes },
            &write_schema,
        )?;
        db.commit(write_schema)?;
        step()?;
    }
    Ok(())
}

impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Fails with [`FlatError::ResetNotFinished`] if a reset of this store
    /// failed midway.
    pub(super) fn check_not_resetting(&self) -> Result<()> {
        self.history.check_not_resetting()
    }

    /// Removes the import being written, if any: the store goes back to what it
    /// was before [`Self::begin_import`], the pending part included (with what
    /// was committed to it since). Returns whether there was one. Also done when
    /// the store is opened.
    ///
    /// Takes time linear in the keys imported, and a bounded memory. If it
    /// fails midway, or the process stops, the import is still being written as
    /// far as the store is concerned (confirmations and collections are
    /// refused) until this is called again or the store is opened.
    pub fn abort_import(&mut self) -> Result<bool> {
        self.check_not_resetting()?;
        let Some(marker) = self.import_marker()? else {
            self.importing = None;
            return Ok(false);
        };
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        history.count_rewrite();
        // A session nobody has: no chunk is written any more, and until the
        // removal is done, nothing else is to the history.
        self.import_sessions += 1;
        self.importing = Some(self.import_sessions);
        let first = first_above(marker.base.map(|(_, height)| height));
        let mut cursor = history.writes.lock();
        remove_versions_from(&self.historical_db, first)?;
        let write_schema = D::write_schema();
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), None));
        self.historical_db.commit(write_schema)?;
        cursor.rewind_to(first);
        self.importing = None;
        Ok(true)
    }

    /// Resets the store to `keep`, whose [`ResetMarker`] was just committed:
    /// removes the history above it and starts the pending part again on it.
    /// Call holding the history lock exclusively, the rewrite counted.
    ///
    /// If it fails midway, the store refuses everything from then on
    /// ([`FlatError::ResetNotFinished`]): it must be opened again.
    pub(super) fn reset_to(&mut self, keep: Option<u64>) -> Result<()> {
        let history = self.history.clone();
        history.resetting.store(true, Ordering::Release);
        self.importing = None;
        let mut cursor = history.writes.lock();
        // A snapshot of the pending part taken before and not written yet must
        // not go to the new one.
        *self.snapshot_written_height.lock() = u64::MAX;
        let reset = Self::finish_reset(self.historical_db.clone(), self.pending_db.clone(), keep)?;
        cursor.rewind_to(first_above(keep));
        self.cache = reset.cache;
        // The new pending root may be below the heights written and cleaned up.
        self.snapshot_written_height = reset.snapshot_written_height;
        self.last_gc_height = reset.last_gc_height;
        history.resetting.store(false, Ordering::Release);
        Ok(())
    }

    /// [`Self::reset_to`], on the databases of a store that is not open.
    pub(super) fn finish_reset(
        historical_db: Arc<D>,
        pending_db: Arc<P>,
        keep: Option<u64>,
    ) -> Result<Self> {
        let db = &historical_db;
        let limits = limits();
        let first = first_above(keep);
        remove_versions_from(db, first)?;
        let mut next = Some(first);
        while let Some(from) = next.take() {
            let write_schema = D::write_schema();
            next = truncate_ids_batch::<_, D>(db, from, limits.rows, &write_schema)?.1;
            db.commit(write_schema)?;
            step()?;
        }

        // The readable range holding `keep` becomes the open one at the top. An
        // import being written is above `keep`: removed too. So is the history
        // of a confirmation not finished: it ends.
        let write_schema = D::write_schema();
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
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), None));
        remove_confirm_marker::<D>(&write_schema);
        db.commit(write_schema)?;
        step()?;

        primitives_clear_pending_in_batches::<PendingSchema, P>(
            &pending_db,
            limits.pending_records,
        )?;
        step()?;
        let store = Self::from_empty_pending(historical_db, pending_db)?;
        step()?;
        let write_schema = D::write_schema();
        write_schema.write::<ResetTable>((Cow::Owned(RESET_KEY), None));
        store.historical_db.commit(write_schema)?;
        Ok(store)
    }
}

impl super::history::HistoryShared {
    pub(super) fn check_not_resetting(&self) -> Result<()> {
        if self.resetting.load(Ordering::Acquire) {
            return Err(FlatError::ResetNotFinished);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_marker_round_trip() {
        for keep in [None, Some(0), Some(1 << 40)] {
            let marker = ResetMarker { keep };
            let decoded = ResetMarker::decode(&marker.encode()).unwrap().into_owned();
            assert_eq!(decoded, marker);
        }
        for bad in [&[][..], &[0, 1], &[1, 2, 3], &[2]] {
            assert!(ResetMarker::decode(bad).is_err());
        }
    }
}
