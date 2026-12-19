//! Garbage-collecting the history below a floor.
//!
//! A collection has two parts:
//! - raising the floor ([`FlatStorage::gc_history_deferring_reclaim`]): the
//!   heights below it stop being readable. It writes a few rows, holding the
//!   store and the history lock exclusively;
//! - reclaiming what the heights below the floor alone read
//!   ([`HistoryReclaim`]): the versions overwritten or deleted below it, the
//!   tombstones below it, the commit rows below it. It holds no borrow of the
//!   store, nor the history lock: it runs in batches, each one taking only
//!   the lock of the writes of the history ([`HistoryShared::writes`]), which
//!   confirmations, truncations and import steps take too.
//!
//! The work of a reclamation is in the overwrite log ([`OverwriteLogTable`]):
//! confirming a change that overwrites or deletes a version of a key, or that
//! is a deletion itself, writes a row (history number, key) with it. The rows
//! at or below the floor are the keys with garbage below it; a key written
//! once, with a value, has none and costs nothing. A batch removes the
//! garbage of some of them and their rows below the floor together: what is
//! left to do is in the log, a reclamation stopped anywhere goes on from it.
//! A row at the floor stays until the floor is above it: the version it
//! overwrites goes, but a tombstone it writes is still read at the floor.
//!
//! # Reads during a reclamation
//!
//! A reclamation removes only versions that no readable height reads: a
//! version overwritten at or below the floor, a tombstone below it. So the
//! reads of a readable height do not change, with two remarks:
//! - a read that found the index record of a key before a batch rewrote it
//!   may look for a tombstone the batch removed: its change row is gone, and
//!   reading a missing change row gives `None`, as the tombstone did. This is
//!   an invariant of the history reads: a missing change row reads as no
//!   value, not as an error;
//! - a read checks first that its height is readable, then reads. The floor
//!   cannot rise in between: it rises only with the store borrowed mutably
//!   (which a [`super::FlatReader`] and the reads of the store exclude) and
//!   with the history lock held exclusively (which the batches of an export
//!   or an iteration exclude, holding it shared). And a reclamation never
//!   goes above the floor raised before it. A read of a height that falls
//!   below the floor later (the next batch of an export not pinned) checks
//!   again and fails: it never reads a wrong value. An iteration pins its
//!   height: the floor does not rise above it while it lasts.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use parking_lot::MutexGuard;

use super::{
    history::{HistoryShared, ReclaimCursor},
    storage::FlatStorage,
    tables::{
        CommitIdTable, FlatHistoricalTable, FlatKeyValues, FlatPendingTable, HistoryNumberTable,
        OverwriteLogTable, ReadableRangeTable,
    },
    value::StoredValue,
    FlatError, Result,
};
use crate::{
    backends::{DatabaseTrait, TableRead, WriteSchemaTrait},
    middlewares::{
        confirm_maps_at_heights_to_history_noting, gc_key_below, height_to_history_number,
        table_schema::{HistoryChangeTable, HistoryIndicesTable},
        ChangeKey, HistoryNumber, KeyValueStoreBulks,
    },
};

/// How much a batch of a reclamation does at most, see
/// [`HistoryReclaim::with_limits`]. Smaller batches hold the lock of the
/// writes of the history for less time, so a confirmation waits less for
/// one; the reclamation takes more batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimLimits {
    /// Rows of the overwrite log done.
    pub log_rows: usize,
    /// Versions removed.
    pub versions: usize,
    /// Commits whose rows are removed.
    pub commits: usize,
}

impl Default for ReclaimLimits {
    /// 4096 rows of the overwrite log, 16384 versions, 16384 commits.
    fn default() -> Self {
        Self {
            log_rows: 4096,
            versions: 16384,
            commits: 16384,
        }
    }
}

/// Confirms the changes of `maps` (each at its height, increasing) to history
/// in `write_schema`, writing the rows of the overwrite log they make.
pub(super) fn confirm_noting_overwrites<D: DatabaseTrait<FlatHistoricalTable>>(
    db: Arc<D>,
    maps: impl IntoIterator<Item = (u64, HashMap<Box<[u8]>, impl Into<Option<StoredValue>>>)>,
    write_schema: &D::WriteSchema,
) -> Result<()> {
    let mut log = vec![];
    confirm_maps_at_heights_to_history_noting::<D, FlatKeyValues>(
        db,
        maps,
        write_schema,
        |number, key, value, had_previous| {
            if had_previous || value.map_or(true, StoredValue::is_tombstone) {
                log.push((
                    Cow::Owned(ChangeKey::new(number, key.clone())),
                    Some(Cow::Owned(Box::default())),
                ));
            }
        },
    )?;
    write_schema.write_batch::<OverwriteLogTable>(log.into_iter());
    Ok(())
}

/// Removes the rows of the overwrite log from history number `first` up, in
/// `write_schema`.
pub(super) fn remove_log_from<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
    first: HistoryNumber,
    write_schema: &D::WriteSchema,
) -> Result<()> {
    let log = db.view::<OverwriteLogTable>()?;
    for item in log.iter(&ChangeKey::new(first, Box::default()))? {
        let (row, _) = item?;
        write_schema.write::<OverwriteLogTable>((Cow::Owned(row.into_owned()), None));
    }
    Ok(())
}

/// The lowest readable height of the history in `db` (0 if nothing was ever
/// collected).
pub(super) fn history_floor<D: DatabaseTrait<FlatHistoricalTable>>(db: &Arc<D>) -> Result<u64> {
    let ranges = db.view::<ReadableRangeTable>()?;
    let first = ranges.iter_from_start()?.next().transpose()?;
    Ok(first.map_or(0, |(_, start)| *start))
}

impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Makes `floor` the lowest readable height, lowered to the historical tip
    /// and to the lowest pinned height ([`super::HistoryPin`]); returns the
    /// floor applied. Nothing happens if it is not above the current one.
    ///
    /// The history below `floor` goes: for each key, its versions below
    /// `floor` but the last one (the value the state at `floor` reads), and
    /// that one too if it is a deletion; the commit rows below `floor`. The
    /// history at `floor` and above is unchanged. Costs time linear in the
    /// versions overwritten or deleted below `floor` since the last
    /// collection, the deletions included.
    ///
    /// The same as [`Self::gc_history_deferring_reclaim`] then
    /// [`HistoryReclaim::run`]; this holds the store the whole time.
    pub fn gc_history(&mut self, floor: u64) -> Result<u64> {
        let (floor, reclaim) = self.gc_history_deferring_reclaim(floor)?;
        reclaim.run()?;
        Ok(floor)
    }

    /// The reclamation of the history below the floor as it will be when it
    /// runs.
    pub(super) fn history_reclaim(&self) -> HistoryReclaim<D> {
        HistoryReclaim {
            db: self.historical_db.clone(),
            shared: self.history.clone(),
            limits: ReclaimLimits::default(),
        }
    }

    /// Like [`Self::gc_history`], but only raises the floor, and returns the
    /// reclamation of the history below it, to run after releasing the lock
    /// around the store: it does not need the store. The floor holds once
    /// this returns: the heights below it are not readable.
    ///
    /// The reclamation is also returned if the floor does not rise: it does
    /// what is left of the previous ones, if any (one not run to the end, or
    /// stopped by the process stopping).
    pub fn gc_history_deferring_reclaim(&mut self, floor: u64) -> Result<(u64, HistoryReclaim<D>)> {
        if self.importing.is_some() {
            return Err(FlatError::ImportInProgress);
        }
        let reclaim = self.history_reclaim();
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        // The parent of the pending root: the pending commits read the history
        // there, even those whose history a confirmation already wrote.
        let Some((_, tip_height)) = self.historical_tip()? else {
            return Ok((0, reclaim));
        };
        let mut floor = floor.min(tip_height);
        if let Some(pinned) = history.lowest_pin() {
            floor = floor.min(pinned);
        }
        let current = history_floor(&self.historical_db)?;
        if floor <= current {
            return Ok((current, reclaim));
        }

        // The readable ranges, cut at the floor.
        let db = &self.historical_db;
        let write_schema = D::write_schema();
        let ranges = db.view::<ReadableRangeTable>()?;
        let mut rows = vec![];
        for item in ranges.iter_from_start()? {
            let (end, start) = item?;
            rows.push((*start, *end));
        }
        if rows.is_empty() {
            rows.push((0, u64::MAX));
        }
        for (start, end) in rows {
            let row = (end >= floor).then(|| Cow::Owned(start.max(floor)));
            write_schema.write::<ReadableRangeTable>((Cow::Owned(end), row));
        }
        db.commit(write_schema)?;
        Ok((floor, reclaim))
    }
}

/// The reclamation of the history below the floor, see the module docs and
/// [`FlatStorage::gc_history_deferring_reclaim`]. It holds no borrow of the
/// store, but must not outlive it: the store opened again on the same
/// databases does not wait for its batches.
pub struct HistoryReclaim<D: DatabaseTrait<FlatHistoricalTable>> {
    db: Arc<D>,
    shared: Arc<HistoryShared>,
    limits: ReclaimLimits,
}

/// What a batch of a reclamation did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimBatch {
    /// The rows of the overwrite log done.
    pub log_rows: usize,
    /// The versions removed.
    pub versions: usize,
    /// The commits whose rows were removed.
    pub commits: usize,
    /// Whether there is more to do below the floor.
    pub more: bool,
}

impl<D: DatabaseTrait<FlatHistoricalTable>> HistoryReclaim<D> {
    /// Runs the reclamation to the end, in batches. Each batch holds the lock
    /// of the writes of the history: a confirmation waits for one batch at
    /// most.
    pub fn run(self) -> Result<()> {
        while self.run_batch()?.more {}
        Ok(())
    }

    /// Runs one batch below the floor as it is now, within the limits (by
    /// default [`ReclaimLimits::default`]; see [`Self::with_limits`]).
    /// The removal of the versions of one key may be cut between batches.
    pub fn run_batch(&self) -> Result<ReclaimBatch> {
        let mut cursor = self.shared.writes.lock();
        let batch = self.batch(&mut cursor);
        MutexGuard::unlock_fair(cursor);
        batch
    }

    /// Sets the limits of each batch. A limit of 0 is taken as 1, so that
    /// every batch with work left makes progress.
    pub fn with_limits(mut self, limits: ReclaimLimits) -> Self {
        self.limits = ReclaimLimits {
            log_rows: limits.log_rows.max(1),
            versions: limits.versions.max(1),
            commits: limits.commits.max(1),
        };
        self
    }

    /// The limits of each batch.
    pub fn limits(&self) -> ReclaimLimits {
        self.limits
    }

    fn batch(&self, cursor: &mut ReclaimCursor) -> Result<ReclaimBatch> {
        let limits = self.limits;
        let db = &self.db;
        let floor = height_to_history_number(history_floor(db)?);
        let write_schema = D::write_schema();
        let mut done = ReclaimBatch::default();

        // The overwrite log.
        let index = db.view::<HistoryIndicesTable<FlatKeyValues>>()?;
        let changes = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<FlatKeyValues>>()?);
        let log = db.view::<OverwriteLogTable>()?;
        let mut next_log = None;
        // The keys done in this batch: their writes are not in `db` yet, and
        // nothing is left for them below the floor.
        let mut keys_done = HashSet::new();
        // The cursor is among the rows of its height: those before it are
        // removed if the height was below the floor then, kept if it was the
        // floor. Once the floor is above that height, the kept ones are
        // garbage: back to the start of the height.
        let (from, from_key) = &cursor.log;
        let from_key = if *from < floor {
            Box::default()
        } else {
            from_key.clone()
        };
        for item in log.iter(&ChangeKey::new(*from, from_key))? {
            let (row, _) = item?;
            let row = row.into_owned();
            let number = row.commit();
            if number > floor {
                break;
            }
            let stop = |next_log: &mut Option<_>, done: &mut ReclaimBatch| {
                *next_log = Some((number, row.key().clone()));
                done.more = true;
            };
            if done.log_rows >= limits.log_rows || done.versions >= limits.versions {
                stop(&mut next_log, &mut done);
                break;
            }
            if !keys_done.contains(row.key()) {
                let collected = gc_key_below::<D, FlatKeyValues>(
                    &index,
                    &changes,
                    row.key(),
                    floor,
                    limits.versions - done.versions,
                    &write_schema,
                )?;
                done.versions += collected.removed;
                if !collected.done {
                    stop(&mut next_log, &mut done);
                    break;
                }
                keys_done.insert(row.key().clone());
            }
            done.log_rows += 1;
            // A row at the floor stays: a tombstone there goes only once the
            // floor is above it.
            if number < floor {
                write_schema.write::<OverwriteLogTable>((Cow::Owned(row), None));
            }
        }
        let next_log = next_log.unwrap_or((floor, Box::default()));

        // The commit rows below the floor; the floor's own stays.
        let mut next_commits = floor;
        for item in db.view::<HistoryNumberTable>()?.iter(&cursor.commits)? {
            let (number, commit) = item?;
            if *number >= floor {
                next_commits = *number;
                break;
            }
            if done.commits >= limits.commits {
                next_commits = *number;
                done.more = true;
                break;
            }
            write_schema.write::<HistoryNumberTable>((Cow::Owned(*number), None));
            write_schema.write::<CommitIdTable>((Cow::Owned(*commit), None));
            done.commits += 1;
        }

        db.commit(write_schema)?;
        cursor.log = next_log;
        cursor.commits = next_commits.min(floor);
        Ok(done)
    }
}
