//! Confirming to history without holding the store while the history is
//! written.
//!
//! A confirmation makes a pending commit `R` (an ancestor of a pivot) the
//! pending root: the commits from the old root to the parent of `R` go to the
//! history, the forks off them are dropped. It runs in three parts:
//! - [`FlatStorage::prepare_confirm`] (`&self`): takes the path to confirm,
//!   each commit with its changes shared with the pending part, not copied;
//! - [`FlatConfirm::run`] (no borrow of the store): writes the path to the
//!   history, in batches of whole commits;
//! - [`FlatStorage::finish_confirm`] (`&mut self`): changes the pending root,
//!   copying no changes, and commits the pending db. What it leaves to do
//!   (writing a snapshot of the pending part, removing from the checked-out
//!   state the records of the confirmed commits, freeing their changes) is
//!   returned as [`AfterConfirm`], to run after releasing the lock around the
//!   store.
//!
//! # Reads while the history is ahead of the pending root
//!
//! Until the root changes, the history holds commits that are still pending.
//! Reads do not change:
//! - a pending commit reads the pending part first, then the history at the
//!   version of the parent of the pending root, which the new versions above
//!   it do not change (a read of the latest version checks that the index
//!   ends at it, else looks below);
//! - the commits written are still pending: their reads go to the pending
//!   part; and every key they change is read there by their descendants;
//! - [`FlatStorage::historical_tip`] is the parent of the pending root, not
//!   the tip of the historical db.
//!
//! # Stops
//!
//! Each batch commits a marker with it ([`ConfirmMarker`]): the old root and
//! `R`. Opening the store after a stop between the first batch and the commit
//! of the pending db finds the history ahead of the pending part, recovers the
//! pending part on the old root, writes the batches left and changes the root
//! to `R`: the confirmation is done.

use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{atomic::Ordering, Arc},
};

use nonempty::NonEmpty;

use super::{
    gc::confirm_noting_overwrites,
    history::HistoryShared,
    storage::{FlatStorage, PendingSchema, PendingSnapshot},
    tables::{FlatHistoricalTable, FlatPendingTable, HistoryNumberTable},
    FlatError, Result,
};
use crate::{
    backends::{
        serde::{Decode, Encode},
        DatabaseTrait, TableRead, TableSchema, WriteSchemaTrait,
    },
    errors::{DecResult, DecodeError, StorageError},
    middlewares::{
        confirm_ids_to_history, height_to_history_number, historical_tip, CommitID, CurrentPrune,
        Garbage, RecoverMap,
    },
};

/// How much a batch of [`FlatConfirm::run`] writes at most: commits are added
/// to a batch until their changes reach `changes`; a batch holds one commit at
/// least.
///
/// A batch is built in memory, then committed: a larger one takes more memory
/// and holds the lock of the writes of the history longer; a smaller one
/// merges fewer versions of a key changed by several of its commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfirmLimits {
    pub changes: usize,
}

impl Default for ConfirmLimits {
    /// 4194304 changes.
    fn default() -> Self {
        Self { changes: 1 << 22 }
    }
}

/// The records of the checked-out state looked at by one chunk of
/// [`AfterConfirm::run`].
const PRUNE_CHUNK: usize = 4096;

/// The confirmation whose history is being written: the height of the old
/// root, and the new root and its height. Committed with each batch.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct ConfirmMarker {
    pub start_height: u64,
    pub new_root: CommitID,
    pub new_root_height: u64,
}

const MARKER_LEN: usize = 8 + 32 + 8;

impl Encode for ConfirmMarker {
    fn encode(&self) -> Cow<[u8]> {
        let mut out = Vec::with_capacity(MARKER_LEN);
        out.extend_from_slice(&self.start_height.to_be_bytes());
        out.extend_from_slice(self.new_root.as_bytes());
        out.extend_from_slice(&self.new_root_height.to_be_bytes());
        Cow::Owned(out)
    }
}

impl Decode for ConfirmMarker {
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        if input.len() != MARKER_LEN {
            return Err(DecodeError::IncorrectLength);
        }
        let u64_at = |at: usize| u64::from_be_bytes(input[at..at + 8].try_into().expect("8"));
        Ok(Cow::Owned(ConfirmMarker {
            start_height: u64_at(0),
            new_root: CommitID::from_slice(&input[8..40]),
            new_root_height: u64_at(40),
        }))
    }
}

/// The marker of the latest confirmation whose history was written, under
/// key 0.
#[derive(Clone, Copy)]
pub(super) struct ConfirmInProgressTable;

impl TableSchema for ConfirmInProgressTable {
    type TableName = FlatHistoricalTable;
    const NAME: FlatHistoricalTable = FlatHistoricalTable::ConfirmInProgress;
    type Key = u64;
    type Value = ConfirmMarker;
}

/// The marker in `db`, if any.
pub(super) fn confirm_marker<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
) -> Result<Option<ConfirmMarker>> {
    Ok(db
        .view::<ConfirmInProgressTable>()?
        .get(&0)?
        .map(|marker| marker.into_owned()))
}

/// Removes the marker, in `write_schema`.
pub(super) fn remove_confirm_marker<D: DatabaseTrait<FlatHistoricalTable>>(
    write_schema: &D::WriteSchema,
) {
    write_schema.write::<ConfirmInProgressTable>((Cow::Owned(0), None));
}

/// The commit at `height` in the history of `db`, if any.
pub(super) fn historical_commit_at<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
    height: u64,
) -> Result<Option<CommitID>> {
    Ok(db
        .view::<HistoryNumberTable>()?
        .get(&height_to_history_number(height))?
        .map(|id| id.into_owned()))
}

/// Clears the flag of the confirmation running when dropped.
struct Running(Arc<HistoryShared>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.confirming.store(false, Ordering::Release);
    }
}

/// A confirmation prepared by [`FlatStorage::prepare_confirm`]: writes the
/// history of the path it confirms, without borrowing the store
/// ([`Self::run`]), then is finished by [`FlatStorage::finish_confirm`].
///
/// One runs at a time on a store; dropping it ends it. If it wrote some
/// batches, the history stays ahead of the pending root: the reads do not
/// change, and the next confirmation of the store (or its opening) goes on
/// from there.
pub struct FlatConfirm<D: DatabaseTrait<FlatHistoricalTable>> {
    db: Arc<D>,
    running: Running,
    /// The count of rewrites of the history when prepared: a truncation or an
    /// import step since ends this confirmation.
    rewrites: u64,
    marker: ConfirmMarker,
    /// The commits from the old root to the parent of the new one.
    path: Vec<(CommitID, Arc<RecoverMap<PendingSchema>>)>,
    /// The first commit of the path not written yet.
    next: usize,
    limits: ConfirmLimits,
    /// Stops after this many batches, as if the process stopped there.
    #[cfg(test)]
    pub(super) crash_after_batches: Option<usize>,
    #[cfg(test)]
    batches: usize,
}

impl<D: DatabaseTrait<FlatHistoricalTable>> FlatConfirm<D> {
    /// The same confirmation with batches of these limits.
    pub fn with_limits(mut self, limits: ConfirmLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The height of the new pending root.
    pub fn height(&self) -> u64 {
        self.marker.new_root_height
    }

    /// The new pending root.
    pub fn new_root(&self) -> CommitID {
        self.marker.new_root
    }

    /// Whether the whole path is written to the history.
    pub fn is_written(&self) -> bool {
        self.next == self.path.len()
    }

    /// Writes the history of the path, in batches; see [`Self::run_batch`].
    pub fn run(&mut self) -> Result<()> {
        while self.run_batch()? {}
        Ok(())
    }

    /// Writes the next batch of the history, if any is left; returns whether
    /// it wrote one. Each batch holds the lock of the writes of the history
    /// while it is built and committed, and fails with
    /// [`FlatError::ConfirmCancelled`] if a truncation or an import step
    /// rewrote the history since the confirmation was prepared.
    pub fn run_batch(&mut self) -> Result<bool> {
        if self.is_written() {
            return Ok(false);
        }
        let shared = self.running.0.clone();
        let _writes = shared.writes.lock();
        if shared.rewrites.load(Ordering::Acquire) != self.rewrites {
            return Err(FlatError::ConfirmCancelled);
        }
        let first = self.next;
        let mut end = first;
        let mut changes = 0;
        while end < self.path.len() && (end == first || changes < self.limits.changes) {
            changes += self.path[end].1.len();
            end += 1;
        }
        let start_height = self.marker.start_height + first as u64;
        let write_schema = D::write_schema();
        let ids = NonEmpty::from_vec(self.path[first..end].iter().map(|(id, _)| *id).collect())
            .expect("a batch holds one commit at least");
        confirm_ids_to_history::<_, D>(self.db.clone(), start_height, &ids, &write_schema)?;
        confirm_noting_overwrites(
            self.db.clone(),
            self.path[first..end]
                .iter()
                .enumerate()
                .map(|(delta, (_, changes))| {
                    let map: HashMap<_, _> = changes
                        .iter()
                        .map(|(key, record)| (key.clone(), record.value.clone()))
                        .collect();
                    (start_height + delta as u64, map)
                }),
            &write_schema,
        )?;
        write_schema
            .write::<ConfirmInProgressTable>((Cow::Owned(0), Some(Cow::Owned(self.marker))));
        self.db.commit(write_schema)?;
        self.next = end;
        #[cfg(test)]
        {
            self.batches += 1;
            if self.crash_after_batches == Some(self.batches) {
                return Err(super::storage::crashed());
            }
        }
        Ok(true)
    }
}

/// What [`FlatStorage::finish_confirm`] leaves to do: run it after releasing
/// the lock around the store. Holds no borrow of the store.
pub struct AfterConfirm<P: DatabaseTrait<FlatPendingTable>> {
    snapshot: Option<PendingSnapshot<P>>,
    prune: CurrentPrune<PendingSchema>,
    garbage: Garbage<PendingSchema>,
    path: Vec<(CommitID, Arc<RecoverMap<PendingSchema>>)>,
}

impl<P: DatabaseTrait<FlatPendingTable>> AfterConfirm<P> {
    /// Writes the snapshot of the pending part if one is due (see
    /// [`PendingSnapshot`]), removes from the checked-out state the records of
    /// the confirmed commits in short chunks, and frees the changes of the
    /// commits removed from the pending part. Never needed for correctness:
    /// dropping it only skips the snapshot and the removal.
    pub fn run(self) -> Result<()> {
        let Self {
            snapshot,
            prune,
            garbage,
            path,
        } = self;
        if let Some(snapshot) = snapshot {
            snapshot.run()?;
        }
        prune.run(PRUNE_CHUNK);
        drop(garbage);
        drop(path);
        Ok(())
    }

    /// The snapshot due, to write with [`PendingSnapshot::run`]; the rest is
    /// done when this is dropped.
    pub fn into_snapshot(self) -> Option<PendingSnapshot<P>> {
        let Self {
            snapshot, prune, ..
        } = self;
        prune.run(PRUNE_CHUNK);
        snapshot
    }
}

impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// Prepares the confirmation to history of the ancestor of `pivot` at
    /// `height`, which becomes the pending root, and of the pending commits
    /// below it; `None` if it is the pending root already. See
    /// [`super::confirm`] for the three parts of a confirmation.
    ///
    /// Takes time linear in the commits confirmed, not in their changes.
    /// Fails with [`FlatError::ConfirmInProgress`] while another confirmation
    /// of the store is not dropped, and with [`FlatError::ImportInProgress`]
    /// while an import is written.
    ///
    /// If an earlier confirmation wrote part of its history and was dropped
    /// (or the process stopped), this one goes on from it: its path must
    /// contain what was written.
    pub fn prepare_confirm(&self, height: u64, pivot: CommitID) -> Result<Option<FlatConfirm<D>>> {
        if self.importing.is_some() {
            return Err(FlatError::ImportInProgress);
        }
        let new_root = self.cache.get_ancestor_commit_at_height(height, pivot)?;
        self.prepare_confirm_to(new_root)
    }

    /// See [`Self::prepare_confirm`]: the new root is `new_root`.
    pub(super) fn prepare_confirm_to(&self, new_root: CommitID) -> Result<Option<FlatConfirm<D>>> {
        self.check_not_resetting()?;
        let shared = self.history.clone();
        if shared
            .confirming
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(FlatError::ConfirmInProgress);
        }
        let running = Running(shared.clone());
        let Some(path) = self.cache.confirmed_path(new_root)? else {
            return Ok(None);
        };
        let start_height = self.cache.get_height_of_root();
        let marker = ConfirmMarker {
            start_height,
            new_root,
            new_root_height: start_height + path.len() as u64,
        };
        // What an earlier confirmation wrote: the history above the parent of
        // the pending root, which must be the start of this path.
        let written = match historical_tip(&self.historical_db)? {
            Some((_, tip)) if tip >= start_height => tip - start_height + 1,
            _ => 0,
        };
        if written as usize > path.len() {
            return Err(FlatError::ConfirmBelowHistory {
                height: marker.new_root_height,
                written_to: start_height + written - 1,
            });
        }
        for (delta, (id, _)) in path.iter().take(written as usize).enumerate() {
            let at = start_height + delta as u64;
            if historical_commit_at(&self.historical_db, at)? != Some(*id) {
                return Err(StorageError::ConsistencyCheckFailure.into());
            }
        }
        Ok(Some(FlatConfirm {
            db: self.historical_db.clone(),
            running,
            rewrites: shared.rewrites.load(Ordering::Acquire),
            marker,
            path,
            next: written as usize,
            limits: ConfirmLimits::default(),
            #[cfg(test)]
            crash_after_batches: self.crash_at.and_then(|point| match point {
                super::storage::CrashPoint::ConfirmAfterBatch(n) => Some(n),
                _ => None,
            }),
            #[cfg(test)]
            batches: 0,
        }))
    }

    /// Finishes `confirm`, whose history is written ([`FlatConfirm::run`]):
    /// changes the pending root and commits the pending db. Takes time linear
    /// in the commits removed from the pending part (the confirmed ones and
    /// the forks dropped), not in their changes; the rest is returned, to run
    /// after releasing the lock around the store.
    ///
    /// Fails with [`FlatError::ConfirmCancelled`] if a truncation or an import
    /// rewrote the history since it was prepared (or it was prepared by
    /// another store), and with [`FlatError::ConfirmNotWritten`] if its
    /// history is not all written.
    pub fn finish_confirm(&mut self, confirm: FlatConfirm<D>) -> Result<AfterConfirm<P>> {
        let shared = &confirm.running.0;
        if !Arc::ptr_eq(shared, &self.history)
            || shared.rewrites.load(Ordering::Acquire) != confirm.rewrites
        {
            return Err(FlatError::ConfirmCancelled);
        }
        if !confirm.is_written() {
            return Err(FlatError::ConfirmNotWritten);
        }
        if self.cache.get_height_of_root() != confirm.marker.start_height {
            return Err(StorageError::ConsistencyCheckFailure.into());
        }
        let write_schema = P::write_schema();
        let changed = self
            .cache
            .change_root_by_ids_deferring_snapshot(confirm.marker.new_root, &write_schema)?
            .ok_or(StorageError::ConsistencyCheckFailure)?;
        #[cfg(test)]
        if self.crash_at == Some(super::storage::CrashPoint::ConfirmBeforePendingCommit) {
            return Err(super::storage::crashed());
        }
        self.pending_db.commit(write_schema)?;
        let FlatConfirm { path, running, .. } = confirm;
        drop(running);
        Ok(AfterConfirm {
            snapshot: changed
                .snapshot
                .map(|snapshot| self.pending_snapshot(snapshot)),
            prune: changed.prune,
            garbage: changed.garbage,
            path,
        })
    }

    /// Goes on with the confirmation whose history is ahead of the pending
    /// root after a stop, see [`super::confirm`].
    pub(super) fn resume_confirm(&mut self, new_root: CommitID) -> Result<()> {
        let mut confirm = self
            .prepare_confirm_to(new_root)?
            .ok_or(StorageError::ConsistencyCheckFailure)?;
        confirm.run()?;
        self.finish_confirm(confirm)?.run()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_marker_round_trip() {
        let marker = ConfirmMarker {
            start_height: 7,
            new_root: CommitID::repeat_byte(9),
            new_root_height: 1 << 40,
        };
        let decoded = ConfirmMarker::decode(&marker.encode())
            .unwrap()
            .into_owned();
        assert_eq!(decoded, marker);
        assert!(ConfirmMarker::decode(&[1, 2, 3]).is_err());
    }
}
