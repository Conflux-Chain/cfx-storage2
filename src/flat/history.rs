//! Reads of the history that last longer than a borrow of the store: exports
//! and iterations, in batches.
//!
//! A batch reads the history at one version. Confirmations only add versions
//! above it, so they do not change what it reads; the writes that rewrite the
//! history (truncations, the steps of an import, collections) are kept apart
//! from the batches by a lock, the batches taking it shared. Between batches:
//! - a collection does not raise the floor above a pinned height
//!   ([`HistoryPin`]), which an export or an iteration holds while it lasts;
//! - truncations and import steps count themselves, and an iteration that
//!   sees the count change fails with [`FlatError::HistoryRewritten`] instead
//!   of mixing two histories.

use std::{
    collections::{BTreeMap, VecDeque},
    ops::Bound,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

use parking_lot::{Mutex, RwLock};

use super::{
    tables::{CommitIdTable, FlatHistoricalTable, FlatKeyValues, ReadableRangeTable},
    value::StoredValue,
    FlatError, Result,
};
use crate::{
    backends::{DatabaseTrait, TableRead},
    errors::StorageError,
    middlewares::{
        history_number_to_height, readable_range_containing, scan_history,
        table_schema::{HistoryChangeTable, HistoryIndicesTable},
        CommitID, HistoryNumber, KeyValueStoreBulks,
    },
};

/// What the store and its detached readers share about the history.
#[derive(Default)]
pub(super) struct HistoryShared {
    /// Shared by a batch, exclusive for a rewrite of the history.
    pub lock: RwLock<()>,
    /// The number of truncations and import steps so far.
    pub rewrites: AtomicU64,
    /// The pinned heights, with their counts.
    pins: Mutex<BTreeMap<u64, usize>>,
    /// Taken by the writes of the history that read what they rewrite:
    /// confirmations, truncations, import steps, and the batches of a
    /// reclamation ([`super::HistoryReclaim`]). Not by the floor's.
    pub writes: Mutex<ReclaimCursor>,
    /// Whether a confirmation ([`super::FlatConfirm`]) is alive.
    pub confirming: AtomicBool,
    /// Whether the store is being reset to a height, or a reset failed midway
    /// (see [`super::removal`]).
    pub resetting: AtomicBool,
}

/// Where a reclamation goes on: the rows of the history below the floor it has
/// not removed yet are at these keys or above.
#[derive(Default, Debug)]
pub(super) struct ReclaimCursor {
    /// In the overwrite log.
    pub log: (HistoryNumber, Box<[u8]>),
    /// In the commit tables.
    pub commits: HistoryNumber,
}

impl ReclaimCursor {
    /// Back to `first` at most, after the history from `first` up was removed:
    /// what is written there next may be below the floor one day.
    pub fn rewind_to(&mut self, first: HistoryNumber) {
        if self.log.0 >= first {
            self.log = (first, Box::default());
        }
        self.commits = self.commits.min(first);
    }
}

impl HistoryShared {
    /// Counts a rewrite of the history; call holding the lock exclusively.
    pub fn count_rewrite(&self) {
        self.rewrites.fetch_add(1, Ordering::AcqRel);
    }

    fn rewrites(&self) -> u64 {
        self.rewrites.load(Ordering::Acquire)
    }

    /// The lowest pinned height, if any.
    pub fn lowest_pin(&self) -> Option<u64> {
        self.pins.lock().keys().next().copied()
    }

    /// Pins `height`; call holding the lock, after checking that the state at
    /// `height` is readable.
    fn pin(self: &Arc<Self>, height: u64) -> HistoryPin {
        *self.pins.lock().entry(height).or_default() += 1;
        HistoryPin {
            shared: self.clone(),
            height,
        }
    }
}

/// Keeps the state at a height readable while it lives:
/// [`super::FlatStorage::gc_history`] does not raise the floor above it.
pub struct HistoryPin {
    shared: Arc<HistoryShared>,
    height: u64,
}

impl HistoryPin {
    pub fn height(&self) -> u64 {
        self.height
    }
}

impl Drop for HistoryPin {
    fn drop(&mut self) {
        let mut pins = self.shared.pins.lock();
        if let Some(count) = pins.get_mut(&self.height) {
            *count -= 1;
            if *count == 0 {
                pins.remove(&self.height);
            }
        }
    }
}

/// The history number of `commit`, if it is a historical commit whose state is
/// readable.
pub(super) fn readable_history_number<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
    commit: &CommitID,
) -> Result<HistoryNumber> {
    let number = db
        .view::<CommitIdTable>()?
        .get(commit)?
        .ok_or(StorageError::CommitIDNotFound)?
        .into_owned();
    let ranges = db.view::<ReadableRangeTable>()?;
    readable_range_containing(&*ranges, history_number_to_height(number))?
        .ok_or(StorageError::StateUnavailable(*commit))?;
    Ok(number)
}

/// A batch of an export or an iteration.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Batch {
    /// The keys and their values, in key order. Deleted keys are not listed.
    pub items: Vec<(Box<[u8]>, Box<[u8]>)>,
    /// Where the next batch starts (inclusive); `None` if this one is the last.
    pub next: Option<Box<[u8]>>,
}

/// Collects up to `limit` items, in key order from `from` while `within`
/// holds, of the state at `version` in the history (`None`: no history)
/// overlaid with `pending` (sorted, consumed as it is passed).
fn collect_batch<D: DatabaseTrait<FlatHistoricalTable>>(
    db: &Arc<D>,
    version: Option<HistoryNumber>,
    from: Box<[u8]>,
    within: impl Fn(&[u8]) -> bool,
    pending: &mut VecDeque<(Box<[u8]>, StoredValue)>,
    limit: usize,
) -> Result<Batch> {
    let mut batch = Batch::default();
    let full = |batch: &Batch| batch.items.len() >= limit.max(1);
    let emit = |batch: &mut Batch, key: Box<[u8]>, value: StoredValue| {
        if let Some(value) = value.into_value() {
            batch.items.push((key, value));
        }
    };
    if let Some(version) = version {
        let index = db.view::<HistoryIndicesTable<FlatKeyValues>>()?;
        let changes = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<FlatKeyValues>>()?);
        scan_history::<FlatKeyValues>(&index, &changes, version, from, |key, _, value| {
            if !within(&key) {
                return Ok(false);
            }
            while pending.front().is_some_and(|(p, _)| *p < key) {
                if full(&batch) {
                    batch.next = pending.front().map(|(p, _)| p.clone());
                    return Ok(false);
                }
                let (p, v) = pending.pop_front().expect("not empty");
                emit(&mut batch, p, v);
            }
            if full(&batch) {
                batch.next = Some(key);
                return Ok(false);
            }
            match pending.front() {
                Some((p, _)) if *p == key => {
                    let (p, v) = pending.pop_front().expect("not empty");
                    emit(&mut batch, p, v);
                }
                _ => emit(&mut batch, key, value),
            }
            Ok(true)
        })?;
        if batch.next.is_some() {
            return Ok(batch);
        }
    }
    while let Some((p, _)) = pending.front() {
        if !within(p) {
            break;
        }
        if full(&batch) {
            batch.next = Some(p.clone());
            break;
        }
        let (p, v) = pending.pop_front().expect("not empty");
        emit(&mut batch, p, v);
    }
    Ok(batch)
}

/// Reads of the history alone, detached from the store: they need no borrow of
/// it, nor of a lock around it. See the module docs.
pub struct FlatHistory<D: DatabaseTrait<FlatHistoricalTable>> {
    pub(super) db: Arc<D>,
    pub(super) shared: Arc<HistoryShared>,
}

impl<D: DatabaseTrait<FlatHistoricalTable>> Clone for FlatHistory<D> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            shared: self.shared.clone(),
        }
    }
}

impl<D: DatabaseTrait<FlatHistoricalTable>> FlatHistory<D> {
    /// Pins the height of `commit`, a historical commit whose state is
    /// readable: it stays readable while the pin lives.
    pub fn pin(&self, commit: &CommitID) -> Result<HistoryPin> {
        let _batch = self.shared.lock.read();
        self.shared.check_not_resetting()?;
        let number = readable_history_number(&self.db, commit)?;
        Ok(self.shared.pin(history_number_to_height(number)))
    }

    /// A batch of the export of the state of `commit`, a historical commit
    /// whose state is readable: up to `limit` keys (at least one) from `from`
    /// (inclusive) to `to` (exclusive, `None`: to the end), with their values,
    /// in key order; deleted keys are not listed. The next batch starts at
    /// [`Batch::next`].
    ///
    /// Each batch stands alone. Pin the commit ([`Self::pin`]) for the whole
    /// export, so that a collection does not remove it in between.
    pub fn export(
        &self,
        commit: &CommitID,
        from: &[u8],
        to: Option<&[u8]>,
        limit: usize,
    ) -> Result<Batch> {
        let _batch = self.shared.lock.read();
        self.shared.check_not_resetting()?;
        let number = readable_history_number(&self.db, commit)?;
        collect_batch(
            &self.db,
            Some(number),
            Box::from(from),
            |key| to.map_or(true, |to| key < to),
            &mut VecDeque::new(),
            limit,
        )
    }
}

/// The keys starting with `prefix`: `[prefix, the first byte string above
/// them)`.
pub(super) fn prefix_range(prefix: &[u8]) -> (Bound<Box<[u8]>>, Bound<Box<[u8]>>) {
    let mut upper = prefix.to_vec();
    while upper.last() == Some(&0xff) {
        upper.pop();
    }
    let end = match upper.last_mut() {
        Some(last) => {
            *last += 1;
            Bound::Excluded(upper.into_boxed_slice())
        }
        None => Bound::Unbounded,
    };
    (Bound::Included(Box::from(prefix)), end)
}

/// An iteration over the keys starting with a prefix in the state of a commit,
/// in key order, in batches ([`Self::next_batch`]); see
/// [`super::FlatStorage::iter_prefix`].
pub struct PrefixIter<D: DatabaseTrait<FlatHistoricalTable>> {
    pub(super) history: FlatHistory<D>,
    pub(super) prefix: Box<[u8]>,
    /// The version of the history read (`None`: no history).
    pub(super) version: Option<HistoryNumber>,
    /// The changes of the pending part on the path to the commit, sorted, the
    /// ones not passed yet.
    pub(super) pending: VecDeque<(Box<[u8]>, StoredValue)>,
    /// Where the next batch starts; `None` when done.
    pub(super) next: Option<Box<[u8]>>,
    /// The rewrites of the history when the iteration began.
    pub(super) rewrites: u64,
    pub(super) _pin: Option<HistoryPin>,
}

impl<D: DatabaseTrait<FlatHistoricalTable>> PrefixIter<D> {
    /// The next batch: up to `limit` keys (at least one) with their values;
    /// `None` when the iteration is done.
    ///
    /// Fails with [`FlatError::HistoryRewritten`] if the history was truncated
    /// or an import step was written since the iteration began.
    pub fn next_batch(&mut self, limit: usize) -> Result<Option<Vec<(Box<[u8]>, Box<[u8]>)>>> {
        let Some(from) = self.next.take() else {
            return Ok(None);
        };
        let shared = self.history.shared.clone();
        let _batch = shared.lock.read();
        if shared.rewrites() != self.rewrites {
            self.next = Some(from);
            return Err(FlatError::HistoryRewritten);
        }
        let prefix = &self.prefix;
        let batch = collect_batch(
            &self.history.db,
            self.version,
            from,
            |key| key.starts_with(prefix),
            &mut self.pending,
            limit,
        )?;
        self.next = batch.next;
        Ok(Some(batch.items))
    }
}

/// Begins an iteration: `shared` is held by the caller.
pub(super) fn begin_prefix_iter<D: DatabaseTrait<FlatHistoricalTable>>(
    history: FlatHistory<D>,
    prefix: &[u8],
    version: Option<HistoryNumber>,
    pending: VecDeque<(Box<[u8]>, StoredValue)>,
) -> PrefixIter<D> {
    let pin = version.map(|n| history.shared.pin(history_number_to_height(n)));
    let rewrites = history.shared.rewrites();
    PrefixIter {
        history,
        prefix: Box::from(prefix),
        version,
        pending,
        next: Some(Box::from(prefix)),
        rewrites,
        _pin: pin,
    }
}
