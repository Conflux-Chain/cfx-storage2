//! Serving snapshots without holding the store.
//!
//! [`LvmtStorage::historical_reader`] hands out a [`HistoricalReader`]: it
//! holds the two databases, not a borrow of the store, so the caller may let
//! the store go (e.g. release its lock) and prepare an export, or load its
//! chunks, while commits and confirmations go on. It reads historical commits
//! only (a commit still pending is not found). Pin the exported height with
//! [`LvmtStorage::pin_export`] while serving it.
//!
//! What a commit or a confirmation writes never changes what is read at a
//! historical commit: a commit writes the pending part and its own rows, a
//! confirmation writes above the historical tip and drops rows of discarded
//! forks only. Three other writes do, and the store keeps them apart from the
//! reads of a [`HistoricalReader`] (its [`ExportGate`]):
//!
//! - **GC** ([`LvmtStorage::gc_history`]): preparing an export reads below the
//!   exported height (root leaf checkpoints and the change rows above them),
//!   which GC may remove. While an export is being prepared GC does nothing
//!   and returns the current floor; while GC runs, a preparation waits. Loading
//!   a chunk reads the items at the pinned height and their anchor commits,
//!   which GC keeps, so it is not kept apart from GC.
//! - **Truncation** ([`LvmtStorage::truncate_history`]) and every **import**
//!   step ([`LvmtStorage::begin_import`], [`ImportSession::apply_chunk`],
//!   [`ImportSession::finalize`], [`ImportSession::abort`],
//!   [`LvmtStorage::abort_import`]): refused with
//!   [`SnapshotSyncError::ExportBeingPrepared`] while an export is being
//!   prepared (that may take long); they wait for the chunks being loaded
//!   (one chunk each), and while they run, preparations and loads wait. A
//!   truncation below `N` in the middle of a chunk would read older values for
//!   the rest of it; between two loads it only makes the next one fail.
//!
//! [`ImportSession::apply_chunk`]: super::ImportSession::apply_chunk
//! [`ImportSession::finalize`]: super::ImportSession::finalize
//! [`ImportSession::abort`]: super::ImportSession::abort

use std::sync::Arc;

use parking_lot::{Condvar, Mutex};

use crate::lvmt::table_name::{HistoricalTableName, PendingTableName};
use crate::{
    backends::DatabaseTrait,
    lvmt::{Result, SnapshotSyncError},
    middlewares::{historical_tip, CommitID, KeyValueStoreBulks, VersionedStoreReader},
};

use super::{
    auth_changes::AuthChangeTable,
    checkpoint::ProofConfig,
    example::LvmtStorage,
    snapshot_export::SnapshotExport,
    storage::{LvmtStoreReader, ProofTables},
};

/// Pauses for the host's integration tests, with the `test-hooks` feature (off
/// by default): set once for the whole process, every preparation through a
/// [`HistoricalReader`], or every chunk load, sleeps that long once it is kept
/// apart from the writers, before reading. So a truncation or an import step
/// made meanwhile meets it: refused with
/// [`SnapshotSyncError::ExportBeingPrepared`] during a preparation, waiting for
/// a load.
#[cfg(feature = "test-hooks")]
pub mod pauses {
    use std::{
        sync::atomic::{AtomicU64, Ordering},
        time::Duration,
    };

    static PREPARATION_MS: AtomicU64 = AtomicU64::new(0);
    static LOAD_MS: AtomicU64 = AtomicU64::new(0);

    /// Every later preparation pauses `pause` (zero: none).
    pub fn set_preparation_pause(pause: Duration) {
        PREPARATION_MS.store(pause.as_millis() as u64, Ordering::Relaxed);
    }

    /// Every later chunk load pauses `pause` (zero: none).
    pub fn set_load_pause(pause: Duration) {
        LOAD_MS.store(pause.as_millis() as u64, Ordering::Relaxed);
    }

    fn sleep(ms: &AtomicU64) {
        let ms = ms.load(Ordering::Relaxed);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }

    pub(super) fn in_preparation() {
        sleep(&PREPARATION_MS);
    }

    pub(super) fn in_load() {
        sleep(&LOAD_MS);
    }
}

/// Pauses for tests, set on a thread and run once there: in the middle of a
/// preparation (after the pass over the items), and in a chunk load (once it
/// is kept apart from the writers).
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::RefCell;

    type Hook = RefCell<Option<Box<dyn FnOnce()>>>;

    thread_local! {
        static MID_PREPARATION: Hook = RefCell::new(None);
        static MID_LOAD: Hook = RefCell::new(None);
    }

    fn run(hook: &'static std::thread::LocalKey<Hook>) {
        if let Some(f) = hook.with(|h| h.borrow_mut().take()) {
            f();
        }
    }

    pub(crate) fn set_mid_preparation(f: impl FnOnce() + 'static) {
        MID_PREPARATION.with(|h| *h.borrow_mut() = Some(Box::new(f)));
    }

    pub(crate) fn set_mid_load(f: impl FnOnce() + 'static) {
        MID_LOAD.with(|h| *h.borrow_mut() = Some(Box::new(f)));
    }

    pub(crate) fn mid_preparation() {
        run(&MID_PREPARATION);
    }

    pub(crate) fn mid_load() {
        run(&MID_LOAD);
    }
}

/// Keeps the reads of [`HistoricalReader`]s apart from the writes that would
/// change them, see the module docs. Shared by a store and its readers.
#[derive(Default)]
pub(super) struct ExportGate {
    state: Mutex<GateState>,
    changed: Condvar,
}

#[derive(Default)]
struct GateState {
    preparing: usize,
    loading: usize,
    writer: Option<Writer>,
    /// Truncations and import steps waiting for the loads to end: new loads
    /// and preparations wait behind them.
    waiting: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Writer {
    Gc,
    /// A truncation or an import step.
    Exclusive,
}

/// What a [`GateGuard`] holds, released when it is dropped.
enum Held {
    Preparing,
    Loading,
    Writer,
}

/// Holds the gate (not a borrow of the store, which a writer may reopen).
pub(super) struct GateGuard {
    gate: Arc<ExportGate>,
    held: Held,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        match self.held {
            Held::Preparing => state.preparing -= 1,
            Held::Loading => state.loading -= 1,
            Held::Writer => state.writer = None,
        }
        drop(state);
        self.gate.changed.notify_all();
    }
}

impl ExportGate {
    fn guard(self: &Arc<Self>, held: Held) -> GateGuard {
        GateGuard {
            gate: self.clone(),
            held,
        }
    }

    /// Waits for GC, a truncation or an import step to end.
    fn begin_preparing(self: &Arc<Self>) -> GateGuard {
        let mut state = self.state.lock();
        while state.writer.is_some() || state.waiting > 0 {
            self.changed.wait(&mut state);
        }
        state.preparing += 1;
        self.guard(Held::Preparing)
    }

    /// Waits for a truncation or an import step to end.
    fn begin_loading(self: &Arc<Self>) -> GateGuard {
        let mut state = self.state.lock();
        while state.writer == Some(Writer::Exclusive) || state.waiting > 0 {
            self.changed.wait(&mut state);
        }
        state.loading += 1;
        self.guard(Held::Loading)
    }

    /// For a truncation or an import step: refused while an export is being
    /// prepared; waits for the loads and any other writer to end.
    pub(super) fn begin_exclusive(self: &Arc<Self>) -> Result<GateGuard> {
        let mut state = self.state.lock();
        if state.preparing > 0 {
            return Err(SnapshotSyncError::ExportBeingPrepared.into());
        }
        state.waiting += 1;
        while state.loading > 0 || state.writer.is_some() {
            self.changed.wait(&mut state);
        }
        state.waiting -= 1;
        // No preparation began meanwhile: they wait while `waiting > 0`.
        debug_assert_eq!(state.preparing, 0);
        state.writer = Some(Writer::Exclusive);
        Ok(self.guard(Held::Writer))
    }

    /// For GC: `None` while an export is being prepared; waits for any other
    /// writer to end.
    pub(super) fn begin_gc(self: &Arc<Self>) -> Option<GateGuard> {
        let mut state = self.state.lock();
        while state.preparing == 0 && state.writer.is_some() {
            self.changed.wait(&mut state);
        }
        if state.preparing > 0 {
            return None;
        }
        state.writer = Some(Writer::Gc);
        Some(self.guard(Held::Writer))
    }
}

/// Prepares exports of historical commits and loads their chunks without a
/// borrow of the store, see the module docs. Cheap to make; holds no lock.
pub struct HistoricalReader<
    D: DatabaseTrait<HistoricalTableName>,
    P: DatabaseTrait<PendingTableName>,
> {
    historical_db: Arc<D>,
    pending_db: Arc<P>,
    proof_config: ProofConfig,
    gate: Arc<ExportGate>,
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// A reader of the historical commits that holds no borrow of the store,
    /// see [`HistoricalReader`].
    pub fn historical_reader(&self) -> HistoricalReader<D, P> {
        HistoricalReader {
            historical_db: self.historical_db.clone(),
            pending_db: self.pending_db.clone(),
            proof_config: self.proof_config(),
            gate: self.export_gate.clone(),
        }
    }
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>>
    HistoricalReader<D, P>
{
    /// A reader of the store's state as of now, without its pending part.
    fn reader(&self) -> Result<LvmtStoreReader<'_, 'static, P>> {
        let tip = historical_tip(&self.historical_db)?;
        let db = || self.historical_db.clone();
        Ok(LvmtStoreReader::new(
            self.pending_db.clone(),
            VersionedStoreReader::without_pending_part(db(), tip)?,
            VersionedStoreReader::without_pending_part(db(), tip)?,
            VersionedStoreReader::without_pending_part(db(), tip)?,
            KeyValueStoreBulks::new(Arc::new(self.pending_db.view::<AuthChangeTable>()?)),
            ProofTables::new(&self.historical_db)?,
            self.proof_config,
        ))
    }

    /// See [`LvmtStoreReader::prepare_snapshot`]; `commit` must be historical.
    pub fn prepare_snapshot(
        &self,
        commit: CommitID,
        max_chunk_bytes: usize,
    ) -> Result<SnapshotExport> {
        self.prepare_snapshot_with_base(commit, None, max_chunk_bytes)
    }

    /// See [`LvmtStoreReader::prepare_snapshot_with_base`]; `commit` must be
    /// historical, else [`SnapshotSyncError::CommitNotFound`].
    pub fn prepare_snapshot_with_base(
        &self,
        commit: CommitID,
        base: Option<(CommitID, u64)>,
        max_chunk_bytes: usize,
    ) -> Result<SnapshotExport> {
        let _preparing = self.gate.begin_preparing();
        #[cfg(feature = "test-hooks")]
        pauses::in_preparation();
        self.reader()?
            .prepare_snapshot_with_base(commit, base, max_chunk_bytes)
    }

    /// See [`SnapshotExport::load_chunk`], for an export prepared on this
    /// store.
    pub fn load_chunk(
        &self,
        export: &SnapshotExport,
        chunk_id: &[u8],
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        let _loading = self.gate.begin_loading();
        #[cfg(feature = "test-hooks")]
        pauses::in_load();
        #[cfg(test)]
        test_hooks::mid_load();
        export.load_chunk(&self.reader()?, chunk_id, max_bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, sync::Arc, thread, time::Duration};

    use super::ExportGate;
    use crate::lvmt::{LvmtError, SnapshotSyncError};

    fn wait_until(gate: &ExportGate, done: impl Fn(&super::GateState) -> bool) {
        while !done(&gate.state.lock()) {
            thread::yield_now();
        }
    }

    /// Who waits for whom, see the module docs.
    #[test]
    fn test_export_gate() {
        let gate = Arc::new(ExportGate::default());
        let refused = || {
            matches!(
                gate.begin_exclusive(),
                Err(LvmtError::SnapshotSync(
                    SnapshotSyncError::ExportBeingPrepared
                ))
            )
        };

        // A preparation: truncations and imports refused, GC skipped, loads
        // go on.
        let preparing = gate.begin_preparing();
        assert!(refused());
        assert!(gate.begin_gc().is_none());
        drop(gate.begin_loading());
        drop(preparing);

        thread::scope(|scope| {
            let gate = &gate;
            // GC: loads go on, a preparation waits for it to end.
            let gc = gate.begin_gc().unwrap();
            drop(gate.begin_loading());
            let (began, began_rx) = mpsc::channel();
            let waiting = scope.spawn(move || {
                let _p = gate.begin_preparing();
                began.send(()).unwrap();
            });
            assert!(began_rx.recv_timeout(Duration::from_millis(100)).is_err());
            drop(gc);
            waiting.join().unwrap();

            // A truncation waits for a load; a load or a preparation that comes
            // later waits behind it.
            let loading = gate.begin_loading();
            let (order, order_rx) = mpsc::channel();
            let truncation_order = order.clone();
            let truncating = scope.spawn(move || {
                let _w = gate.begin_exclusive().unwrap();
                truncation_order.send("truncation").unwrap();
            });
            wait_until(gate, |s| s.waiting == 1);
            let load_order = order.clone();
            let later_load = scope.spawn(move || {
                let _l = gate.begin_loading();
                load_order.send("load").unwrap();
            });
            let later_preparation = scope.spawn(move || {
                let _p = gate.begin_preparing();
                order.send("preparation").unwrap();
            });
            assert!(order_rx.recv_timeout(Duration::from_millis(100)).is_err());
            drop(loading);
            truncating.join().unwrap();
            later_load.join().unwrap();
            later_preparation.join().unwrap();
            assert_eq!(order_rx.recv().unwrap(), "truncation");
        });
        let state = gate.state.lock();
        assert_eq!((state.preparing, state.loading, state.waiting), (0, 0, 0));
        assert!(state.writer.is_none());
    }
}
