//! The flat store against a model: a map of the state of every commit.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{
    gc::ReclaimLimits,
    storage::{CrashPoint, CRASH_ON_OPEN},
    CommitID, ConfirmLimits, FlatError, FlatHistoricalTable, FlatPendingTable, FlatStorage,
    PendingCleanupLimits,
};
use crate::{
    backends::{impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, WrappedInMemoryDb},
    errors::StorageError,
    middlewares::{clear_dir, clear_dir_then_create, pending_cleanup_test_hooks},
};

type State = BTreeMap<Box<[u8]>, Box<[u8]>>;
type Changes = Vec<(Box<[u8]>, Option<Box<[u8]>>)>;

/// A commit of the model.
#[derive(Clone)]
struct Node {
    parent: Option<CommitID>,
    height: u64,
    state: State,
}

/// What the store should hold: every commit ever made, and which are still
/// there and readable.
#[derive(Default, Clone)]
struct Model {
    nodes: HashMap<CommitID, Node>,
    /// The historical commits, by height.
    history: Vec<CommitID>,
    /// The pending commits.
    pending: BTreeSet<CommitID>,
    floor: u64,
    next_id: u64,
}

impl Model {
    fn new_id(&mut self) -> CommitID {
        self.next_id += 1;
        CommitID::from_low_u64_be(self.next_id)
    }

    fn commit(&mut self, parent: Option<CommitID>, changes: &Changes) -> CommitID {
        let (height, mut state) = match parent {
            Some(p) => (self.nodes[&p].height + 1, self.nodes[&p].state.clone()),
            None => (0, State::new()),
        };
        for (k, v) in changes {
            match v {
                Some(v) => state.insert(k.clone(), v.clone()),
                None => state.remove(k),
            };
        }
        let id = self.new_id();
        self.nodes.insert(
            id,
            Node {
                parent,
                height,
                state,
            },
        );
        self.pending.insert(id);
        id
    }

    fn ancestor(&self, mut c: CommitID, height: u64) -> CommitID {
        while self.nodes[&c].height > height {
            c = self.nodes[&c].parent.unwrap();
        }
        c
    }

    fn is_descendant(&self, mut c: CommitID, of: CommitID) -> bool {
        loop {
            if c == of {
                return true;
            }
            match self.nodes[&c].parent {
                Some(p) if self.pending.contains(&p) => c = p,
                _ => return false,
            }
        }
    }

    /// Confirms the ancestor of `pivot` at `height` and below.
    fn confirm(&mut self, height: u64, pivot: CommitID) {
        let root = self.ancestor(pivot, height);
        let mut path = vec![];
        let mut c = root;
        while let Some(p) = self.nodes[&c].parent.filter(|p| self.pending.contains(p)) {
            path.push(p);
            c = p;
        }
        path.reverse();
        self.history.extend(path.iter().copied());
        let kept: BTreeSet<_> = self
            .pending
            .iter()
            .copied()
            .filter(|c| self.is_descendant(*c, root))
            .collect();
        self.pending = kept;
    }

    fn truncate(&mut self, height: u64) {
        self.history.truncate(height as usize + 1);
        self.pending.clear();
    }

    fn pending_root_height(&self) -> u64 {
        self.history.len() as u64
    }

    fn readable(&self) -> Vec<CommitID> {
        self.history[self.floor as usize..]
            .iter()
            .chain(self.pending.iter())
            .copied()
            .collect()
    }
}

fn gen_changes(rng: &mut StdRng, keys: u64) -> Changes {
    (0..rng.gen_range(0..12))
        .map(|_| {
            let k = rng.gen_range(0..keys);
            let key: Box<[u8]> = if k % 7 == 0 {
                // Keys that are prefixes of others.
                Box::from(&k.to_be_bytes()[..7])
            } else {
                Box::from(&k.to_be_bytes()[..])
            };
            let value = match rng.gen_range(0..10) {
                0..=2 => None,
                3 => Some(Box::from(&[][..])),
                _ => Some(Box::from(&rng.gen::<u32>().to_be_bytes()[..])),
            };
            (key, value)
        })
        .collect()
}

fn all_keys(keys: u64) -> Vec<Box<[u8]>> {
    (0..keys)
        .flat_map(|k| {
            let full = k.to_be_bytes();
            [Box::from(&full[..]), Box::from(&full[..7])]
        })
        .collect()
}

/// Reads every key at every readable commit, and checks that the commits that
/// are not readable are refused.
fn check<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
    model: &Model,
    keys: u64,
) {
    let reader = store.as_reader().unwrap();
    let readable: HashSet<_> = model.readable().into_iter().collect();
    for (id, node) in &model.nodes {
        if !readable.contains(id) {
            assert!(
                reader.get(id, &[0]).is_err(),
                "commit at height {} should not be readable",
                node.height
            );
            continue;
        }
        assert!(reader.is_readable(id).unwrap());
        for key in all_keys(keys) {
            assert_eq!(
                reader.get(id, &key).unwrap().as_deref(),
                node.state.get(&key).map(|v| &v[..]),
                "height {}, key {key:?}",
                node.height
            );
        }
    }
    // Iterations and exports, on some commits.
    let mut rng = StdRng::seed_from_u64(model.next_id);
    let history = store.history();
    for id in model.readable() {
        if rng.gen_range(0..4) != 0 {
            continue;
        }
        let state = &model.nodes[&id].state;
        let prefix: Box<[u8]> = match rng.gen_range(0..3) {
            0 => Box::from(&[][..]),
            1 => Box::from(&[0u8; 6][..]),
            _ => Box::from(&rng.gen_range(0..keys).to_be_bytes()[..7]),
        };
        let expected: Vec<_> = state
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let checked_out = store.checked_out();
        let mut iter = store.iter_prefix(&id, &prefix).unwrap();
        let mut got = vec![];
        let limit = rng.gen_range(1..8);
        while let Some(batch) = iter.next_batch(limit).unwrap() {
            assert!(batch.len() <= limit);
            got.extend(batch);
        }
        assert_eq!(got, expected, "prefix {prefix:?}");
        assert_eq!(store.checked_out(), checked_out);

        if !model.pending.contains(&id) {
            let from: Box<[u8]> = Box::from(&rng.gen_range(0..keys).to_be_bytes()[..6]);
            let to: Option<Box<[u8]>> = rng
                .gen_bool(0.5)
                .then(|| Box::from(&rng.gen_range(0..keys).to_be_bytes()[..]));
            let expected: Vec<_> = state
                .range(from.clone()..)
                .filter(|(k, _)| to.as_ref().map_or(true, |to| *k < to))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let mut got = vec![];
            let mut next = Some(from);
            while let Some(from) = next {
                let batch = history.export(&id, &from, to.as_deref(), limit).unwrap();
                assert!(batch.items.len() <= limit);
                got.extend(batch.items);
                next = batch.next;
            }
            assert_eq!(got, expected);
        }
    }

    assert_eq!(
        store.historical_tip().unwrap(),
        model
            .history
            .last()
            .map(|c| (*c, model.history.len() as u64 - 1))
    );
    assert_eq!(store.height_of_pending_root(), model.pending_root_height());
    assert_eq!(store.history_floor().unwrap(), model.floor);
}

/// A commit on a random pending commit (the historical tip if there is none).
fn random_commit<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    rng: &mut StdRng,
    store: &mut FlatStorage<D, P>,
    model: &mut Model,
    keys: u64,
) {
    let parent = if model.pending.is_empty() {
        model.history.last().copied()
    } else {
        let pending: Vec<_> = model.pending.iter().copied().collect();
        Some(pending[rng.gen_range(0..pending.len())])
    };
    let changes = gen_changes(rng, keys);
    let id = model.commit(parent, &changes);
    store.commit(parent, id, changes).unwrap();
}

/// A confirmation in its three parts, with small batches, commits, checkouts
/// and reads in between; dropped after a batch now and then, then resumed,
/// finished by reopening the store, or ended by a truncation.
fn confirm_in_parts<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    rng: &mut StdRng,
    store: &mut FlatStorage<D, P>,
    model: &mut Model,
    keys: u64,
    (height, pivot): (u64, CommitID),
    (historical_db, pending_db): (&Arc<D>, &Arc<P>),
) {
    let Some(confirm) = store.prepare_confirm(height, pivot).unwrap() else {
        model.confirm(height, pivot);
        return;
    };
    assert!(matches!(
        store.prepare_confirm(height, pivot),
        Err(FlatError::ConfirmInProgress)
    ));
    let mut confirm = confirm.with_limits(ConfirmLimits {
        changes: rng.gen_range(1..20),
    });
    loop {
        for _ in 0..rng.gen_range(0..3) {
            match rng.gen_range(0..6) {
                0..=2 => random_commit(rng, store, model, keys),
                3 | 4 => {
                    let pending: Vec<_> = model.pending.iter().copied().collect();
                    let c = pending[rng.gen_range(0..pending.len())];
                    store.checkout_current(c).unwrap();
                }
                _ => check(store, model, keys),
            }
        }
        if !confirm.run_batch().unwrap() {
            break;
        }
        if rng.gen_bool(0.85) {
            continue;
        }
        let top = model.history.len() as u64;
        match rng.gen_range(0..4) {
            // Dropped, then confirmed again.
            0 => {
                drop(confirm);
                model.confirm(height, pivot);
                store.confirm(height, pivot).unwrap();
            }
            // Dropped, then the store reopened: the confirmation is finished.
            1 => {
                drop(confirm);
                model.confirm(height, pivot);
                *store = FlatStorage::new(historical_db.clone(), pending_db.clone()).unwrap();
            }
            // Dropped, then a truncation: it ends.
            2 if top > model.floor => {
                drop(confirm);
                let height = rng.gen_range(model.floor..top);
                model.truncate(height);
                store.truncate_history(height).unwrap();
            }
            // A truncation while it runs: it ends.
            _ if top > model.floor => {
                let height = rng.gen_range(model.floor..top);
                model.truncate(height);
                store.truncate_history(height).unwrap();
                if !confirm.is_written() {
                    assert!(matches!(
                        confirm.run_batch(),
                        Err(FlatError::ConfirmCancelled)
                    ));
                }
                assert!(matches!(
                    store.finish_confirm(confirm),
                    Err(FlatError::ConfirmCancelled)
                ));
            }
            _ => {
                drop(confirm);
                model.confirm(height, pivot);
                store.confirm(height, pivot).unwrap();
            }
        }
        check(store, model, keys);
        return;
    }
    check(store, model, keys);
    model.confirm(height, pivot);
    let after = store.finish_confirm(confirm).unwrap();
    match rng.gen_range(0..3) {
        0 => after.run().unwrap(),
        1 => {
            if let Some(snapshot) = after.into_snapshot() {
                snapshot.run().unwrap();
            }
        }
        _ => drop(after),
    }
}

/// Random commits, forks, checkouts, confirmations, collections and
/// truncations; the store is reopened now and then.
fn run<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    seed: u64,
    rounds: usize,
    historical_db: Arc<D>,
    pending_db: Arc<P>,
) {
    let mut rng = StdRng::seed_from_u64(seed);
    let keys = 30;
    let mut store = FlatStorage::new(historical_db.clone(), pending_db.clone()).unwrap();
    let mut model = Model::default();
    // How many confirmations moved commits to history, collections raised the
    // floor, truncations removed commits, and reopenings.
    let mut done = [0usize; 4];
    for round in 0..rounds {
        match rng.gen_range(0..100) {
            // A commit on a pending commit; on the historical tip (or as the
            // first commit) if there is none.
            0..=59 => {
                let parent = if model.pending.is_empty() {
                    model.history.last().copied()
                } else {
                    let pending: Vec<_> = model.pending.iter().copied().collect();
                    Some(pending[rng.gen_range(0..pending.len())])
                };
                let changes = gen_changes(&mut rng, keys);
                let id = model.commit(parent, &changes);
                store.commit(parent, id, changes).unwrap();
            }
            // A checkout.
            60..=69 => {
                if let Some(c) = model.pending.iter().next().copied() {
                    store.checkout_current(c).unwrap();
                }
            }
            // A confirmation.
            70..=84 => {
                let pending: Vec<_> = model.pending.iter().copied().collect();
                if pending.is_empty() {
                    continue;
                }
                let pivot = pending[rng.gen_range(0..pending.len())];
                let root = model.pending_root_height();
                let height = rng.gen_range(root..=model.nodes[&pivot].height);
                done[0] += (height > root) as usize;
                if rng.gen_bool(0.5) {
                    confirm_in_parts(
                        &mut rng,
                        &mut store,
                        &mut model,
                        keys,
                        (height, pivot),
                        (&historical_db, &pending_db),
                    );
                    continue;
                }
                model.confirm(height, pivot);
                if rng.gen_bool(0.5) {
                    store.confirm(height, pivot).unwrap();
                } else if let Some(snapshot) =
                    store.confirm_deferring_snapshot(height, pivot).unwrap()
                {
                    if rng.gen_bool(0.8) {
                        snapshot.run().unwrap();
                    }
                }
                if rng.gen_bool(0.3) {
                    if let Some(cleanup) = store.pending_cleanup().unwrap() {
                        // In small batches, and stopped after some of them,
                        // leaving the rest to the next cleanup.
                        let cleanup = cleanup.with_limits(PendingCleanupLimits {
                            records: rng.gen_range(1..=20),
                        });
                        if rng.gen_bool(0.5) {
                            pending_cleanup_test_hooks::stop_after_batches(Some(
                                rng.gen_range(1..=3),
                            ));
                            let result = cleanup.run();
                            pending_cleanup_test_hooks::stop_after_batches(None);
                            match result {
                                Ok(()) => {}
                                Err(FlatError::Storage(StorageError::InvalidConfig(why)))
                                    if why == pending_cleanup_test_hooks::STOPPED => {}
                                Err(e) => panic!("{e:?}"),
                            }
                        } else {
                            cleanup.run().unwrap();
                        }
                    }
                }
            }
            // A collection.
            85..=91 => {
                if model.history.is_empty() {
                    continue;
                }
                let top = model.history.len() as u64 - 1;
                let floor = rng.gen_range(model.floor..=top);
                // At once, or the floor first and the reclamation run, run
                // in part, or dropped (its work left for the next one).
                let applied = match rng.gen_range(0..4) {
                    0 => store.gc_history(floor).unwrap(),
                    choice => {
                        let (applied, reclaim) = store.gc_history_deferring_reclaim(floor).unwrap();
                        let reclaim = reclaim.with_limits(ReclaimLimits {
                            log_rows: 3,
                            versions: 4,
                            commits: 2,
                        });
                        match choice {
                            1 => reclaim.run().unwrap(),
                            2 => {
                                for _ in 0..rng.gen_range(0..3) {
                                    reclaim.run_batch().unwrap();
                                }
                            }
                            _ => drop(reclaim),
                        }
                        applied
                    }
                };
                done[1] += (floor > model.floor) as usize;
                model.floor = model.floor.max(floor);
                assert_eq!(applied, model.floor);
            }
            // A truncation.
            92..=94 => {
                if model.history.is_empty() {
                    continue;
                }
                let top = model.history.len() as u64 - 1;
                let height = rng.gen_range(model.floor..=top);
                done[2] += (height < top || !model.pending.is_empty()) as usize;
                model.truncate(height);
                store.truncate_history(height).unwrap();
            }
            // Reopen.
            _ => {
                done[3] += 1;
                drop(store);
                store = FlatStorage::new(historical_db.clone(), pending_db.clone()).unwrap();
            }
        }
        if round % 25 == 0 {
            check(&store, &model, keys);
        }
    }
    check(&store, &model, keys);
    assert!(done.iter().all(|n| *n >= 3), "seed {seed}: {done:?}");
}

#[test]
fn test_flat_store_against_a_model_in_memory() {
    for seed in 0..16 {
        run(
            seed,
            600,
            Arc::new(WrappedInMemoryDb::empty()),
            Arc::new(WrappedInMemoryDb::empty()),
        );
    }
}

#[test]
fn test_flat_store_against_a_model_rocksdb() {
    let (h, p) = (
        "__test_flat_store_model_historical",
        "__test_flat_store_model_pending",
    );
    for seed in 0..3 {
        clear_dir_then_create(h);
        clear_dir_then_create(p);
        run(
            seed,
            400,
            Arc::new(WrappedRocksDb::open(h).unwrap()),
            Arc::new(WrappedRocksDb::open(p).unwrap()),
        );
    }
    clear_dir(h);
    clear_dir(p);
}

type MemStore =
    FlatStorage<WrappedInMemoryDb<FlatHistoricalTable>, WrappedInMemoryDb<FlatPendingTable>>;

fn key(k: u8) -> Box<[u8]> {
    Box::from(&[k][..])
}

fn value(v: u8) -> Option<Box<[u8]>> {
    Some(Box::from(&[v][..]))
}

/// A chain of `n` commits from the genesis, each writing key 0 and key `i`.
fn chain(store: &mut MemStore, n: u8) -> Vec<CommitID> {
    let mut parent = None;
    let mut ids = vec![];
    for i in 0..n {
        let id = CommitID::from_low_u64_be(i as u64 + 1);
        store
            .commit(parent, id, [(key(0), value(i)), (key(i), value(i))])
            .unwrap();
        ids.push(id);
        parent = Some(id);
    }
    ids
}

/// A stop in a confirmation after some of its history is written (one batch,
/// some, all, or all and the root changed in memory): when the store is
/// opened again, the confirmation is finished. A stop while it is finished
/// there is finished at the next opening.
#[test]
fn test_a_stop_in_a_confirmation_is_finished_when_opened() {
    use CrashPoint::*;
    for confirmations_before in 0..12 {
        for point in [
            ConfirmAfterBatch(1),
            ConfirmAfterBatch(3),
            ConfirmAfterBatch(5),
            ConfirmBeforePendingCommit,
        ] {
            for stop_again in [None, Some(ConfirmAfterBatch(1)), Some(ConfirmBeforePendingCommit)] {
                let (h, p) = (
                    Arc::new(WrappedInMemoryDb::empty()),
                    Arc::new(WrappedInMemoryDb::empty()),
                );
                let mut store = MemStore::new(h.clone(), p.clone()).unwrap();
                let ids = chain(&mut store, 40);
                for i in 0..confirmations_before {
                    store.confirm(i + 1, ids[39]).unwrap();
                }
                let root = confirmations_before as usize;
                store.checkout_current(ids[30]).unwrap();
                store.crash_at = Some(point);
                // One commit (two changes) a batch: five batches.
                let mut confirm = store
                    .prepare_confirm(root as u64 + 5, ids[39])
                    .unwrap()
                    .unwrap()
                    .with_limits(ConfirmLimits { changes: 1 });
                match confirm.run() {
                    Err(_) => {}
                    Ok(()) => assert!(store.finish_confirm(confirm).is_err()),
                }
                drop(store);

                // The batches left when the store is opened: written in one.
                let left = matches!(point, ConfirmAfterBatch(n) if n < 5);
                if let Some(again) = stop_again {
                    CRASH_ON_OPEN.set(Some(again));
                    let stops = again == ConfirmBeforePendingCommit || left;
                    assert_eq!(MemStore::new(h.clone(), p.clone()).is_err(), stops);
                    CRASH_ON_OPEN.set(None);
                }
                let mut store = MemStore::new(h.clone(), p.clone()).unwrap();
                assert_eq!(store.height_of_pending_root(), root as u64 + 5);
                assert_eq!(
                    store.historical_tip().unwrap(),
                    Some((ids[root + 4], root as u64 + 4))
                );
                for (i, id) in ids.iter().enumerate().skip(root) {
                    assert_eq!(store.get(id, &key(0)).unwrap(), value(i as u8));
                    assert_eq!(store.get(id, &key(i as u8)).unwrap(), value(i as u8));
                }
                store.confirm(root as u64 + 9, ids[39]).unwrap();
                drop(store);
                let store = MemStore::new(h, p).unwrap();
                assert_eq!(store.height_of_pending_root(), root as u64 + 9);
                for (i, id) in ids.iter().enumerate().skip(root) {
                    assert_eq!(store.get(id, &key(0)).unwrap(), value(i as u8));
                    assert_eq!(store.get(id, &key(i as u8)).unwrap(), value(i as u8));
                }
            }
        }
    }
}

/// While the history of a confirmation is written, ahead of the pending root:
/// the reads do not change, the historical tip is the parent of the pending
/// root, the floor does not rise above it, and an import is refused. A
/// confirmation dropped there is gone on with by the next one, which must
/// reach what was written.
#[test]
fn test_reads_and_writes_while_the_history_is_ahead() {
    let (h, p) = (
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    );
    let mut store = MemStore::new(h.clone(), p.clone()).unwrap();
    let ids = chain(&mut store, 30);
    store.confirm(5, ids[29]).unwrap();
    // A fork off the path, dropped by the confirmation.
    let fork = CommitID::repeat_byte(0xf0);
    store.commit(Some(ids[7]), fork, [(key(0), None)]).unwrap();
    store.checkout_current(ids[20]).unwrap();

    let mut confirm = store
        .prepare_confirm(15, ids[29])
        .unwrap()
        .unwrap()
        .with_limits(ConfirmLimits { changes: 1 });
    assert!(confirm.run_batch().unwrap());
    assert!(confirm.run_batch().unwrap());
    let check_reads = |store: &MemStore| {
        let floor = store.history_floor().unwrap() as usize;
        for (i, id) in ids.iter().enumerate().skip(floor) {
            assert_eq!(store.get(id, &key(0)).unwrap(), value(i as u8));
            assert_eq!(store.get(id, &key(i as u8)).unwrap(), value(i as u8));
        }
    };
    check_reads(&store);
    assert_eq!(store.get(&fork, &key(0)).unwrap(), None);
    assert_eq!(store.get(&fork, &key(6)).unwrap(), value(6));
    assert_eq!(store.historical_tip().unwrap(), Some((ids[4], 4)));
    assert!(matches!(
        store.prepare_confirm(20, ids[29]),
        Err(FlatError::ConfirmInProgress)
    ));
    assert!(matches!(
        store.begin_import(CommitID::repeat_byte(1), 100),
        Err(FlatError::ConfirmInProgress)
    ));
    assert_eq!(store.gc_history(100).unwrap(), 4);

    // Dropped: the reads do not change; an import is still refused.
    drop(confirm);
    check_reads(&store);
    assert!(matches!(
        store.begin_import(CommitID::repeat_byte(1), 100),
        Err(FlatError::ConfirmInProgress)
    ));
    // The next confirmation must reach what was written (heights 5 and 6).
    assert!(matches!(
        store.prepare_confirm(6, ids[29]),
        Err(FlatError::ConfirmBelowHistory {
            height: 6,
            written_to: 6
        })
    ));
    let commit = CommitID::repeat_byte(0xf1);
    store.commit(Some(ids[29]), commit, [(key(1), None)]).unwrap();
    let mut confirm = store.prepare_confirm(10, ids[29]).unwrap().unwrap();
    confirm.run().unwrap();
    store.finish_confirm(confirm).unwrap().run().unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((ids[9], 9)));
    assert!(store.get(&fork, &key(0)).is_err());
    check_reads(&store);
    assert_eq!(store.get(&commit, &key(1)).unwrap(), None);
    drop(store);
    let store = MemStore::new(h, p).unwrap();
    check_reads(&store);
    assert_eq!(store.get(&commit, &key(1)).unwrap(), None);
}

/// Confirmations on a thread of their own, the store behind a lock taken only
/// to prepare and to finish them, while another thread commits and reads.
#[test]
fn test_confirmations_alongside_commits() {
    use parking_lot::RwLock;
    let store = Arc::new(RwLock::new(
        MemStore::new(
            Arc::new(WrappedInMemoryDb::empty()),
            Arc::new(WrappedInMemoryDb::empty()),
        )
        .unwrap(),
    ));
    let n: u64 = 3000;
    let id = |i: u64| CommitID::from_low_u64_be(i + 1);
    let val = |i: u64| -> Option<Box<[u8]>> { Some(Box::from(&i.to_be_bytes()[..])) };
    let committed = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let confirmer = {
        let (store, committed) = (store.clone(), committed.clone());
        std::thread::spawn(move || {
            let mut confirmed = 0;
            while confirmed + 100 < n {
                let tip = committed.load(std::sync::atomic::Ordering::Acquire);
                if tip < confirmed + 100 {
                    std::thread::yield_now();
                    continue;
                }
                let height = tip - 50;
                let confirm = store.read().prepare_confirm(height, id(tip - 1)).unwrap();
                let Some(mut confirm) = confirm else { continue };
                confirm = confirm.with_limits(ConfirmLimits { changes: 50 });
                confirm.run().unwrap();
                let after = store.write().finish_confirm(confirm).unwrap();
                after.run().unwrap();
                confirmed = height;
            }
        })
    };
    for i in 0..n {
        let parent = i.checked_sub(1).map(id);
        let changes = [(key(0), val(i)), (Box::from(&i.to_be_bytes()[..]), val(i))];
        store.write().commit(parent, id(i), changes).unwrap();
        store.read().checkout_current(id(i)).unwrap();
        committed.store(i + 1, std::sync::atomic::Ordering::Release);
        let store = store.read();
        assert_eq!(store.get(&id(i), &key(0)).unwrap(), val(i));
        for j in [i / 2, i.saturating_sub(10), i] {
            assert_eq!(
                store.get(&id(i), &j.to_be_bytes()).unwrap(),
                val(j),
                "{i} {j}"
            );
        }
    }
    confirmer.join().unwrap();
    let store = store.read();
    assert!(store.height_of_pending_root() + 200 >= n);
    for i in store.height_of_pending_root().saturating_sub(100)..n {
        assert_eq!(store.get(&id(i), &key(0)).unwrap(), val(i));
        assert_eq!(store.get(&id(n - 1), &i.to_be_bytes()).unwrap(), val(i));
    }
}

/// A stop in a truncation after the historical db is written: when the store
/// is opened again, the pending part is cleared and starts on the new tip.
#[test]
fn test_a_stop_in_a_truncation_leaves_the_store_on_the_new_tip() {
    let (h, p) = (
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    );
    let mut store = MemStore::new(h.clone(), p.clone()).unwrap();
    let ids = chain(&mut store, 30);
    store.confirm(20, ids[29]).unwrap();
    store.crash_at = Some(CrashPoint::TruncateAfterHistoricalCommit);
    assert!(store.truncate_history(9).is_err());
    drop(store);

    let mut store = MemStore::new(h, p).unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((ids[9], 9)));
    assert_eq!(store.height_of_pending_root(), 10);
    assert!(store.get(&ids[10], &key(0)).is_err());
    assert_eq!(store.get(&ids[9], &key(0)).unwrap(), value(9));
    let id = CommitID::repeat_byte(0xee);
    store.commit(Some(ids[9]), id, [(key(0), None)]).unwrap();
    assert_eq!(store.get(&id, &key(0)).unwrap(), None);
    assert_eq!(store.get(&id, &key(9)).unwrap(), value(9));
}

/// Below the floor, the state is not readable; at the floor and above, a
/// deleted key reads as deleted after the collection reclaimed its tombstone.
#[test]
fn test_gc_reads_and_errors() {
    let mut store = MemStore::new(
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    )
    .unwrap();
    let ids = chain(&mut store, 20);
    let id = CommitID::repeat_byte(0xee);
    store.commit(Some(ids[19]), id, [(key(3), None)]).unwrap();
    store.confirm(20, id).unwrap();
    assert_eq!(store.gc_history(100).unwrap(), 19);
    assert_eq!(store.gc_history(5).unwrap(), 19);
    assert!(matches!(
        store.get(&ids[18], &key(0)),
        Err(FlatError::Storage(StorageError::CommitIDNotFound))
    ));
    assert_eq!(store.get(&ids[19], &key(0)).unwrap(), value(19));
    assert_eq!(store.get(&ids[19], &key(3)).unwrap(), value(3));
    assert_eq!(store.get(&id, &key(3)).unwrap(), None);
    assert!(store.truncate_history(18).is_err());
}
