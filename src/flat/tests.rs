//! The flat store against a model: a map of the state of every commit.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{
    gc::ReclaimLimits, storage::CrashPoint, CommitID, FlatError, FlatHistoricalTable,
    FlatPendingTable, FlatStorage,
};
use crate::{
    backends::{impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, WrappedInMemoryDb},
    errors::StorageError,
    middlewares::{clear_dir, clear_dir_then_create},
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
    pending: HashSet<CommitID>,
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
        let kept: HashSet<_> = self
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
                        cleanup.run().unwrap();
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

/// A stop between the two commits of a confirmation: when the store is opened
/// again, the confirmation is undone, every pending commit is there, and it
/// can be confirmed again.
#[test]
fn test_a_stop_in_a_confirmation_is_undone() {
    for confirmations_before in 0..12 {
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
        store.crash_at = Some(CrashPoint::ConfirmAfterPendingCommit);
        assert!(store.confirm(root as u64 + 5, ids[39]).is_err());
        drop(store);

        let mut store = MemStore::new(h.clone(), p.clone()).unwrap();
        assert_eq!(store.height_of_pending_root(), root as u64);
        for (i, id) in ids.iter().enumerate().skip(root) {
            assert_eq!(store.get(id, &key(0)).unwrap(), value(i as u8));
        }
        store.confirm(root as u64 + 5, ids[39]).unwrap();
        drop(store);
        let store = MemStore::new(h, p).unwrap();
        assert_eq!(store.height_of_pending_root(), root as u64 + 5);
        assert_eq!(
            store.historical_tip().unwrap(),
            Some((ids[root + 4], root as u64 + 4))
        );
        for (i, id) in ids.iter().enumerate().skip(root) {
            assert_eq!(store.get(id, &key(0)).unwrap(), value(i as u8));
            assert_eq!(store.get(id, &key(i as u8)).unwrap(), value(i as u8));
        }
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
