//! Collections of the history: the overwrite log, reclamations in batches,
//! stopped and resumed, and reads while a reclamation runs.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    thread,
};

use parking_lot::RwLock;
use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{
    gc::ReclaimLimits,
    tables::{FlatKeyValues, OverwriteLogTable},
    CommitID, FlatHistoricalTable, FlatPendingTable, FlatStorage,
};
use crate::{
    backends::{
        impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, TableRead, WrappedInMemoryDb,
        WriteSchemaTrait,
    },
    middlewares::{
        clear_dir, clear_dir_then_create, gc_key_below,
        table_schema::{HistoryChangeTable, HistoryIndicesTable},
        ChangeKey, KeyValueStoreBulks,
    },
};

const SMALL: ReclaimLimits = ReclaimLimits {
    log_rows: 7,
    versions: 5,
    commits: 3,
};

type MemStore =
    FlatStorage<WrappedInMemoryDb<FlatHistoricalTable>, WrappedInMemoryDb<FlatPendingTable>>;
type DiskStore = FlatStorage<WrappedRocksDb<FlatHistoricalTable>, WrappedRocksDb<FlatPendingTable>>;

fn mem_store() -> MemStore {
    FlatStorage::new(
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    )
    .unwrap()
}

fn id(height: u64) -> CommitID {
    CommitID::from_low_u64_be(height + 1)
}

fn key(k: u64) -> Box<[u8]> {
    Box::from(&k.to_be_bytes()[..])
}

fn value(v: u64) -> Box<[u8]> {
    Box::from(&v.to_be_bytes()[..])
}

type Changes = Vec<(Box<[u8]>, Option<Box<[u8]>>)>;
type State = BTreeMap<Box<[u8]>, Box<[u8]>>;

/// Commits `changes` at the heights from `first`, each on the one before (the
/// first on the commit at `first - 1`), and confirms them but the last one,
/// which becomes the pending root; returns the state at each height.
fn commit_all<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &mut FlatStorage<D, P>,
    first: u64,
    mut state: State,
    changes: Vec<Changes>,
) -> Vec<State> {
    let mut states = vec![];
    let mut parent = first.checked_sub(1).map(id);
    for (i, changes) in changes.into_iter().enumerate() {
        let height = first + i as u64;
        for (k, v) in &changes {
            match v {
                Some(v) => state.insert(k.clone(), v.clone()),
                None => state.remove(k),
            };
        }
        store.commit(parent, id(height), changes).unwrap();
        states.push(state.clone());
        parent = Some(id(height));
    }
    let last = first + states.len() as u64 - 1;
    store.confirm(last, id(last)).unwrap();
    states
}

/// The rows of the overwrite log.
fn log_rows<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
) -> Vec<(u64, Box<[u8]>)> {
    let log = store.historical_db.view::<OverwriteLogTable>().unwrap();
    log.iter_from_start()
        .unwrap()
        .map(|item| {
            let (row, _) = item.unwrap();
            (row.commit(), row.key().clone())
        })
        .collect()
}

/// The versions of each key in the index, and the change rows of each key.
#[allow(clippy::type_complexity)]
fn versions_and_rows<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
) -> (
    BTreeMap<Box<[u8]>, BTreeSet<u64>>,
    BTreeMap<Box<[u8]>, BTreeSet<u64>>,
) {
    let db = &store.historical_db;
    let mut versions: BTreeMap<Box<[u8]>, BTreeSet<u64>> = BTreeMap::new();
    let index = db.view::<HistoryIndicesTable<FlatKeyValues>>().unwrap();
    for item in index.iter_from_start().unwrap() {
        let (k, record) = item.unwrap();
        let end = k.end();
        versions
            .entry(k.key().clone())
            .or_default()
            .extend(record.collect_versions_le(end, end).unwrap());
    }
    let mut rows: BTreeMap<Box<[u8]>, BTreeSet<u64>> = BTreeMap::new();
    let changes = db.view::<HistoryChangeTable<FlatKeyValues>>().unwrap();
    for item in changes.iter_from_start().unwrap() {
        let (k, _) = item.unwrap();
        rows.entry(k.key().clone()).or_default().insert(k.commit());
    }
    (versions, rows)
}

/// Checks that nothing is left to reclaim below the floor: no key has
/// garbage below it, every change row is a version in the index and the
/// other way round, the overwrite log has no row below it, and no commit is
/// below it.
pub(super) fn assert_fully_reclaimed<
    D: DatabaseTrait<FlatHistoricalTable>,
    P: DatabaseTrait<FlatPendingTable>,
>(
    store: &FlatStorage<D, P>,
) {
    let floor = store.history_floor().unwrap();
    let db = &store.historical_db;
    let (versions, rows) = versions_and_rows(store);
    assert_eq!(versions, rows, "the index and the change rows differ");
    let index = db.view::<HistoryIndicesTable<FlatKeyValues>>().unwrap();
    let changes = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<FlatKeyValues>>().unwrap());
    for key in versions.keys() {
        // Not committed: a dry run.
        let collected = gc_key_below::<D, FlatKeyValues>(
            &index,
            &changes,
            key,
            floor,
            usize::MAX,
            &D::write_schema(),
        )
        .unwrap();
        assert_eq!(
            collected.removed, 0,
            "key {key:?} has garbage below {floor}"
        );
    }
    let below: Vec<_> = log_rows(store)
        .into_iter()
        .filter(|(n, _)| *n < floor)
        .collect();
    assert!(
        below.is_empty(),
        "rows of the overwrite log below {floor}: {below:?}, cursor {:?}",
        store.history.writes.lock()
    );
    let numbers = db
        .view::<super::tables::HistoryNumberTable>()
        .unwrap()
        .iter_from_start()
        .unwrap()
        .map(|item| *item.unwrap().0)
        .collect::<Vec<_>>();
    assert!(numbers.iter().all(|n| *n >= floor), "commits below {floor}");
}

/// Reads every key of `states` (the state at each height from `first`) at
/// every readable height, and checks that the others are refused.
fn assert_reads<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
    first: u64,
    states: &[State],
    keys: &[Box<[u8]>],
) {
    let floor = store.history_floor().unwrap();
    for (i, state) in states.iter().enumerate() {
        let height = first + i as u64;
        if height < floor {
            assert!(store.get(&id(height), &keys[0]).is_err());
            continue;
        }
        for k in keys {
            assert_eq!(
                store.get(&id(height), k).unwrap(),
                state.get(k).cloned(),
                "height {height}, key {k:?}"
            );
        }
    }
}

/// Changes of `n` heights: each writes or deletes a few of `keys` keys.
fn random_changes(rng: &mut StdRng, n: usize, keys: u64) -> Vec<Changes> {
    (0..n)
        .map(|_| {
            (0..rng.gen_range(1..6))
                .map(|_| {
                    let k = key(rng.gen_range(0..keys));
                    let v = rng.gen_bool(0.75).then(|| value(rng.gen()));
                    (k, v)
                })
                .collect()
        })
        .collect()
}

/// Keys written once, with a value, make no row of the overwrite log, from a
/// confirmation or an import; an overwrite, a deletion and a deletion of a key
/// without a value make one each.
#[test]
fn test_keys_written_once_make_no_work() {
    let mut store = mem_store();
    let import = store.begin_import(id(10), 10).unwrap();
    store
        .import_chunk(&import, (0..100).map(|k| (key(k), value(k))))
        .unwrap();
    store
        .import_chunk(&import, (100..200).map(|k| (key(k), value(k))))
        .unwrap();
    store.finish_import(import).unwrap();
    assert!(log_rows(&store).is_empty());

    let mut state: State = (0..200).map(|k| (key(k), value(k))).collect();
    let fresh: Vec<Changes> = (0..5)
        .map(|h| {
            (0..10)
                .map(|k| (key(1000 + h * 10 + k), Some(value(h))))
                .collect()
        })
        .collect();
    let states = commit_all(&mut store, 11, state.clone(), fresh);
    assert!(log_rows(&store).is_empty());

    state = states.last().unwrap().clone();
    commit_all(
        &mut store,
        16,
        state,
        vec![
            vec![(key(3), Some(value(0)))],
            vec![(key(4), None)],
            vec![(key(5000), None)],
            vec![],
        ],
    );
    assert_eq!(
        log_rows(&store),
        vec![(16, key(3)), (17, key(4)), (18, key(5000))]
    );
}

/// An import above a history: the keys its chunks write with a value at the
/// base, and the keys it deletes (their values and its tombstones), are
/// garbage once the floor is above it, and go.
#[test]
fn test_an_import_above_a_history_is_reclaimed() {
    let mut store = mem_store();
    let changes: Vec<Changes> = (0..6)
        .map(|h| (0..4).map(|k| (key(k), Some(value(h)))).collect())
        .collect();
    commit_all(&mut store, 0, State::new(), changes);
    // Keys 0 and 1 written again, 2 and 3 deleted by the import.
    let import = store.begin_import(id(20), 20).unwrap();
    store
        .import_chunk(
            &import,
            [(key(0), value(99)), (key(1), value(99)), (key(9), value(9))],
        )
        .unwrap();
    store.finish_import(import).unwrap();
    let rows: BTreeSet<_> = log_rows(&store).into_iter().collect();
    let expected: BTreeSet<_> = [0, 1, 2, 3].into_iter().map(|k| (20, key(k))).collect();
    // The import's rows; those of the history below it (each key overwritten
    // at heights 1 to 5) too.
    assert!(expected.is_subset(&rows));

    let imported: State = [(key(0), value(99)), (key(1), value(99)), (key(9), value(9))]
        .into_iter()
        .collect();
    let states = commit_all(&mut store, 21, imported, vec![vec![]; 5]);
    let (floor, reclaim) = store.gc_history_deferring_reclaim(23).unwrap();
    assert_eq!(floor, 23);
    reclaim.with_limits(SMALL).run().unwrap();
    assert_fully_reclaimed(&store);
    let (versions, _) = versions_and_rows(&store);
    let expected: BTreeMap<_, _> = [
        (key(0), [20].into()),
        (key(1), [20].into()),
        (key(9), [20].into()),
    ]
    .into_iter()
    .collect();
    assert_eq!(versions, expected);
    assert_reads(&store, 21, &states, &(0..10).map(key).collect::<Vec<_>>());
}

/// More keys overwritten at the floor than a batch does: the reclamation does
/// them all, over several batches, keeping their rows; once the floor is
/// above them, the next one removes the rows.
#[test]
fn test_more_overwrites_at_the_floor_than_a_batch() {
    let mut store = mem_store();
    let all: Vec<_> = (0..20).map(key).collect();
    let changes: Vec<Changes> = (0..4)
        .map(|h| all.iter().map(|k| (k.clone(), Some(value(h)))).collect())
        .collect();
    let states = commit_all(&mut store, 0, State::new(), changes);
    let (floor, reclaim) = store.gc_history_deferring_reclaim(1).unwrap();
    assert_eq!(floor, 1);
    reclaim.with_limits(SMALL).run().unwrap();
    assert_fully_reclaimed(&store);
    let at_floor = log_rows(&store).iter().filter(|(n, _)| *n == 1).count();
    assert_eq!(at_floor, all.len());
    assert_reads(&store, 0, &states, &all);

    let (_, reclaim) = store.gc_history_deferring_reclaim(2).unwrap();
    reclaim.with_limits(SMALL).run().unwrap();
    assert_fully_reclaimed(&store);
    assert!(log_rows(&store).iter().all(|(n, _)| *n >= 2));
    assert_reads(&store, 0, &states, &all);
}

/// Collections in small batches give the same history as one done at once,
/// and leave nothing to reclaim below the floor; the reads at the readable
/// heights do not change, whether the reclamation is run, run in part, or
/// dropped (its work is left for the next one).
#[test]
fn test_reclamations_in_batches() {
    for seed in 0..8 {
        let mut rng = StdRng::seed_from_u64(seed);
        let keys = 12;
        let all: Vec<_> = (0..keys).map(key).collect();
        let mut store = mem_store();
        let mut states = vec![];
        let mut state = State::new();
        let mut floor = 0;
        for _ in 0..30 {
            let first = states.len() as u64;
            let more = commit_all(
                &mut store,
                first,
                state.clone(),
                random_changes(&mut rng, 8, keys),
            );
            state = more.last().unwrap().clone();
            states.extend(more);
            // The historical tip: the last commit is pending.
            let tip = states.len() as u64 - 2;
            let raised = rng.gen_range(floor..=tip);
            let (applied, reclaim) = store.gc_history_deferring_reclaim(raised).unwrap();
            floor = floor.max(raised);
            assert_eq!(applied, floor);
            let reclaim = reclaim.with_limits(SMALL);
            match rng.gen_range(0..3) {
                0 => reclaim.run().unwrap(),
                1 => {
                    for _ in 0..rng.gen_range(0..4) {
                        reclaim.run_batch().unwrap();
                    }
                }
                _ => drop(reclaim),
            }
            assert_reads(&store, 0, &states, &all);
        }
        // What is left, at once.
        store.gc_history(floor).unwrap();
        assert_fully_reclaimed(&store);
        assert_reads(&store, 0, &states, &all);
    }
}

/// A reclamation stopped by the process stopping goes on when the store is
/// opened again; the reads are the same as without the stop.
#[test]
fn test_a_reclamation_stopped_goes_on() {
    let (h, p) = (
        "__test_flat_reclaim_stop_historical",
        "__test_flat_reclaim_stop_pending",
    );
    clear_dir_then_create(h);
    clear_dir_then_create(p);
    let mut rng = StdRng::seed_from_u64(3);
    let keys = 20;
    let all: Vec<_> = (0..keys).map(key).collect();
    let open = || -> DiskStore {
        FlatStorage::new(
            Arc::new(WrappedRocksDb::open(h).unwrap()),
            Arc::new(WrappedRocksDb::open(p).unwrap()),
        )
        .unwrap()
    };
    let mut store = open();
    let states = commit_all(
        &mut store,
        0,
        State::new(),
        random_changes(&mut rng, 120, keys),
    );
    let (floor, reclaim) = store.gc_history_deferring_reclaim(90).unwrap();
    assert_eq!(floor, 90);
    let reclaim = reclaim.with_limits(SMALL);
    for _ in 0..5 {
        assert!(reclaim.run_batch().unwrap().more);
    }
    drop(reclaim);
    drop(store);

    let mut store = open();
    assert_eq!(store.history_floor().unwrap(), 90);
    assert_reads(&store, 0, &states, &all);
    let (floor, reclaim) = store.gc_history_deferring_reclaim(90).unwrap();
    assert_eq!(floor, 90);
    reclaim.with_limits(SMALL).run().unwrap();
    assert_fully_reclaimed(&store);
    assert_reads(&store, 0, &states, &all);
    drop(store);
    clear_dir(h);
    clear_dir(p);
}

/// Each batch keeps within the limits set; limits of 0 are taken as 1, and
/// the reclamation still goes to the end; the default limits are those of a
/// reclamation not given any.
#[test]
fn test_reclamations_keep_within_their_limits() {
    for (limits, applied) in [
        (SMALL, SMALL),
        (
            ReclaimLimits {
                log_rows: 0,
                versions: 0,
                commits: 0,
            },
            ReclaimLimits {
                log_rows: 1,
                versions: 1,
                commits: 1,
            },
        ),
    ] {
        let mut rng = StdRng::seed_from_u64(5);
        let keys = 20;
        let all: Vec<_> = (0..keys).map(key).collect();
        let mut store = mem_store();
        let states = commit_all(
            &mut store,
            0,
            State::new(),
            random_changes(&mut rng, 60, keys),
        );
        let (floor, reclaim) = store.gc_history_deferring_reclaim(40).unwrap();
        assert_eq!(floor, 40);
        assert_eq!(reclaim.limits(), ReclaimLimits::default());
        let reclaim = reclaim.with_limits(limits);
        assert_eq!(reclaim.limits(), applied);
        let mut batches = 0;
        loop {
            let batch = reclaim.run_batch().unwrap();
            assert!(batch.log_rows <= applied.log_rows);
            assert!(batch.versions <= applied.versions);
            assert!(batch.commits <= applied.commits);
            batches += 1;
            if !batch.more {
                break;
            }
        }
        assert!(batches > 1);
        assert_fully_reclaimed(&store);
        assert_reads(&store, 0, &states, &all);
    }
}

/// A truncation removes the rows of the overwrite log it removes the changes
/// of; a reclamation after it is as if they were never written.
#[test]
fn test_a_truncation_removes_its_rows_of_the_log() {
    let mut rng = StdRng::seed_from_u64(5);
    let keys = 10;
    let all: Vec<_> = (0..keys).map(key).collect();
    let mut store = mem_store();
    let mut states = commit_all(
        &mut store,
        0,
        State::new(),
        random_changes(&mut rng, 40, keys),
    );
    store.truncate_history(25).unwrap();
    states.truncate(26);
    assert!(log_rows(&store).iter().all(|(n, _)| *n <= 25));
    let more = commit_all(
        &mut store,
        26,
        states.last().unwrap().clone(),
        random_changes(&mut rng, 20, keys),
    );
    states.extend(more);
    store.gc_history(40).unwrap();
    assert_fully_reclaimed(&store);
    assert_reads(&store, 0, &states, &all);
}

/// A read that finds a version whose change row is gone (a tombstone a
/// reclamation removed after the read found the index record) reads no
/// value, and does not fail.
#[test]
fn test_a_missing_change_row_reads_as_no_value() {
    let mut store = mem_store();
    commit_all(
        &mut store,
        0,
        State::new(),
        vec![
            vec![(key(1), Some(value(1)))],
            vec![(key(1), None)],
            vec![(key(2), Some(value(2)))],
            vec![(key(1), Some(value(3)))],
            vec![],
        ],
    );
    // As a reclamation removes the tombstone at height 1.
    let db = store.historical_db.clone();
    let write_schema = <WrappedInMemoryDb<FlatHistoricalTable> as DatabaseTrait<_>>::write_schema();
    write_schema
        .write::<HistoryChangeTable<FlatKeyValues>>((Cow::Owned(ChangeKey::new(1, key(1))), None));
    db.commit(write_schema).unwrap();

    for height in [1, 2] {
        assert_eq!(store.get(&id(height), &key(1)).unwrap(), None);
        let mut iter = store.iter_prefix(&id(height), &[]).unwrap();
        let mut got = vec![];
        while let Some(batch) = iter.next_batch(1).unwrap() {
            got.extend(batch);
        }
        assert!(got.iter().all(|(k, _)| *k != key(1)), "height {height}");
        let batch = store.history().export(&id(height), &[], None, 10).unwrap();
        assert!(batch.items.iter().all(|(k, _)| *k != key(1)));
    }
    assert_eq!(store.get(&id(3), &key(1)).unwrap(), Some(value(3)));
}

/// An export not pinned: a batch after the floor rose above its height fails,
/// it does not read the history the reclamation changed.
#[test]
fn test_an_unpinned_export_fails_once_below_the_floor() {
    let mut rng = StdRng::seed_from_u64(9);
    let mut store = mem_store();
    commit_all(&mut store, 0, State::new(), random_changes(&mut rng, 30, 8));
    let history = store.history();
    let first = history.export(&id(10), &[], None, 1).unwrap();
    store.gc_history(20).unwrap();
    let next = first.next.unwrap();
    assert!(history.export(&id(10), &next, None, 1).is_err());
}

/// Commits, confirmations and collections in one thread, the reclamations in
/// another, and reads of the history in others: through the store (behind a
/// lock), and detached (exports not pinned, iterations). A read gives the
/// value of the model, or fails, and fails only if its height is below the
/// floor.
#[test]
fn test_reads_during_reclamations_are_right_or_fail() {
    let (h, p) = (
        "__test_flat_reclaim_reads_historical",
        "__test_flat_reclaim_reads_pending",
    );
    clear_dir_then_create(h);
    clear_dir_then_create(p);
    const KEYS: u64 = 16;
    const HEIGHTS: usize = 5000;
    const LAG: u64 = 3;
    const KEEP: u64 = 12;

    // The changes and the state at each height.
    let mut rng = StdRng::seed_from_u64(11);
    let changes = random_changes(&mut rng, HEIGHTS, KEYS);
    let mut states = vec![];
    let mut state = State::new();
    for c in &changes {
        for (k, v) in c {
            match v {
                Some(v) => state.insert(k.clone(), v.clone()),
                None => state.remove(k),
            };
        }
        states.push(state.clone());
    }
    let states = Arc::new(states);

    let store: DiskStore = FlatStorage::new(
        Arc::new(WrappedRocksDb::open(h).unwrap()),
        Arc::new(WrappedRocksDb::open(p).unwrap()),
    )
    .unwrap();
    let history = store.history();
    let store = Arc::new(RwLock::new(store));
    // The historical tip, plus one (0: none).
    let tip = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));

    let (send, receive) =
        mpsc::channel::<super::HistoryReclaim<WrappedRocksDb<FlatHistoricalTable>>>();
    let reclaimer = thread::spawn(move || {
        let mut batches = 0;
        for reclaim in receive {
            let reclaim = reclaim.with_limits(SMALL);
            while reclaim.run_batch().unwrap().more {
                batches += 1;
            }
        }
        batches
    });

    let writer = {
        let (store, tip) = (store.clone(), tip.clone());
        thread::spawn(move || {
            for (height, c) in changes.into_iter().enumerate() {
                let height = height as u64;
                let mut store = store.write();
                store
                    .commit(height.checked_sub(1).map(id), id(height), c)
                    .unwrap();
                if height > LAG {
                    store.confirm(height - LAG, id(height)).unwrap();
                    tip.store(height - LAG, Ordering::Release);
                }
                if height % 10 == 0 && height > LAG + KEEP {
                    let (_, reclaim) = store
                        .gc_history_deferring_reclaim(height - LAG - KEEP)
                        .unwrap();
                    drop(store);
                    send.send(reclaim).unwrap();
                }
            }
        })
    };

    let readers: Vec<_> = (0..3)
        .map(|r| {
            let (store, tip, stop, states, history) = (
                store.clone(),
                tip.clone(),
                stop.clone(),
                states.clone(),
                history.clone(),
            );
            thread::spawn(move || {
                let mut rng = StdRng::seed_from_u64(100 + r);
                let (mut right, mut failed) = (0usize, 0usize);
                while !stop.load(Ordering::Acquire) {
                    let top = tip.load(Ordering::Acquire);
                    if top == 0 {
                        continue;
                    }
                    // Near the floor: heights it is about to pass.
                    let height = rng.gen_range(top.saturating_sub(LAG + KEEP + 10)..top);
                    let state = &states[height as usize];
                    match r {
                        // Through the store.
                        0 => {
                            let store = store.read();
                            let reader = store.as_reader().unwrap();
                            for k in 0..KEYS {
                                match reader.get(&id(height), &key(k)) {
                                    Ok(v) => {
                                        assert_eq!(
                                            v,
                                            state.get(&key(k)).cloned(),
                                            "height {height}"
                                        );
                                        right += 1;
                                    }
                                    Err(_) => {
                                        assert!(height < store.history_floor().unwrap());
                                        failed += 1;
                                        break;
                                    }
                                }
                            }
                        }
                        // Exports not pinned, a key a batch.
                        1 => {
                            let mut got = vec![];
                            let mut from = Some(Box::<[u8]>::default());
                            let mut ok = true;
                            while let Some(f) = from.take() {
                                match history.export(&id(height), &f, None, 1) {
                                    Ok(batch) => {
                                        got.extend(batch.items);
                                        from = batch.next;
                                        thread::yield_now();
                                    }
                                    Err(_) => {
                                        assert!(height < store.read().history_floor().unwrap());
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                            if ok {
                                let expected: Vec<_> =
                                    state.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                                assert_eq!(got, expected, "height {height}");
                                right += 1;
                            } else {
                                failed += 1;
                            }
                        }
                        // Iterations: pinned, they do not fail.
                        _ => {
                            let iter = store.read().iter_prefix(&id(height), &[]);
                            let Ok(mut iter) = iter else {
                                assert!(height < store.read().history_floor().unwrap());
                                failed += 1;
                                continue;
                            };
                            let mut got = vec![];
                            while let Some(batch) = iter.next_batch(2).unwrap() {
                                got.extend(batch);
                                thread::yield_now();
                            }
                            let expected: Vec<_> =
                                state.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                            assert_eq!(got, expected, "height {height}");
                            right += 1;
                        }
                    }
                }
                (right, failed)
            })
        })
        .collect();

    writer.join().unwrap();
    stop.store(true, Ordering::Release);
    let counts: Vec<_> = readers.into_iter().map(|r| r.join().unwrap()).collect();
    let batches = reclaimer.join().unwrap();
    // Each kind of read both read right and failed some times; the
    // reclamations ran in many batches.
    for (r, (right, failed)) in counts.iter().enumerate() {
        assert!(*right > 0, "reader {r}: {counts:?}");
        if r < 2 {
            assert!(*failed > 0, "reader {r}: {counts:?}");
        }
    }
    assert!(batches > 100, "{batches} batches");
    assert!(store.read().history_floor().unwrap() > 0);
    clear_dir(h);
    clear_dir(p);
}
