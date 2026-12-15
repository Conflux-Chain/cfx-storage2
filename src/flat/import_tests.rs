//! Imports: into an empty store, above a history, stopped and removed.

use std::{collections::BTreeMap, sync::Arc};

use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};

use super::{
    gc_tests::assert_fully_reclaimed, tables::FlatKeyValues, CommitID, FlatError,
    FlatHistoricalTable, FlatImport, FlatPendingTable, FlatStorage,
};
use crate::{
    backends::{impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, WrappedInMemoryDb},
    errors::StorageError,
    middlewares::{
        clear_dir, clear_dir_then_create, table_schema::HistoryChangeTable, KeyValueStoreBulks,
    },
};

type State = BTreeMap<Box<[u8]>, Box<[u8]>>;
type MemDbs = (
    Arc<WrappedInMemoryDb<FlatHistoricalTable>>,
    Arc<WrappedInMemoryDb<FlatPendingTable>>,
);

fn dbs() -> MemDbs {
    (
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    )
}

fn open<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    (h, p): &(Arc<D>, Arc<P>),
) -> FlatStorage<D, P> {
    FlatStorage::new(h.clone(), p.clone()).unwrap()
}

fn id(n: u64) -> CommitID {
    CommitID::from_low_u64_be(n + 1)
}

fn key(k: u64) -> Box<[u8]> {
    Box::from(&k.to_be_bytes()[..])
}

/// The pending commit above the history of [`history`].
const ABOVE: CommitID = CommitID::repeat_byte(0xcc);

/// A history of `n` heights: commit `i` writes keys `i..i+30` and deletes key
/// `i / 3`; all confirmed, the pending root ([`ABOVE`]) changes nothing.
/// Returns the state of each.
fn history<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &mut FlatStorage<D, P>,
    n: u64,
) -> Vec<State> {
    let mut states = vec![];
    let mut state = State::new();
    for i in 0..n {
        let mut changes: Vec<(Box<[u8]>, Option<Box<[u8]>>)> =
            (i..i + 30).map(|k| (key(k), Some(key(i)))).collect();
        changes.push((key(i / 3), None));
        for (k, v) in &changes {
            match v {
                Some(v) => state.insert(k.clone(), v.clone()),
                None => state.remove(k),
            };
        }
        store
            .commit(i.checked_sub(1).map(id), id(i), changes)
            .unwrap();
        states.push(state.clone());
    }
    store.commit(Some(id(n - 1)), ABOVE, []).unwrap();
    store.confirm(n, ABOVE).unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((id(n - 1), n - 1)));
    states
}

/// A state to import: some keys of `base` kept, some changed, some gone, some
/// new; values of every length, the empty one included.
fn new_state(rng: &mut StdRng, base: &State) -> State {
    let mut state = State::new();
    for (k, v) in base {
        match rng.gen_range(0..4) {
            0 => {}
            1 => {
                state.insert(k.clone(), Box::from(&[][..]));
            }
            2 => {
                state.insert(k.clone(), v.clone());
            }
            _ => {
                state.insert(k.clone(), Box::from(&rng.gen::<[u8; 5]>()[..]));
            }
        }
    }
    for _ in 0..40 {
        state.insert(
            key(rng.gen_range(1000..2000)),
            Box::from(&rng.gen::<[u8; 3]>()[..]),
        );
    }
    state
}

/// Imports `state` as `commit` at `height`, in chunks of random sizes, in a
/// random order of the chunks.
fn import<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    rng: &mut StdRng,
    store: &mut FlatStorage<D, P>,
    commit: CommitID,
    height: u64,
    state: &State,
) {
    let import = import_chunks(rng, store, commit, height, state);
    store.finish_import(import).unwrap();
}

/// [`import`] but for finishing.
fn import_chunks<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    rng: &mut StdRng,
    store: &mut FlatStorage<D, P>,
    commit: CommitID,
    height: u64,
    state: &State,
) -> FlatImport {
    let import = store.begin_import(commit, height).unwrap();
    let items: Vec<_> = state.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let mut chunks: Vec<Vec<_>> = items
        .chunks(rng.gen_range(1..20))
        .map(|chunk| chunk.to_vec())
        .collect();
    chunks.shuffle(rng);
    for chunk in chunks {
        store.import_chunk(&import, chunk).unwrap();
    }
    import
}

fn read_all<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
    commit: &CommitID,
) -> State {
    let mut iter = store.iter_prefix(commit, &[]).unwrap();
    let mut state = State::new();
    while let Some(batch) = iter.next_batch(7).unwrap() {
        state.extend(batch);
    }
    state
}

fn check_state<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
    commit: &CommitID,
    state: &State,
    keys: impl IntoIterator<Item = Box<[u8]>>,
) {
    assert_eq!(&read_all(store, commit), state);
    for k in keys {
        assert_eq!(store.get(commit, &k).unwrap(), state.get(&k).cloned());
    }
}

fn export_all<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    store: &FlatStorage<D, P>,
    commit: &CommitID,
) -> State {
    let history = store.history();
    let _pin = history.pin(commit).unwrap();
    let mut state = State::new();
    let mut next = Some(Box::<[u8]>::from(&[][..]));
    while let Some(from) = next {
        let batch = history.export(commit, &from, None, 11).unwrap();
        state.extend(batch.items);
        next = batch.next;
    }
    state
}

fn all_keys() -> impl Iterator<Item = Box<[u8]>> {
    (0..2000).map(key)
}

#[test]
fn test_import_into_an_empty_store() {
    let mut rng = StdRng::seed_from_u64(1);
    let dbs = dbs();
    let mut store = open(&dbs);
    let state = new_state(&mut rng, &State::new());
    let n = CommitID::repeat_byte(0xaa);
    import(&mut rng, &mut store, n, 100, &state);
    assert_eq!(store.historical_tip().unwrap(), Some((n, 100)));
    assert_eq!(store.height_of_pending_root(), 101);
    check_state(&store, &n, &state, all_keys());
    assert_eq!(export_all(&store, &n), state);

    // It goes on from the import.
    store.commit(Some(n), id(101), [(key(1500), None)]).unwrap();
    store.confirm(102, id(101)).unwrap_err();
    let mut next = state.clone();
    next.remove(&key(1500));
    check_state(&store, &id(101), &next, all_keys());
    store.commit(Some(id(101)), id(102), []).unwrap();
    store.confirm(102, id(102)).unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((id(101), 101)));
    drop(store);
    let store = open(&dbs);
    check_state(&store, &id(101), &next, all_keys());
    check_state(&store, &n, &state, all_keys());
}

/// An import above a history: the keys of the base the import does not have
/// are deleted at it; the base and below stay readable, the heights in between
/// are not; then a collection at the import removes the base and the
/// deletions.
#[test]
fn test_import_above_a_history() {
    for seed in 0..6 {
        let mut rng = StdRng::seed_from_u64(seed);
        let dbs = dbs();
        let mut store = open(&dbs);
        let states = history(&mut store, 40);
        let base = &states[39];
        if seed % 2 == 1 {
            store.gc_history(10).unwrap();
        }
        // Pending commits on the base are dropped by the import.
        store.commit(Some(ABOVE), id(41), [(key(5), None)]).unwrap();

        let state = new_state(&mut rng, base);
        let n = CommitID::repeat_byte(0xaa);
        import(&mut rng, &mut store, n, 90, &state);
        assert_eq!(store.historical_tip().unwrap(), Some((n, 90)));
        assert!(store.get(&id(41), &key(5)).is_err());
        assert!(store.get(&ABOVE, &key(5)).is_err());
        check_state(&store, &n, &state, all_keys());
        assert_eq!(export_all(&store, &n), state);
        for h in [store.history_floor().unwrap(), 25, 39] {
            check_state(&store, &id(h), &states[h as usize], (0..80).map(key));
        }
        assert_eq!(
            store.history_floor().unwrap(),
            if seed % 2 == 1 { 10 } else { 0 }
        );
        // Nothing to truncate to between the base and the import.
        assert!(store.truncate_history(60).is_err());

        drop(store);
        let mut store = open(&dbs);
        check_state(&store, &n, &state, all_keys());
        check_state(&store, &id(39), base, (0..80).map(key));

        assert_eq!(store.gc_history(90).unwrap(), 90);
        check_state(&store, &n, &state, all_keys());
        assert!(store.get(&id(39), &key(50)).is_err());
    }
}

/// An import above a history of another chain (its base is not an ancestor
/// of it), finished raising the floor to it: from that batch on, nothing
/// below it is readable or can be truncated to, also after a stop before the
/// reclamation; the reclamation then removes the other chain.
#[test]
fn test_import_raising_floor_above_another_chain() {
    for seed in 0..6 {
        let mut rng = StdRng::seed_from_u64(seed);
        let dbs = dbs();
        let mut store = open(&dbs);
        let states = history(&mut store, 40);
        if seed % 2 == 1 {
            store.gc_history(10).unwrap();
        }
        store.commit(Some(ABOVE), id(41), [(key(5), None)]).unwrap();

        // Nothing to do with the base's state.
        let state = new_state(&mut rng, &states[0]);
        let n = CommitID::repeat_byte(0xaa);
        let import = import_chunks(&mut rng, &mut store, n, 90, &state);
        let (floor, reclaim) = store.finish_import_raising_floor(import).unwrap();
        assert_eq!(floor, 90);
        let check = |store: &FlatStorage<_, _>| {
            assert_eq!(store.historical_tip().unwrap(), Some((n, 90)));
            assert_eq!(store.history_floor().unwrap(), 90);
            check_state(store, &n, &state, all_keys());
            for h in [0, 10, 30, 39] {
                assert!(store.get(&id(h), &key(50)).is_err());
            }
            assert!(store.get(&id(41), &key(5)).is_err());
        };
        check(&store);
        for h in [10, 30, 39, 60] {
            assert!(store.truncate_history(h).is_err());
        }

        if seed % 3 == 0 {
            // A stop before the reclamation.
            drop(reclaim);
            drop(store);
            store = open(&dbs);
            check(&store);
            let (floor, reclaim) = store.gc_history_deferring_reclaim(90).unwrap();
            assert_eq!(floor, 90);
            reclaim.run().unwrap();
        } else {
            reclaim.run().unwrap();
        }
        check(&store);
        assert_fully_reclaimed(&store);

        // It goes on from the import.
        store.commit(Some(n), id(91), [(key(1500), None)]).unwrap();
        store.commit(Some(id(91)), id(92), []).unwrap();
        store.confirm(92, id(92)).unwrap();
        let mut next = state.clone();
        next.remove(&key(1500));
        drop(store);
        let store = open(&dbs);
        assert_eq!(store.historical_tip().unwrap(), Some((id(91), 91)));
        check_state(&store, &id(91), &next, all_keys());
        check_state(&store, &n, &state, all_keys());
        assert!(store.get(&id(39), &key(50)).is_err());
    }
}

/// Raising the floor at an import stops at a pin, as a collection does; a
/// collection at the import once the pin is gone removes the rest.
#[test]
fn test_import_raising_floor_stops_at_a_pin() {
    let mut rng = StdRng::seed_from_u64(9);
    let dbs = dbs();
    let mut store = open(&dbs);
    let states = history(&mut store, 40);
    let history = store.history();
    let pin = history.pin(&id(30)).unwrap();
    let state = new_state(&mut rng, &states[0]);
    let n = CommitID::repeat_byte(0xaa);
    let import = import_chunks(&mut rng, &mut store, n, 90, &state);
    let (floor, reclaim) = store.finish_import_raising_floor(import).unwrap();
    assert_eq!(floor, 30);
    reclaim.run().unwrap();
    assert_eq!(store.history_floor().unwrap(), 30);
    check_state(&store, &n, &state, all_keys());
    check_state(&store, &id(30), &states[30], (0..80).map(key));
    check_state(&store, &id(39), &states[39], (0..80).map(key));
    assert!(store.get(&id(29), &key(50)).is_err());
    assert_fully_reclaimed(&store);

    drop(pin);
    drop(history);
    assert_eq!(store.gc_history(90).unwrap(), 90);
    check_state(&store, &n, &state, all_keys());
    assert!(store.get(&id(30), &key(50)).is_err());
    assert_fully_reclaimed(&store);
}

/// Into an empty store, raising the floor changes nothing but the floor.
#[test]
fn test_import_raising_floor_into_an_empty_store() {
    let mut rng = StdRng::seed_from_u64(2);
    let dbs = dbs();
    let mut store = open(&dbs);
    let state = new_state(&mut rng, &State::new());
    let n = CommitID::repeat_byte(0xaa);
    let import = import_chunks(&mut rng, &mut store, n, 100, &state);
    let (floor, reclaim) = store.finish_import_raising_floor(import).unwrap();
    assert_eq!(floor, 100);
    reclaim.run().unwrap();
    assert_eq!(store.history_floor().unwrap(), 100);
    check_state(&store, &n, &state, all_keys());
    assert_eq!(export_all(&store, &n), state);
    assert_fully_reclaimed(&store);
}

/// An import stopped before it is finished: opening the store removes it, and
/// the store is back on its base; a new import then goes through.
#[test]
fn test_an_import_not_finished_is_removed_when_the_store_opens() {
    let mut rng = StdRng::seed_from_u64(7);
    let (h, p) = (
        "__test_flat_import_stopped_historical",
        "__test_flat_import_stopped_pending",
    );
    clear_dir_then_create(h);
    clear_dir_then_create(p);
    let dbs = (
        Arc::new(WrappedRocksDb::open(h).unwrap()),
        Arc::new(WrappedRocksDb::open(p).unwrap()),
    );
    let mut store = open(&dbs);
    let states = history(&mut store, 30);
    let base = &states[29];
    let state = new_state(&mut rng, base);
    let n = CommitID::repeat_byte(0xaa);
    let import = store.begin_import(n, 60).unwrap();
    let items: Vec<_> = state.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    store.import_chunk(&import, items[..20].to_vec()).unwrap();
    // Refused while the import is written.
    assert_eq!(
        store.gc_history(5).unwrap_err(),
        FlatError::ImportInProgress
    );
    assert_eq!(
        store.confirm(30, id(29)).unwrap_err(),
        FlatError::ImportInProgress
    );
    // The base reads as before meanwhile.
    check_state(&store, &id(29), base, (0..80).map(key));
    drop(store);
    drop(dbs);

    let dbs = (
        Arc::new(WrappedRocksDb::open(h).unwrap()),
        Arc::new(WrappedRocksDb::open(p).unwrap()),
    );
    let mut store = open(&dbs);
    // Nothing of the import is left.
    assert_eq!(store.import_marker().unwrap(), None);
    let changes =
        KeyValueStoreBulks::new(dbs.0.view::<HistoryChangeTable<FlatKeyValues>>().unwrap());
    assert!(changes
        .keys_from_commit(30, Box::from(&[][..]))
        .unwrap()
        .is_empty());
    assert_eq!(store.historical_tip().unwrap(), Some((id(29), 29)));
    assert!(matches!(
        store.get(&n, &key(1)),
        Err(FlatError::Storage(StorageError::CommitIDNotFound))
    ));
    check_state(&store, &id(29), base, (0..80).map(key));
    store.import_chunk(&import, []).unwrap_err();
    import_again(&mut rng, &mut store, n, &state);
    drop(store);
    drop(dbs);
    clear_dir(h);
    clear_dir(p);
}

fn import_again<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>>(
    rng: &mut StdRng,
    store: &mut FlatStorage<D, P>,
    n: CommitID,
    state: &State,
) {
    import(rng, store, n, 60, state);
    check_state(store, &n, state, all_keys());
}

/// Aborting, beginning another import, and the checks on the session.
#[test]
fn test_import_sessions() {
    let mut rng = StdRng::seed_from_u64(9);
    let dbs = dbs();
    let mut store = open(&dbs);
    let states = history(&mut store, 20);
    let n = CommitID::repeat_byte(0xaa);
    assert_eq!(
        store.begin_import(n, 19).unwrap_err(),
        FlatError::ImportNotAboveTip {
            height: 19,
            tip: Some((id(19), 19))
        }
    );
    let first = store.begin_import(n, 30).unwrap();
    store.import_chunk(&first, [(key(1), key(1))]).unwrap();
    // A key in two chunks.
    assert!(store.import_chunk(&first, [(key(1), key(2))]).is_err());
    assert!(store.abort_import().unwrap());
    assert!(!store.abort_import().unwrap());
    assert_eq!(
        store.import_chunk(&first, [(key(2), key(2))]).unwrap_err(),
        FlatError::ImportNotInProgress
    );
    let second = store.begin_import(n, 30).unwrap();
    let third = store.begin_import(n, 31).unwrap();
    assert_eq!(
        store.finish_import(second).unwrap_err(),
        FlatError::ImportNotInProgress
    );
    // A truncation removes the import too.
    store.import_chunk(&third, [(key(3), key(3))]).unwrap();
    store.truncate_history(15).unwrap();
    assert_eq!(
        store.finish_import(third).unwrap_err(),
        FlatError::ImportNotInProgress
    );
    check_state(&store, &id(15), &states[15], (0..60).map(key));
    let state = new_state(&mut rng, &states[15]);
    import(&mut rng, &mut store, n, 40, &state);
    check_state(&store, &n, &state, all_keys());
}

/// An import step between two batches of an iteration fails the next one.
#[test]
fn test_an_import_between_batches_fails_the_iteration() {
    let dbs = dbs();
    let mut store = open(&dbs);
    let states = history(&mut store, 20);
    let mut iter = store.iter_prefix(&id(19), &[]).unwrap();
    let first = iter.next_batch(5).unwrap().unwrap();
    assert_eq!(first.len(), 5);
    let import = store.begin_import(CommitID::repeat_byte(0xaa), 30).unwrap();
    assert_eq!(iter.next_batch(5).unwrap_err(), FlatError::HistoryRewritten);
    store.abort_import().unwrap();
    drop(import);
    let mut iter = store.iter_prefix(&id(19), &[]).unwrap();
    let mut items = State::new();
    while let Some(batch) = iter.next_batch(5).unwrap() {
        items.extend(batch);
    }
    assert_eq!(items, states[19]);
}
