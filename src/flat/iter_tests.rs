//! Iterations across the batches: what goes on in the store between them.

use std::{collections::BTreeMap, sync::Arc, thread};

use parking_lot::RwLock;

use super::{CommitID, FlatError, FlatHistoricalTable, FlatPendingTable, FlatStorage};
use crate::backends::{DatabaseTrait, WrappedInMemoryDb};

type MemStore =
    FlatStorage<WrappedInMemoryDb<FlatHistoricalTable>, WrappedInMemoryDb<FlatPendingTable>>;
type State = BTreeMap<Box<[u8]>, Box<[u8]>>;

fn new_store() -> MemStore {
    MemStore::new(
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    )
    .unwrap()
}

fn id(n: u64) -> CommitID {
    CommitID::from_low_u64_be(n + 1)
}

fn key(k: u64) -> Box<[u8]> {
    Box::from(&k.to_be_bytes()[..])
}

/// A chain of `n` commits from the genesis; commit `i` writes keys `i..i+20`
/// (value `i`) and deletes key `i / 2`. Returns the state of each.
fn chain(store: &mut MemStore, n: u64) -> Vec<State> {
    let mut states = vec![];
    let mut state = State::new();
    for i in 0..n {
        let mut changes: Vec<(Box<[u8]>, Option<Box<[u8]>>)> =
            (i..i + 20).map(|k| (key(k), Some(key(i)))).collect();
        changes.push((key(i / 2), None));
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
    states
}

fn drain<D: DatabaseTrait<FlatHistoricalTable>>(
    iter: &mut super::PrefixIter<D>,
    limit: usize,
) -> Vec<(Box<[u8]>, Box<[u8]>)> {
    let mut items = vec![];
    while let Some(batch) = iter.next_batch(limit).unwrap() {
        items.extend(batch);
    }
    items
}

fn all(state: &State) -> Vec<(Box<[u8]>, Box<[u8]>)> {
    state.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// Commits, confirmations (one moving the commit iterated to history) and a
/// collection between the batches: the iteration reads the state it began on.
#[test]
fn test_an_iteration_reads_its_state_while_the_store_goes_on() {
    let mut store = new_store();
    let states = chain(&mut store, 30);
    store.confirm(10, id(29)).unwrap();

    let mut iter = store.iter_prefix(&id(20), &[]).unwrap();
    let mut items = iter.next_batch(7).unwrap().unwrap();
    for i in 30..40 {
        store
            .commit(
                Some(id(i - 1)),
                id(i),
                [(key(1), None), (key(i), Some(key(i)))],
            )
            .unwrap();
    }
    store.confirm(25, id(39)).unwrap();
    // The iteration reads the history at height 9, pinned.
    assert_eq!(store.gc_history(22).unwrap(), 9);
    items.extend(drain(&mut iter, 7));
    assert_eq!(items, all(&states[20]));
    drop(iter);
    assert_eq!(store.gc_history(22).unwrap(), 22);
}

/// A truncation between two batches fails the next one; nothing is mixed.
#[test]
fn test_a_truncation_between_batches_fails_the_iteration() {
    let mut store = new_store();
    let states = chain(&mut store, 30);
    store.confirm(20, id(29)).unwrap();
    let mut iter = store.iter_prefix(&id(15), &[]).unwrap();
    let first = iter.next_batch(5).unwrap().unwrap();
    assert_eq!(first, all(&states[15])[..5].to_vec());
    store.truncate_history(17).unwrap();
    assert!(matches!(
        iter.next_batch(5),
        Err(FlatError::HistoryRewritten)
    ));
    assert!(matches!(
        iter.next_batch(5),
        Err(FlatError::HistoryRewritten)
    ));
    // A new iteration reads the store as it is now.
    let mut iter = store.iter_prefix(&id(15), &[]).unwrap();
    assert_eq!(drain(&mut iter, 5), all(&states[15]));
}

/// The pin of an iteration on a historical commit keeps the floor below it
/// until the iteration is dropped.
#[test]
fn test_an_iteration_pins_its_history() {
    let mut store = new_store();
    let states = chain(&mut store, 30);
    store.confirm(25, id(29)).unwrap();
    let mut iter = store.iter_prefix(&id(12), &key(13)[..7]).unwrap();
    assert_eq!(store.gc_history(20).unwrap(), 12);
    let expected: Vec<_> = all(&states[12])
        .into_iter()
        .filter(|(k, _)| k.starts_with(&key(13)[..7]))
        .collect();
    assert_eq!(drain(&mut iter, 3), expected);
    assert_eq!(store.gc_history(20).unwrap(), 12);
    drop(iter);
    assert_eq!(store.gc_history(20).unwrap(), 20);
    assert!(store.iter_prefix(&id(12), &[]).is_err());
}

/// An iteration on a pending commit other than the one checked out does not
/// change the checkout; reads at the checkout in another thread meanwhile see
/// their state, and the iterations theirs.
#[test]
fn test_iterating_off_the_checkout_in_parallel_with_reads_at_it() {
    let mut store = new_store();
    let states = chain(&mut store, 40);
    store.confirm(5, id(39)).unwrap();
    // A fork at height 30.
    let mut fork_state = states[29].clone();
    fork_state.insert(key(1000), key(1000));
    fork_state.remove(&key(25));
    store
        .commit(
            Some(id(29)),
            CommitID::repeat_byte(0xf0),
            [(key(1000), Some(key(1000))), (key(25), None)],
        )
        .unwrap();
    store.checkout_current(id(35)).unwrap();
    let store = Arc::new(RwLock::new(store));

    let reader = {
        let store = store.clone();
        let expected = states[35].clone();
        thread::spawn(move || {
            for round in 0..300u64 {
                let store = store.read();
                for k in (round % 7..80).step_by(7) {
                    assert_eq!(
                        store.get(&id(35), &key(k)).unwrap(),
                        expected.get(&key(k)).cloned()
                    );
                }
            }
        })
    };
    let iterator = {
        let store = store.clone();
        let (states, fork_state) = (states.clone(), fork_state.clone());
        thread::spawn(move || {
            for round in 0..60u64 {
                let (commit, state) = match round % 3 {
                    0 => (CommitID::repeat_byte(0xf0), &fork_state),
                    1 => (id(20 + round % 10), &states[(20 + round % 10) as usize]),
                    _ => (id(2), &states[2]),
                };
                let mut iter = store.read().iter_prefix(&commit, &[]).unwrap();
                assert_eq!(drain(&mut iter, 1 + round as usize % 13), all(state));
            }
        })
    };
    reader.join().unwrap();
    iterator.join().unwrap();
    assert_eq!(store.read().checked_out(), Some(id(35)));
}
