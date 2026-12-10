//! Garbage-collecting the history of a schema with tombstones
//! ([`super::gc_history_below`]): the state read at the floor and above is
//! unchanged, and a key whose last version below the floor is a tombstone
//! leaves no row behind.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use nonempty::NonEmpty;
use rand_chacha::{
    rand_core::{RngCore, SeedableRng},
    ChaChaRng,
};

use super::{
    confirm_ids_to_history, confirm_maps_to_history, gc_history_below,
    table_schema::VersionedKeyValueSchema, HistoryChangeTable, HistoryIndexKey,
    HistoryIndicesTable, VersionedStoreReader,
};
use crate::{
    backends::{DatabaseTrait, TableRead, WrappedInMemoryDb},
    middlewares::{
        test_tables::{TestHistoricalTable, TestPendingTable},
        CommitID, KeyValueStoreBulks,
    },
};

/// Values are `u64`s; `TOMBSTONE` is the tombstone.
#[derive(Clone, Copy, Debug)]
struct Schema;

const TOMBSTONE: u64 = u64::MAX;

impl VersionedKeyValueSchema for Schema {
    crate::middlewares::test_tables::test_schema_tables!();
    type Key = u64;
    type Value = u64;

    const HAS_TOMBSTONES: bool = true;

    fn is_tombstone(value: &u64) -> bool {
        *value == TOMBSTONE
    }
}

type Db = WrappedInMemoryDb<TestHistoricalTable>;
type Reader<'a> = VersionedStoreReader<'a, 'a, Schema, WrappedInMemoryDb<TestPendingTable>>;

const KEYS: u64 = 40;

fn commit_id(height: u64) -> CommitID {
    CommitID::from_low_u64_be(height + 1)
}

/// The changes of `height`: a few keys, some deleted. Key `k` is mostly
/// written every `period(k)` heights, so that its index chain gets vectors,
/// bitmaps and several records; and some keys at random.
fn changes(rng: &mut ChaChaRng, height: u64) -> HashMap<u64, u64> {
    let mut out = HashMap::new();
    for k in 0..KEYS {
        let period = [1, 2, 3, 5, 9, 17, 40, 130][(k % 8) as usize];
        let random = rng.next_u64() % 23 == 0;
        if (height + k) % period == 0 || random {
            let value = if rng.next_u64() % 4 == 0 {
                TOMBSTONE
            } else {
                height * 1000 + k
            };
            out.insert(k, value);
        }
    }
    out
}

fn write(db: &Arc<Db>, height: u64, changes: &HashMap<u64, u64>) {
    let ws = Db::write_schema();
    confirm_ids_to_history::<_, Db>(db.clone(), height, &NonEmpty::new(commit_id(height)), &ws)
        .unwrap();
    confirm_maps_to_history::<Db, Schema>(
        db.clone(),
        height,
        NonEmpty::new(changes.iter().map(|(k, v)| (*k, Some(*v))).collect()),
        &ws,
    )
    .unwrap();
    db.commit(ws).unwrap();
}

fn gc(db: &Arc<Db>, first: u64, floor: u64) {
    let ws = Db::write_schema();
    gc_history_below::<Db, Schema>(db.clone(), first, floor, 0, |_| true, &ws).unwrap();
    db.commit(ws).unwrap();
}

/// The versions of `key` in the index chain, and in the change table.
fn versions(db: &Arc<Db>, key: u64) -> (Vec<u64>, Vec<u64>) {
    let index = db.view::<HistoryIndicesTable<Schema>>().unwrap();
    let mut in_index = vec![];
    for item in index.iter(&HistoryIndexKey(key, 0)).unwrap() {
        let (index_key, record) = item.unwrap();
        let HistoryIndexKey(record_key, end) = index_key.as_ref();
        if *record_key != key {
            break;
        }
        in_index.extend(record.collect_versions_le(*end, *end).unwrap());
    }
    in_index.sort();
    in_index.dedup();
    let changes = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<Schema>>().unwrap());
    let mut in_changes: Vec<u64> = changes
        .keys_from_commit(0, 0)
        .unwrap()
        .into_iter()
        .filter(|(_, k)| *k == key)
        .map(|(version, _)| version)
        .collect();
    in_changes.sort();
    (in_index, in_changes)
}

/// Writes a history of `top` heights, collecting it now and then; after each
/// collection, reads every key at every height from the floor up and checks
/// it against the state written, tombstones read as no value.
fn run(seed: u64, top: u64) {
    let mut rng = ChaChaRng::seed_from_u64(seed);
    let db = Arc::new(Db::empty());
    // The state at each height, without tombstones.
    let mut states: Vec<BTreeMap<u64, u64>> = vec![];
    // The changes at each height, tombstones included.
    let mut written: Vec<HashMap<u64, u64>> = vec![];
    // The versions of each key the history keeps.
    let mut kept: BTreeMap<u64, BTreeSet<u64>> = (0..KEYS).map(|k| (k, BTreeSet::new())).collect();
    let mut floor = 0;
    for height in 0..top {
        let changes = changes(&mut rng, height);
        write(&db, height, &changes);
        for k in changes.keys() {
            kept.get_mut(k).unwrap().insert(height);
        }
        let mut state = states.last().cloned().unwrap_or_default();
        for (k, v) in &changes {
            if Schema::is_tombstone(v) {
                state.remove(k);
            } else {
                state.insert(*k, *v);
            }
        }
        states.push(state);
        written.push(changes);

        if rng.next_u64() % 10 != 0 {
            continue;
        }
        // Up to the tip, sometimes exactly at it.
        let new_floor = floor + 1 + rng.next_u64() % (height + 1 - floor);
        gc(&db, floor, new_floor);
        // A key changed in `[floor, new_floor)` keeps its last version at or
        // below `new_floor` and those above; not that last version if it is
        // a tombstone below `new_floor`. The other keys keep all.
        for (k, versions) in kept.iter_mut() {
            if versions.range(floor..new_floor).next().is_none() {
                continue;
            }
            let last = *versions.range(..=new_floor).next_back().unwrap();
            let tombstone = Schema::is_tombstone(&written[last as usize][k]);
            let keep_from = if last < new_floor && tombstone {
                new_floor
            } else {
                last
            };
            versions.retain(|v| *v >= keep_from);
        }
        floor = new_floor;

        let reader =
            Reader::without_pending_part(db.clone(), Some((commit_id(height), height))).unwrap();
        for h in floor..=height {
            for k in 0..KEYS {
                let read = reader
                    .get_versioned_key(&commit_id(h), &k)
                    .unwrap()
                    .filter(|v| !Schema::is_tombstone(v));
                assert_eq!(
                    read,
                    states[h as usize].get(&k).copied(),
                    "seed {seed}, floor {floor}, height {h}, key {k}"
                );
            }
        }

        for k in 0..KEYS {
            let (in_index, in_changes) = versions(&db, k);
            let expected: Vec<u64> = kept[&k].iter().copied().collect();
            assert_eq!(
                in_index, expected,
                "seed {seed}, floor {floor}, key {k}: index"
            );
            assert_eq!(
                in_changes, expected,
                "seed {seed}, floor {floor}, key {k}: changes"
            );
        }
    }
}

#[test]
fn test_gc_reclaims_tombstones_and_keeps_the_state() {
    for seed in 0..12 {
        run(seed, 400);
    }
}

/// A key deleted, collected away, and written again: its index chain starts
/// over.
#[test]
fn test_gc_then_write_a_reclaimed_key_again() {
    let db = Arc::new(Db::empty());
    let one = |k: u64, v: u64| HashMap::from([(k, v)]);
    write(&db, 0, &one(7, 1));
    write(&db, 1, &one(7, 2));
    write(&db, 2, &one(7, TOMBSTONE));
    write(&db, 3, &one(8, 3));
    gc(&db, 0, 3);
    assert_eq!(versions(&db, 7), (vec![], vec![]));
    write(&db, 4, &one(7, 4));
    write(&db, 5, &one(7, 5));
    assert_eq!(versions(&db, 7), (vec![4, 5], vec![4, 5]));
    let reader = Reader::without_pending_part(db.clone(), Some((commit_id(5), 5))).unwrap();
    assert_eq!(reader.get_versioned_key(&commit_id(3), &7).unwrap(), None);
    assert_eq!(
        reader.get_versioned_key(&commit_id(4), &7).unwrap(),
        Some(4)
    );
    assert_eq!(
        reader.get_versioned_key(&commit_id(5), &7).unwrap(),
        Some(5)
    );
}

/// A tombstone at the floor itself stays; the next collection above it
/// reclaims it.
#[test]
fn test_gc_keeps_a_tombstone_at_the_floor_until_the_next_collection() {
    let db = Arc::new(Db::empty());
    let one = |k: u64, v: u64| HashMap::from([(k, v)]);
    write(&db, 0, &one(7, 1));
    write(&db, 1, &one(7, TOMBSTONE));
    write(&db, 2, &one(8, 2));
    gc(&db, 0, 1);
    assert_eq!(versions(&db, 7), (vec![1], vec![1]));
    gc(&db, 1, 2);
    assert_eq!(versions(&db, 7), (vec![], vec![]));
}
