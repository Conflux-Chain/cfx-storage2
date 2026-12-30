//! Removals of the top of the history (aborted imports, truncations, the end of
//! an import), stopped at each of their steps.

use std::{collections::BTreeMap, path::Path, sync::Arc, time::Instant};

use super::{
    confirm::ConfirmInProgressTable,
    import::ImportInProgressTable,
    removal::{reset_marker, test_hooks, RemovalLimits},
    tables::{
        CommitIdTable, FlatKeyValues, HistoryNumberTable, OverwriteLogTable, ReadableRangeTable,
    },
    CommitID, FlatError, FlatHistoricalTable, FlatMemory, FlatPendingTable, FlatStorage,
    RocksDbMemory, CHANGE_ROOTS_PER_SNAPSHOT,
};
use crate::{
    backends::{
        impls::kvdb_rocksdb::WrappedRocksDb, DatabaseTrait, TableSchema, WrappedInMemoryDb,
    },
    middlewares::{
        clear_dir, pending_cleanup_test_hooks,
        table_schema::{HistoryChangeTable, HistoryIndicesTable},
    },
};

type HistoricalDb = WrappedInMemoryDb<FlatHistoricalTable>;
type PendingDb = WrappedInMemoryDb<FlatPendingTable>;
type Store = FlatStorage<HistoricalDb, PendingDb>;
type Dbs = (Arc<HistoricalDb>, Arc<PendingDb>);
type State = BTreeMap<Box<[u8]>, Box<[u8]>>;

const SMALL: RemovalLimits = RemovalLimits {
    rows: 25,
    bytes: 300,
    pending_records: 20,
};

fn dbs() -> Dbs {
    test_hooks::LIMITS.set(Some(SMALL));
    (
        Arc::new(HistoricalDb::empty()),
        Arc::new(PendingDb::empty()),
    )
}

fn open(dbs: &Dbs) -> Result<Store, FlatError> {
    Store::new(dbs.0.clone(), dbs.1.clone())
}

fn id(n: u64) -> CommitID {
    CommitID::from_low_u64_be(n + 1)
}

const IMPORT: CommitID = CommitID::repeat_byte(0xaa);

fn key(k: u64) -> Box<[u8]> {
    Box::from(&k.to_be_bytes()[..])
}

const KEYS: u64 = 120;

/// Commits `heights` in a chain on `parent`, each changing a few keys and
/// deleting one; adds the state of each to `states`.
fn commits(
    store: &mut Store,
    mut parent: Option<CommitID>,
    heights: std::ops::Range<u64>,
    states: &mut BTreeMap<u64, State>,
) {
    for i in heights {
        let mut state = match i.checked_sub(1) {
            Some(before) => states[&before].clone(),
            None => State::new(),
        };
        let mut changes = vec![(key(i * 7 % 40), None)];
        changes.extend((i..i + 8).map(|k| (key(k * 5 % 40), Some(key(i)))));
        changes.push((key(0), Some(key(i))));
        for (k, v) in &changes {
            match v {
                Some(v) => state.insert(k.clone(), v.clone()),
                None => state.remove(k),
            };
        }
        store.commit(parent, id(i), changes).unwrap();
        states.insert(i, state);
        parent = Some(id(i));
    }
}

/// A store with a history up to height 29 (its floor at `floor`) and pending
/// commits up to height 39; and the state at each height.
fn store_with_history(dbs: &Dbs, floor: u64) -> (Store, BTreeMap<u64, State>) {
    let mut store = open(dbs).unwrap();
    let mut states = BTreeMap::new();
    commits(&mut store, None, 0..40, &mut states);
    store.confirm(30, id(39)).unwrap();
    store.gc_history(floor).unwrap();
    states.retain(|height, _| *height >= floor);
    (store, states)
}

/// Begins an import at height 60 and writes its chunks: 100 keys, some of them
/// with versions in the history.
fn import_chunks(store: &mut Store) -> (super::FlatImport, State) {
    let import = store.begin_import(IMPORT, 60).unwrap();
    let state: State = (20..KEYS).map(|k| (key(k), key(k + 1000))).collect();
    let items: Vec<_> = state.clone().into_iter().collect();
    for chunk in items.chunks(13) {
        store.import_chunk(&import, chunk.to_vec()).unwrap();
    }
    (import, state)
}

fn assert_state(store: &Store, commit: &CommitID, state: &State) {
    for k in (0..KEYS).map(key) {
        assert_eq!(store.get(commit, &k).unwrap(), state.get(&k).cloned());
    }
    let mut iter = store.iter_prefix(commit, &[]).unwrap();
    let mut read = State::new();
    while let Some(batch) = iter.next_batch(9).unwrap() {
        read.extend(batch);
    }
    assert_eq!(&read, state);
}

fn rows<T: TableSchema>(db: &Arc<impl DatabaseTrait<T::TableName>>) -> Vec<(Vec<u8>, Vec<u8>)>
where
    T::Key: crate::backends::serde::Encode,
{
    use crate::backends::serde::Encode;
    let view = db.view::<T>().unwrap();
    let rows = view
        .iter_from_start()
        .unwrap()
        .map(|item| {
            let (k, v) = item.unwrap();
            (k.encode().into_owned(), v.encode().into_owned())
        })
        .collect();
    rows
}

/// Every row of the historical db.
fn history_rows(dbs: &Dbs) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    let db = &dbs.0;
    assert_eq!(reset_marker(db).unwrap(), None);
    vec![
        rows::<CommitIdTable>(db),
        rows::<HistoryNumberTable>(db),
        rows::<HistoryChangeTable<FlatKeyValues>>(db),
        rows::<HistoryIndicesTable<FlatKeyValues>>(db),
        rows::<ReadableRangeTable>(db),
        rows::<ImportInProgressTable>(db),
        rows::<OverwriteLogTable>(db),
        rows::<ConfirmInProgressTable>(db),
    ]
}

/// The store goes on: more commits, a confirmation, a collection.
fn assert_goes_on(store: &mut Store, tip: u64, states: &mut BTreeMap<u64, State>) {
    commits(store, Some(id(tip)), tip + 1..tip + 12, states);
    store.confirm(tip + 8, id(tip + 11)).unwrap();
    store.gc_history(tip + 4).unwrap();
    super::gc_tests::assert_fully_reclaimed(store);
    for height in tip + 4..tip + 12 {
        assert_state(store, &id(height), &states[&height]);
    }
}

/// An aborted import, stopped at each of its steps, then ended by opening the
/// store (which stops once more) or by aborting again: every row of the
/// historical db is as before the import began, and the pending commits are
/// there.
#[test]
fn test_an_aborted_import_leaves_the_store_as_before() {
    for floor in [0, 12] {
        for reopened in [true, false] {
            let mut stops = 0;
            for stop in 1.. {
                let dbs = dbs();
                let (mut store, mut states) = store_with_history(&dbs, floor);
                let before = history_rows(&dbs);
                let _import = import_chunks(&mut store);
                test_hooks::STOP_AT_STEP.set(Some(stop));
                let stopped = store.abort_import().is_err();
                test_hooks::STOP_AT_STEP.set(None);
                if stopped {
                    stops += 1;
                    // The marker is there; nothing goes to the history.
                    assert!(store.import_marker().unwrap().is_some());
                    assert_eq!(
                        store.confirm(32, id(39)).unwrap_err(),
                        FlatError::ImportInProgress
                    );
                    if reopened {
                        drop(store);
                        test_hooks::STOP_AT_STEP.set(Some(1));
                        assert!(open(&dbs).is_err());
                        test_hooks::STOP_AT_STEP.set(None);
                        store = open(&dbs).unwrap();
                    } else {
                        assert!(store.abort_import().unwrap());
                    }
                }
                assert!(!store.abort_import().unwrap());
                assert_eq!(history_rows(&dbs), before);
                assert_eq!(store.historical_tip().unwrap(), Some((id(29), 29)));
                for (height, state) in &states {
                    assert_state(&store, &id(*height), state);
                }
                assert_goes_on(&mut store, 39, &mut states);
                if !stopped {
                    break;
                }
            }
            assert!(stops >= 4, "{stops}");
        }
    }
}

/// The same into an empty store.
#[test]
fn test_an_aborted_import_leaves_an_empty_store_empty() {
    for stop in 1.. {
        let dbs = dbs();
        let mut store = open(&dbs).unwrap();
        let before = history_rows(&dbs);
        let _import = import_chunks(&mut store);
        test_hooks::STOP_AT_STEP.set(Some(stop));
        let stopped = store.abort_import().is_err();
        test_hooks::STOP_AT_STEP.set(None);
        drop(store);
        let mut store = open(&dbs).unwrap();
        assert_eq!(history_rows(&dbs), before);
        assert_eq!(store.historical_tip().unwrap(), None);
        let (import, state) = import_chunks(&mut store);
        store.finish_import(import).unwrap();
        assert_state(&store, &IMPORT, &state);
        if !stopped {
            assert!(stop > 4);
            break;
        }
    }
}

/// Runs `act`, which resets a store of [`store_with_history`], once to the end,
/// then stopped at each of its steps, and between the batches clearing the
/// pending db: until the store is opened again it refuses everything; opened
/// (also after a second stop), it is as if never stopped.
fn check_stopped_resets(
    act: impl Fn(&mut Store) -> Result<(), FlatError>,
    check: impl Fn(&mut Store, BTreeMap<u64, State>),
) {
    let expected = {
        let dbs = dbs();
        let (mut store, states) = store_with_history(&dbs, 12);
        act(&mut store).unwrap();
        let expected = history_rows(&dbs);
        check(&mut store, states);
        expected
    };
    for in_pending_clear in [false, true] {
        let set_stop = |n| {
            if in_pending_clear {
                pending_cleanup_test_hooks::stop_after_batches(n)
            } else {
                test_hooks::STOP_AT_STEP.set(n)
            }
        };
        for stop in 1.. {
            let dbs = dbs();
            let (mut store, states) = store_with_history(&dbs, 12);
            let detached = store.history();
            set_stop(Some(stop));
            let result = act(&mut store);
            set_stop(None);
            if result.is_ok() {
                assert!(stop > 4, "{stop}");
                break;
            }
            let refused = FlatError::ResetNotFinished;
            assert_eq!(store.get(&id(12), &key(0)).unwrap_err(), refused);
            assert_eq!(store.commit(None, id(99), []).unwrap_err(), refused);
            assert_eq!(store.confirm(32, id(39)).unwrap_err(), refused);
            assert_eq!(store.gc_history(20).unwrap_err(), refused);
            assert_eq!(store.begin_import(id(99), 99).unwrap_err(), refused);
            assert_eq!(store.abort_import().unwrap_err(), refused);
            assert_eq!(store.truncate_history(12).unwrap_err(), refused);
            assert_eq!(detached.pin(&id(12)).err().unwrap(), refused);
            assert_eq!(detached.export(&id(12), &[], None, 1).unwrap_err(), refused);
            drop(store);
            test_hooks::STOP_AT_STEP.set(Some(2));
            assert!(open(&dbs).is_err());
            test_hooks::STOP_AT_STEP.set(None);
            let mut store = open(&dbs).unwrap();
            assert_eq!(history_rows(&dbs), expected);
            check(&mut store, states);
        }
    }
}

#[test]
fn test_a_truncation_stopped_is_finished_when_opened() {
    for importing in [false, true] {
        check_stopped_resets(
            |store| {
                if importing && store.import_marker()?.is_none() {
                    import_chunks(store);
                }
                store.truncate_history(20)
            },
            |store, mut states| {
                assert_eq!(store.historical_tip().unwrap(), Some((id(20), 20)));
                assert_eq!(store.height_of_pending_root(), 21);
                assert!(store.get(&id(21), &key(0)).is_err());
                assert!(store.get(&id(35), &key(0)).is_err());
                for height in 12..21 {
                    assert_state(store, &id(height), &states[&height]);
                }
                assert_goes_on(store, 20, &mut states);
            },
        );
    }
}

#[test]
fn test_the_end_of_an_import_stopped_is_finished_when_opened() {
    check_stopped_resets(
        |store| {
            let (import, _) = import_chunks(store);
            store.finish_import(import)
        },
        |store, states| {
            assert_eq!(store.historical_tip().unwrap(), Some((IMPORT, 60)));
            assert_eq!(store.height_of_pending_root(), 61);
            assert!(store.get(&id(35), &key(0)).is_err());
            assert_state(store, &id(29), &states[&29]);
            let state = (20..KEYS).map(|k| (key(k), key(k + 1000))).collect();
            assert_state(store, &IMPORT, &state);
        },
    );
}

/// After a truncation, the snapshots of the pending part and the cleanups of the
/// pending db go on from the new root, not only once it is above the old one; a
/// snapshot taken before is not written after.
#[test]
fn test_snapshots_and_cleanups_go_on_after_a_truncation() {
    let dbs = dbs();
    let mut store = open(&dbs).unwrap();
    let mut states = BTreeMap::new();
    let n = 10 * CHANGE_ROOTS_PER_SNAPSHOT;
    commits(&mut store, None, 0..n + 2, &mut states);
    let mut taken = None;
    for height in 1..=n {
        if let Some(snapshot) = store.confirm_deferring_snapshot(height, id(n + 1)).unwrap() {
            // The last one is left to write.
            if let Some(before) = taken.replace(snapshot) {
                before.run().unwrap();
            }
        }
    }
    store.pending_cleanup().unwrap().unwrap().run().unwrap();
    store.truncate_history(5).unwrap();
    let rows_after_truncation = snapshot_heights(&dbs);
    taken.unwrap().run().unwrap();
    assert_eq!(snapshot_heights(&dbs), rows_after_truncation);

    let top = 6 + 4 * CHANGE_ROOTS_PER_SNAPSHOT;
    commits(&mut store, Some(id(5)), 6..top + 2, &mut states);
    for height in 7..=top {
        store.confirm(height, id(top + 1)).unwrap();
    }
    let heights = snapshot_heights(&dbs);
    assert!(heights.len() > 2, "{heights:?}");
    store.pending_cleanup().unwrap().unwrap().run().unwrap();
    assert!(snapshot_heights(&dbs).len() < heights.len());
    drop(store);
    let store = open(&dbs).unwrap();
    assert_eq!(store.height_of_pending_root(), top);
    for height in 0..top + 2 {
        assert_state(&store, &id(height), &states[&height]);
    }
}

/// The heights of the snapshots of the pending part in the pending db.
fn snapshot_heights(dbs: &Dbs) -> Vec<u64> {
    crate::middlewares::snapshot_heights::<super::storage::PendingSchema, _>(&dbs.1).unwrap()
}

/// A truncation stopped before its first batch did not happen.
#[test]
fn test_a_truncation_refused_changes_nothing() {
    let dbs = dbs();
    let (mut store, states) = store_with_history(&dbs, 12);
    let before = history_rows(&dbs);
    store.truncate_history(5).unwrap_err();
    store.truncate_history(35).unwrap_err();
    assert_eq!(history_rows(&dbs), before);
    for (height, state) in &states {
        assert_state(&store, &id(*height), state);
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

fn status_mib(name: &str) -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with(name)).unwrap();
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<f64>()
        .unwrap()
        / 1024.0
}

/// The memory of opening a store with an import not finished, in steps run as
/// separate processes (`FLAT_ABORT_STEP`) on a store at `FLAT_ABORT_DIR`:
/// - `import`: imports `FLAT_ABORT_KEYS` (2000000) keys of 56 bytes with values
///   of 40 bytes into an empty store, in chunks of 3700, and exits without
///   finishing;
/// - `open`: opens the store.
///
/// Prints the time and the peak of the resident memory of the process. The
/// block cache and write buffers are 384/384 MiB for the historical db and
/// 64/192 MiB for the pending one.
#[test]
#[ignore]
fn bench_open_with_an_import_not_finished() {
    let dir = std::env::var("FLAT_ABORT_DIR").unwrap();
    let keys = env_u64("FLAT_ABORT_KEYS", 2_000_000);
    let step = std::env::var("FLAT_ABORT_STEP").unwrap();
    if step == "import" {
        clear_dir(&dir);
    }
    let memory = |block_cache_mib, write_buffer_mib| RocksDbMemory {
        block_cache_mib,
        write_buffer_mib,
    };
    let start = Instant::now();
    let mut store: FlatStorage<
        WrappedRocksDb<FlatHistoricalTable>,
        WrappedRocksDb<FlatPendingTable>,
    > = FlatStorage::open_paths_with_memory(
        Path::new(&dir).join("historical"),
        Path::new(&dir).join("pending"),
        Some(FlatMemory {
            historical: memory(384, 384),
            pending: memory(64, 192),
        }),
    )
    .unwrap();
    match step.as_str() {
        "import" => {
            let import = store.begin_import(IMPORT, 1000).unwrap();
            for from in (0..keys).step_by(3700) {
                let chunk: Vec<_> = (from..keys.min(from + 3700))
                    .map(|i| {
                        let mut k = [0xab; 56];
                        k[..8].copy_from_slice(&i.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
                        let mut v = [0u8; 40];
                        for (j, part) in v.chunks_mut(8).enumerate() {
                            let x = (i ^ (j as u64) << 40).wrapping_mul(0xbf58476d1ce4e5b9);
                            part.copy_from_slice(&(x ^ x >> 31).to_be_bytes());
                        }
                        (Box::from(&k[..]), Box::from(&v[..]))
                    })
                    .collect();
                store.import_chunk(&import, chunk).unwrap();
            }
        }
        "open" => assert_eq!(store.historical_tip().unwrap(), None),
        step => panic!("FLAT_ABORT_STEP: import or open, not {step}"),
    }
    println!(
        "{step} keys={keys} seconds={:.1} peak_rss_mib={:.0}",
        start.elapsed().as_secs_f64(),
        status_mib("VmHWM:"),
    );
    // As a stop: nothing is closed.
    std::process::exit(0);
}
