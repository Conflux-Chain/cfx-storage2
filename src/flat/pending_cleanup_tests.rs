//! The cleanup of the pending db in batches: stopped between two batches, the
//! store opens the same and the next cleanup ends where one in a single batch
//! does; and the memory of a large cleanup.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{
    CommitID, FlatError, FlatHistoricalTable, FlatPendingTable, FlatStorage, PendingCleanupLimits,
};
use crate::{
    backends::{impls::kvdb_rocksdb::WrappedRocksDb, TableNameTrait},
    errors::StorageError,
    middlewares::{clear_dir, clear_dir_then_create, pending_cleanup_test_hooks},
};

type Store = FlatStorage<WrappedRocksDb<FlatHistoricalTable>, WrappedRocksDb<FlatPendingTable>>;

fn paths(dir: &Path) -> (String, String) {
    let path = |name: &str| dir.join(name).to_str().unwrap().to_string();
    (path("historical"), path("pending"))
}

fn open(dir: &Path) -> Store {
    let (h, p) = paths(dir);
    Store::open_paths(h, p).unwrap()
}

fn create(dir: &Path) -> Store {
    let (h, p) = paths(dir);
    clear_dir_then_create(&h);
    clear_dir_then_create(&p);
    open(dir)
}

fn commit_id(epoch: u64) -> CommitID {
    CommitID::from_low_u64_be(epoch + 1)
}

fn key(i: u64) -> Box<[u8]> {
    let mut out = [0u8; 32];
    out[..8].copy_from_slice(&i.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
    out[8..16].copy_from_slice(&i.to_be_bytes());
    Box::new(out)
}

/// Every record of the pending db, by column.
fn pending_records(store: &Store) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    (0..FlatPendingTable::num_tables())
        .map(|col| store.pending_db.records(col))
        .collect()
}

fn is_stopped(e: &FlatError) -> bool {
    matches!(e, FlatError::Storage(StorageError::InvalidConfig(why))
        if why == pending_cleanup_test_hooks::STOPPED)
}

/// A chain of commits, each confirming the one `LAG` below it, with a
/// cleanup every few epochs: in one batch on one store; on the other in small
/// batches, stopped after some of them, the store reopened at times. The
/// reads of the second store match the state of the chain at every epoch, and
/// after a last cleanup the pending dbs hold the same records.
#[test]
fn test_pending_cleanup_stopped_between_batches() {
    const EPOCHS: u64 = 300;
    const LAG: u64 = 3;
    const KEYS: u64 = 40;
    let (dir_a, dir_b) = (
        Path::new("__test_flat_pending_cleanup_one_batch"),
        Path::new("__test_flat_pending_cleanup_batches"),
    );
    let mut one_batch = create(dir_a);
    let mut batches = create(dir_b);
    let mut rng = StdRng::seed_from_u64(0);
    let mut states: Vec<BTreeMap<Box<[u8]>, Box<[u8]>>> = Vec::new();
    let (mut stopped, mut reopened) = (0, 0);
    for epoch in 0..EPOCHS {
        let parent = epoch.checked_sub(1).map(commit_id);
        let mut state = states.last().cloned().unwrap_or_default();
        let changes: Vec<_> = (0..rng.gen_range(1..12))
            .map(|_| {
                let k = key(rng.gen_range(0..KEYS));
                let v: Box<[u8]> = Box::new(rng.gen::<[u8; 8]>());
                state.insert(k.clone(), v.clone());
                (k, Some(v))
            })
            .collect();
        states.push(state);
        for store in [&mut one_batch, &mut batches] {
            store
                .commit(parent, commit_id(epoch), changes.clone())
                .unwrap();
            if epoch >= LAG {
                store.confirm(epoch - LAG, commit_id(epoch)).unwrap();
            }
        }
        if epoch % 7 == 0 {
            if let Some(cleanup) = one_batch.pending_cleanup().unwrap() {
                cleanup
                    .with_limits(PendingCleanupLimits {
                        records: usize::MAX,
                    })
                    .run()
                    .unwrap();
            }
            if let Some(cleanup) = batches.pending_cleanup().unwrap() {
                let cleanup = cleanup.with_limits(PendingCleanupLimits {
                    records: rng.gen_range(1..=16),
                });
                pending_cleanup_test_hooks::stop_after_batches(Some(rng.gen_range(1..=4)));
                let result = cleanup.run();
                pending_cleanup_test_hooks::stop_after_batches(None);
                match result {
                    Ok(()) => {}
                    Err(e) if is_stopped(&e) => stopped += 1,
                    Err(e) => panic!("{e:?}"),
                }
            }
            if rng.gen_bool(0.5) {
                drop(batches);
                batches = open(dir_b);
                reopened += 1;
            }
        }
        // The pending commits read their states.
        batches.checkout_current(commit_id(epoch)).unwrap();
        let reader = batches.as_reader().unwrap();
        for e in epoch.saturating_sub(LAG)..=epoch {
            for i in 0..KEYS {
                let k = key(i);
                assert_eq!(
                    reader.get(&commit_id(e), &k).unwrap(),
                    states[e as usize].get(&k).cloned(),
                    "epoch {epoch}, commit {e}"
                );
            }
        }
    }
    assert!(stopped >= 10 && reopened >= 10, "{stopped} {reopened}");
    for store in [&one_batch, &batches] {
        store.pending_cleanup().unwrap().unwrap().run().unwrap();
    }
    assert_eq!(pending_records(&one_batch), pending_records(&batches));
    drop((one_batch, batches));
    clear_dir(dir_a.to_str().unwrap());
    clear_dir(dir_b.to_str().unwrap());
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn env_u64(name: &str, default: u64) -> u64 {
    env(name).map_or(default, |v| v.replace('_', "").parse().expect(name))
}

/// `name` of `/proc/self/status`, in KiB.
fn status_kib(name: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find(|l| l.starts_with(name))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|kb| kb.parse().ok())
        .unwrap()
}

/// The bytes the process has allocated (jemalloc's `stats.allocated`), RocksDB
/// included: with the `test-jemalloc` feature, its allocations go to jemalloc
/// too.
#[cfg(feature = "test-jemalloc")]
fn allocated() -> u64 {
    use std::{ffi::c_void, ptr::null_mut};
    unsafe {
        let mut epoch: u64 = 1;
        let mut len = std::mem::size_of::<u64>();
        tikv_jemalloc_sys::mallctl(
            c"epoch".as_ptr(),
            null_mut(),
            null_mut(),
            &mut epoch as *mut u64 as *mut c_void,
            len,
        );
        let mut value: usize = 0;
        len = std::mem::size_of::<usize>();
        let rc = tikv_jemalloc_sys::mallctl(
            c"stats.allocated".as_ptr(),
            &mut value as *mut usize as *mut c_void,
            &mut len,
            null_mut(),
            0,
        );
        assert_eq!(rc, 0, "jemalloc's stats.allocated");
        value as u64
    }
}

#[cfg(not(feature = "test-jemalloc"))]
fn allocated() -> u64 {
    panic!("run with the test-jemalloc feature");
}

/// The memory of a large pending cleanup, in steps run as separate processes
/// (`FLAT_CLEANUP_STEP`), on a store under `FLAT_CLEANUP_DIR`:
///
/// - `build`: a chain of `FLAT_CLEANUP_EPOCHS` (500) commits of
///   `FLAT_CLEANUP_CHANGES` (10000) changes each, of `FLAT_CLEANUP_KEY_BYTES`
///   (32) byte keys and 32-byte values,
///   each confirming the one `FLAT_CLEANUP_LAG` (10) below it; no pending
///   cleanup. Then copies the
///   store to `<dir>-copy`.
/// - `run`: opens the store (`FLAT_CLEANUP_COPY`: the copy), runs one pending
///   cleanup in batches of `FLAT_CLEANUP_RECORDS` records (32768; 0: one
///   batch), and prints the growth of the resident memory of the process
///   during it: its peak (VmHWM, reset before the cleanup), and the block
///   cache and memtables of the pending db, and the other bytes allocated
///   (with the `test-jemalloc` feature), sampled every millisecond, and the
///   peak of the bytes allocated from Rust (RocksDB's are not). With
///   `FLAT_CLEANUP_PENDING_CACHE_MIB` and `FLAT_CLEANUP_PENDING_WRITE_BUFFER_MIB`,
///   the pending db has this block cache and these write buffers (see
///   [`FlatStorage::open_paths_with_memory`]).
/// - `compare`: checks that the pending dbs of the store and its copy hold the
///   same records.
#[test]
#[ignore]
fn bench_pending_cleanup_memory() {
    let dir = env("FLAT_CLEANUP_DIR").unwrap_or("/cfx-storage2/__flat_cleanup_bench".into());
    let copy = format!("{dir}-copy");
    match env("FLAT_CLEANUP_STEP").as_deref() {
        Some("build") => {
            let epochs = env_u64("FLAT_CLEANUP_EPOCHS", 500);
            let changes = env_u64("FLAT_CLEANUP_CHANGES", 10_000);
            let lag = env_u64("FLAT_CLEANUP_LAG", 10);
            let key_bytes = env_u64("FLAT_CLEANUP_KEY_BYTES", 32) as usize;
            assert!(key_bytes >= 16, "FLAT_CLEANUP_KEY_BYTES");
            let mut store = create(Path::new(&dir));
            let mut rng = StdRng::seed_from_u64(0);
            for epoch in 0..epochs {
                let parent = epoch.checked_sub(1).map(commit_id);
                let batch: Vec<_> = (0..changes)
                    .map(|i| {
                        let v: Box<[u8]> = Box::new(rng.gen::<[u8; 32]>());
                        let mut k = key(epoch * changes + i).into_vec();
                        k.resize(key_bytes, 0xab);
                        (k.into_boxed_slice(), Some(v))
                    })
                    .collect();
                store.commit(parent, commit_id(epoch), batch).unwrap();
                if epoch >= lag {
                    store.confirm(epoch - lag, commit_id(epoch)).unwrap();
                }
            }
            let counts: Vec<_> = pending_records(&store).iter().map(Vec::len).collect();
            println!("pending records by column: {counts:?}");
            drop(store);
            clear_dir(&copy);
            let status = std::process::Command::new("cp")
                .args(["-a", &dir, &copy])
                .status()
                .unwrap();
            assert!(status.success());
        }
        Some("run") => {
            let dir = if env("FLAT_CLEANUP_COPY").is_some() {
                copy
            } else {
                dir
            };
            let records = match env_u64("FLAT_CLEANUP_RECORDS", 32_768) {
                0 => usize::MAX,
                n => n as usize,
            };
            let store = match (
                env_u64("FLAT_CLEANUP_PENDING_CACHE_MIB", 0),
                env_u64("FLAT_CLEANUP_PENDING_WRITE_BUFFER_MIB", 0),
            ) {
                (0, 0) => open(Path::new(&dir)),
                (cache, write_buffers) => {
                    let (h, p) = paths(Path::new(&dir));
                    let memory = super::FlatMemory {
                        historical: crate::backends::RocksDbMemory {
                            block_cache_mib: 512,
                            write_buffer_mib: 512,
                        },
                        pending: crate::backends::RocksDbMemory {
                            block_cache_mib: cache as usize,
                            write_buffer_mib: write_buffers as usize,
                        },
                    };
                    Store::open_paths_with_memory(h, p, Some(memory)).unwrap()
                }
            };
            let before: Vec<_> = pending_records(&store).iter().map(Vec::len).collect();
            let cleanup = store.pending_cleanup().unwrap().unwrap();
            let pending_db = store.pending_db.clone();
            // The bytes of RocksDB's block cache and memtables of the pending db,
            // and the other bytes allocated.
            let sample = move || {
                let u = pending_db.memory_usage();
                let rocksdb = u.block_cache_bytes + u.memtable_bytes;
                (rocksdb, allocated().saturating_sub(rocksdb))
            };
            let ((rocksdb_before, other_before), rss_before) = (sample(), status_kib("VmRSS:"));
            std::fs::write("/proc/self/clear_refs", "5").unwrap();
            #[cfg(feature = "test-jemalloc")]
            let (rust_before, _) = {
                crate::test_allocator::reset_rust_heap_peak();
                crate::test_allocator::rust_heap()
            };
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sampler = {
                let (done, sample) = (done.clone(), sample.clone());
                std::thread::spawn(move || {
                    let mut max = (0, 0);
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        let (rocksdb, other) = sample();
                        max = (max.0.max(rocksdb), max.1.max(other));
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    max
                })
            };
            let start = std::time::Instant::now();
            cleanup
                .with_limits(PendingCleanupLimits { records })
                .run()
                .unwrap();
            let seconds = start.elapsed().as_secs_f64();
            #[cfg(feature = "test-jemalloc")]
            let rust_growth = (crate::test_allocator::rust_heap().1 - rust_before).max(0) as u64;
            #[cfg(not(feature = "test-jemalloc"))]
            let rust_growth = 0;
            let hwm = status_kib("VmHWM:") << 10;
            done.store(true, std::sync::atomic::Ordering::Release);
            let (rocksdb_max, other_max) = sampler.join().unwrap();
            let after: Vec<_> = pending_records(&store).iter().map(Vec::len).collect();
            let mib = |bytes: u64| bytes as f64 / (1u64 << 20) as f64;
            println!(
                "records_per_batch={records} seconds={seconds:.2} pending_records_before={before:?} \
                 after={after:?} peak_rss_growth_mib={:.1} \
                 rocksdb_cache_and_memtables_mib={:.1}->{:.1} other_allocated_growth_mib={:.1} rust_heap_growth_mib={:.1}",
                mib(hwm.saturating_sub(rss_before << 10)),
                mib(rocksdb_before),
                mib(rocksdb_max),
                mib(other_max.saturating_sub(other_before)),
                mib(rust_growth),
            );
        }
        Some("compare") => {
            let a = pending_records(&open(Path::new(&dir)));
            let b = pending_records(&open(Path::new(&copy)));
            let counts: Vec<_> = a.iter().map(Vec::len).collect();
            assert!(a == b, "the pending dbs differ");
            println!("the pending dbs hold the same records: {counts:?}");
        }
        step => panic!("FLAT_CLEANUP_STEP: build, run or compare, not {step:?}"),
    }
}
