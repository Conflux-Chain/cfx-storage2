//! Benchmarks of the flat store on RocksDB. Ignored by default; run one with
//!
//! ```text
//! FLAT_BENCH_DIR=/cfx-storage2/__flat_kv_bench \
//!   cargo test -r --lib flat::bench::bench_load -- --ignored --nocapture
//! ```
//!
//! The parameters are environment variables (see each benchmark). The
//! databases go under `FLAT_BENCH_DIR` (cleared first).

use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{CommitID, FlatHistoricalTable, FlatPendingTable, FlatStorage};
use crate::{
    backends::impls::kvdb_rocksdb::WrappedRocksDb,
    middlewares::{clear_dir, clear_dir_then_create},
};

type Store = FlatStorage<WrappedRocksDb<FlatHistoricalTable>, WrappedRocksDb<FlatPendingTable>>;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map(|v| v.replace('_', "").parse().expect(name))
        .unwrap_or(default)
}

fn bench_dir(name: &str) -> PathBuf {
    let base = std::env::var("FLAT_BENCH_DIR").unwrap_or("/cfx-storage2/__flat_kv_bench".into());
    Path::new(&base).join(name)
}

fn open(dir: &Path) -> Store {
    let (h, p) = (dir.join("historical"), dir.join("pending"));
    clear_dir_then_create(h.to_str().unwrap());
    clear_dir_then_create(p.to_str().unwrap());
    Store::open_paths(&h, &p).unwrap()
}

/// The key of index `i`: 32 bytes that look random.
fn key(i: u64) -> Box<[u8]> {
    let mut out = [0u8; 32];
    for (j, chunk) in out.chunks_mut(8).enumerate() {
        chunk.copy_from_slice(&splitmix64(i.wrapping_mul(4).wrapping_add(j as u64)).to_be_bytes());
    }
    Box::new(out)
}

fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

fn value(rng: &mut StdRng) -> Option<Box<[u8]>> {
    Some(Box::new(rng.gen::<[u8; 32]>()))
}

fn commit_id(epoch: u64) -> CommitID {
    CommitID::from_low_u64_be(epoch + 1)
}

/// `(VmRSS, VmHWM)` of the process, in MiB.
fn memory_mib() -> (u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|kb| kb.parse::<u64>().ok())
            .map_or(0, |kb| kb / 1024)
    };
    (field("VmRSS:"), field("VmHWM:"))
}

/// The size of the files under `dir`, in MiB.
fn disk_mib(dir: &Path) -> u64 {
    fn size(path: &Path) -> u64 {
        match std::fs::metadata(path) {
            Ok(m) if m.is_dir() => std::fs::read_dir(path)
                .map(|entries| entries.flatten().map(|e| size(&e.path())).sum())
                .unwrap_or(0),
            Ok(m) => m.len(),
            Err(_) => 0,
        }
    }
    size(dir) / (1 << 20)
}

#[derive(Default)]
struct Window {
    epochs: u64,
    reads: u64,
    read_time: Duration,
    commit_time: Duration,
    commit_max: Duration,
    confirms: u64,
    confirm_time: Duration,
    snapshot_time: Duration,
    cleanup_time: Duration,
    gcs: u64,
    gc_time: Duration,
}

impl Window {
    fn print(&self, phase: &str, epoch: u64, dir: &Path) {
        let per = |d: Duration, n: u64| d.as_secs_f64() / n.max(1) as f64;
        let (rss, hwm) = memory_mib();
        println!(
            "{phase} epoch={epoch} read_us={:.2} commit_ms={:.3} commit_max_ms={:.3} confirms={} \
             confirm_s={:.4} snapshot_s={:.4} cleanup_s={:.4} gcs={} gc_s={:.3} rss_mib={rss} \
             hwm_mib={hwm} disk_mib={}",
            per(self.read_time, self.reads) * 1e6,
            per(self.commit_time, self.epochs) * 1e3,
            self.commit_max.as_secs_f64() * 1e3,
            self.confirms,
            per(self.confirm_time, self.confirms),
            per(self.snapshot_time, self.confirms),
            per(self.cleanup_time, self.confirms),
            self.gcs,
            per(self.gc_time, self.gcs),
            disk_mib(dir),
        );
    }
}

/// The load of the downstream prototype: `FLAT_KEYS` keys (20M) written in
/// `FLAT_FILL_EPOCHS` epochs (8000), then `FLAT_STEADY_EPOCHS` epochs (22000)
/// each reading `FLAT_READS` keys (500) at its parent, the checkout, and
/// writing `FLAT_WRITES` keys (200); every `FLAT_CONFIRM_EVERY` epochs (50),
/// the commits more than `FLAT_LAG` (100) epochs old are confirmed. Prints a
/// line every `FLAT_REPORT_EVERY` epochs (1000); at the end, exports the
/// state of the historical tip. With `FLAT_GC_EVERY` above 0, every that many
/// epochs (at a confirmation) the history below the last `FLAT_GC_KEEP`
/// (10000) confirmed heights is collected.
#[test]
#[ignore]
fn bench_load() {
    let keys = env("FLAT_KEYS", 20_000_000);
    let fill_epochs = env("FLAT_FILL_EPOCHS", 8_000);
    let steady_epochs = env("FLAT_STEADY_EPOCHS", 22_000);
    let reads = env("FLAT_READS", 500);
    let writes = env("FLAT_WRITES", 200);
    let lag = env("FLAT_LAG", 100);
    let confirm_every = env("FLAT_CONFIRM_EVERY", 50);
    let report_every = env("FLAT_REPORT_EVERY", 1_000);
    let gc_every = env("FLAT_GC_EVERY", 0);
    let gc_keep = env("FLAT_GC_KEEP", 10_000);
    let dir = bench_dir("load");
    println!(
        "keys={keys} fill_epochs={fill_epochs} steady_epochs={steady_epochs} reads={reads} \
         writes={writes} lag={lag} confirm_every={confirm_every} gc_every={gc_every} \
         gc_keep={gc_keep}"
    );
    let mut store = open(&dir);
    let mut rng = StdRng::seed_from_u64(0);
    let mut written = 0u64;
    let mut window = Window::default();
    let per_fill_epoch = keys.div_ceil(fill_epochs.max(1));
    for epoch in 0..fill_epochs + steady_epochs {
        let parent = epoch.checked_sub(1).map(commit_id);
        let fill = epoch < fill_epochs;
        if let Some(parent) = parent {
            store.checkout_current(parent).unwrap();
            if !fill && written > 0 {
                let reader = store.as_reader().unwrap();
                let start = Instant::now();
                for _ in 0..reads {
                    let k = key(rng.gen_range(0..written));
                    std::hint::black_box(reader.get(&parent, &k).unwrap());
                }
                window.read_time += start.elapsed();
                window.reads += reads;
            }
        }
        let changes: Vec<_> = if fill {
            let end = (written + per_fill_epoch).min(keys);
            let changes = (written..end).map(|i| (key(i), value(&mut rng))).collect();
            written = end;
            changes
        } else {
            (0..writes)
                .map(|_| (key(rng.gen_range(0..written)), value(&mut rng)))
                .collect()
        };
        let start = Instant::now();
        store.commit(parent, commit_id(epoch), changes).unwrap();
        let elapsed = start.elapsed();
        window.commit_time += elapsed;
        window.commit_max = window.commit_max.max(elapsed);
        window.epochs += 1;

        if epoch % confirm_every == 0 && epoch >= lag {
            let start = Instant::now();
            let snapshot = store
                .confirm_deferring_snapshot(epoch - lag, commit_id(epoch))
                .unwrap();
            window.confirm_time += start.elapsed();
            window.confirms += 1;
            let start = Instant::now();
            if let Some(snapshot) = snapshot {
                snapshot.run().unwrap();
            }
            window.snapshot_time += start.elapsed();
            let start = Instant::now();
            if let Some(cleanup) = store.pending_cleanup().unwrap() {
                cleanup.run().unwrap();
            }
            window.cleanup_time += start.elapsed();
            if gc_every > 0 && epoch % gc_every == 0 && epoch - lag > gc_keep {
                let start = Instant::now();
                store.gc_history(epoch - lag - gc_keep).unwrap();
                window.gc_time += start.elapsed();
                window.gcs += 1;
            }
        }
        if (epoch + 1) % report_every == 0 {
            window.print(if fill { "fill" } else { "steady" }, epoch + 1, &dir);
            window = Window::default();
        }
    }

    let (tip, height) = store.historical_tip().unwrap().unwrap();
    let history = store.history();
    let _pin = history.pin(&tip).unwrap();
    let start = Instant::now();
    let (count, batches) = export_all(&history, &tip);
    println!(
        "export height={height} keys={count} batches={batches} seconds={:.1}",
        start.elapsed().as_secs_f64()
    );
    let (rss, hwm) = memory_mib();
    println!(
        "end rss_mib={rss} hwm_mib={hwm} disk_mib={} {}",
        disk_mib(&dir),
        rows(&store)
    );
    drop(store);
    if env("FLAT_KEEP", 0) == 0 {
        clear_dir(dir.to_str().unwrap());
    }
}

/// Exports the state of `commit` in batches of `FLAT_EXPORT_BATCH` keys
/// (10000); returns the keys and the batches.
fn export_all(
    history: &super::FlatHistory<WrappedRocksDb<FlatHistoricalTable>>,
    commit: &CommitID,
) -> (u64, u64) {
    let limit = env("FLAT_EXPORT_BATCH", 10_000) as usize;
    let (mut count, mut batches) = (0u64, 0u64);
    let mut next = Some(Box::<[u8]>::from(&[][..]));
    while let Some(from) = next {
        let batch = history.export(commit, &from, None, limit).unwrap();
        count += batch.items.len() as u64;
        batches += 1;
        next = batch.next;
    }
    (count, batches)
}

/// The export of a state of `FLAT_KEYS` keys (100M), imported in chunks of
/// `FLAT_IMPORT_CHUNK` keys (100000) at height 1000; then, as many epochs of
/// `FLAT_WRITES` changes (200) as `FLAT_EPOCHS` (10000) are committed and
/// confirmed on it, and the state of the tip is exported again.
#[test]
#[ignore]
fn bench_export() {
    let keys = env("FLAT_KEYS", 100_000_000);
    let chunk = env("FLAT_IMPORT_CHUNK", 100_000);
    let epochs = env("FLAT_EPOCHS", 10_000);
    let writes = env("FLAT_WRITES", 200);
    let dir = bench_dir("export");
    println!("keys={keys} chunk={chunk} epochs={epochs} writes={writes}");
    let mut store = open(&dir);
    let mut rng = StdRng::seed_from_u64(1);

    let start = Instant::now();
    let base = commit_id(1000);
    let import = store.begin_import(base, 1000).unwrap();
    let mut i = 0;
    while i < keys {
        let end = (i + chunk).min(keys);
        let items: Vec<_> = (i..end)
            .map(|i| (key(i), Box::from(&rng.gen::<[u8; 32]>()[..])))
            .collect();
        store.import_chunk(&import, items).unwrap();
        i = end;
    }
    store.finish_import(import).unwrap();
    println!(
        "import keys={keys} seconds={:.1} disk_mib={}",
        start.elapsed().as_secs_f64(),
        disk_mib(&dir)
    );

    let history = store.history();
    let start = Instant::now();
    let (count, batches) = export_all(&history, &base);
    println!(
        "export height=1000 keys={count} batches={batches} seconds={:.1}",
        start.elapsed().as_secs_f64()
    );

    let start = Instant::now();
    for e in 0..=epochs {
        let changes: Vec<_> = (0..writes)
            .map(|_| (key(rng.gen_range(0..keys)), value(&mut rng)))
            .collect();
        let parent = if e == 0 { base } else { commit_id(1000 + e) };
        store
            .commit(Some(parent), commit_id(1001 + e), changes)
            .unwrap();
        if e % 50 == 0 && e >= 100 {
            store.confirm(1001 + e - 100, commit_id(1001 + e)).unwrap();
        }
    }
    println!(
        "commits epochs={epochs} seconds={:.1}",
        start.elapsed().as_secs_f64()
    );
    let (tip, height) = store.historical_tip().unwrap().unwrap();
    let start = Instant::now();
    let (count, batches) = export_all(&history, &tip);
    println!(
        "export height={height} keys={count} batches={batches} seconds={:.1}",
        start.elapsed().as_secs_f64()
    );
    let (rss, hwm) = memory_mib();
    println!(
        "end rss_mib={rss} hwm_mib={hwm} disk_mib={}",
        disk_mib(&dir)
    );
    drop(store);
    if env("FLAT_KEEP", 0) == 0 {
        clear_dir(dir.to_str().unwrap());
    }
}

/// A collection that reclaims tombstones: `FLAT_KEYS` keys (10M) written in
/// `FLAT_FILL_EPOCHS` epochs (1000), then `FLAT_DELETE_EPOCHS` epochs (1000)
/// each deleting `FLAT_DELETES` keys (2000) and writing `FLAT_WRITES` (200),
/// all confirmed; then one collection with the floor at the tip. Prints the
/// rows of the history tables and the disk before and after, and the time.
/// Then `FLAT_AFTER_EPOCHS` epochs (1000) each writing `FLAT_WRITES` keys,
/// confirmed every 50, printing the disk every 100: RocksDB frees the space
/// of removed rows only when it compacts the files that hold them.
#[test]
#[ignore]
fn bench_gc() {
    let keys = env("FLAT_KEYS", 10_000_000);
    let fill_epochs = env("FLAT_FILL_EPOCHS", 1_000);
    let delete_epochs = env("FLAT_DELETE_EPOCHS", 1_000);
    let deletes = env("FLAT_DELETES", 2_000);
    let writes = env("FLAT_WRITES", 200);
    let dir = bench_dir("gc");
    println!(
        "keys={keys} fill_epochs={fill_epochs} delete_epochs={delete_epochs} deletes={deletes} \
         writes={writes}"
    );
    let mut store = open(&dir);
    let mut rng = StdRng::seed_from_u64(2);
    let per_fill_epoch = keys.div_ceil(fill_epochs.max(1));
    let mut written = 0;
    let mut deleted = 0;
    let total = fill_epochs + delete_epochs;
    for epoch in 0..total + 1 {
        let changes: Vec<(Box<[u8]>, Option<Box<[u8]>>)> = if epoch < fill_epochs {
            let end = (written + per_fill_epoch).min(keys);
            let changes = (written..end).map(|i| (key(i), value(&mut rng))).collect();
            written = end;
            changes
        } else {
            let end = (deleted + deletes).min(written);
            let mut changes: Vec<_> = (deleted..end).map(|i| (key(i), None)).collect();
            deleted = end;
            if deleted < written {
                changes.extend(
                    (0..writes).map(|_| (key(rng.gen_range(deleted..written)), value(&mut rng))),
                );
            }
            changes
        };
        store
            .commit(
                epoch.checked_sub(1).map(commit_id),
                commit_id(epoch),
                changes,
            )
            .unwrap();
        if epoch % 50 == 0 && epoch > 0 {
            store.confirm(epoch, commit_id(epoch)).unwrap();
        }
    }
    store.confirm(total, commit_id(total)).unwrap();
    println!(
        "before deleted={deleted} {} disk_mib={}",
        rows(&store),
        disk_mib(&dir)
    );
    let start = Instant::now();
    let floor = store.gc_history(total - 1).unwrap();
    println!(
        "gc floor={floor} seconds={:.1} {} disk_mib={}",
        start.elapsed().as_secs_f64(),
        rows(&store),
        disk_mib(&dir)
    );
    let after_epochs = env("FLAT_AFTER_EPOCHS", 1_000);
    for epoch in total + 1..=total + after_epochs {
        let changes: Vec<_> = (0..writes)
            .map(|_| (key(rng.gen_range(deleted..written)), value(&mut rng)))
            .collect();
        store
            .commit(Some(commit_id(epoch - 1)), commit_id(epoch), changes)
            .unwrap();
        if epoch % 50 == 0 {
            store.confirm(epoch, commit_id(epoch)).unwrap();
        }
        if (epoch - total) % 100 == 0 {
            println!("after epochs={} disk_mib={}", epoch - total, disk_mib(&dir));
        }
    }
    drop(store);
    if env("FLAT_KEEP", 0) == 0 {
        clear_dir(dir.to_str().unwrap());
    }
}

/// The rows of the history index and change tables.
fn rows(store: &Store) -> String {
    use crate::{
        backends::{DatabaseTrait, TableRead},
        middlewares::table_schema::{HistoryChangeTable, HistoryIndicesTable},
    };
    let db = &store.historical_db;
    let index = db
        .view::<HistoryIndicesTable<super::tables::FlatKeyValues>>()
        .unwrap()
        .iter_from_start()
        .unwrap()
        .count();
    let changes = db
        .view::<HistoryChangeTable<super::tables::FlatKeyValues>>()
        .unwrap()
        .iter_from_start()
        .unwrap()
        .count();
    format!("index_rows={index} change_rows={changes}")
}
