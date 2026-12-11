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
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};

use parking_lot::Mutex;

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{CommitID, FlatHistoricalTable, FlatPendingTable, FlatStorage, HistoryReclaim};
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

/// What the reclamations run in the background did.
#[derive(Default, Clone)]
struct ReclaimStats {
    /// Reclamations run to the end.
    done: u64,
    batches: u64,
    batch_time: Duration,
    batch_max: Duration,
    log_rows: u64,
    versions: u64,
    /// The time of the last reclamation run to the end, from when it was
    /// handed over.
    last_seconds: f64,
}

/// Runs the reclamations handed to it in a thread, in batches, as a host
/// would after releasing its lock around the store.
struct Reclaimer {
    send: Option<mpsc::Sender<(Instant, HistoryReclaim<WrappedRocksDb<FlatHistoricalTable>>)>>,
    thread: Option<thread::JoinHandle<()>>,
    stats: Arc<Mutex<ReclaimStats>>,
}

impl Reclaimer {
    fn new() -> Self {
        let (send, receive) =
            mpsc::channel::<(Instant, HistoryReclaim<WrappedRocksDb<FlatHistoricalTable>>)>();
        let stats = Arc::new(Mutex::new(ReclaimStats::default()));
        let shared = stats.clone();
        let thread = thread::spawn(move || {
            for (handed, reclaim) in receive {
                loop {
                    let start = Instant::now();
                    let batch = reclaim.run_batch().unwrap();
                    let elapsed = start.elapsed();
                    let mut stats = shared.lock();
                    stats.batches += 1;
                    stats.batch_time += elapsed;
                    stats.batch_max = stats.batch_max.max(elapsed);
                    stats.log_rows += batch.log_rows as u64;
                    stats.versions += batch.versions as u64;
                    if !batch.more {
                        stats.done += 1;
                        stats.last_seconds = handed.elapsed().as_secs_f64();
                        break;
                    }
                }
            }
        });
        Self {
            send: Some(send),
            thread: Some(thread),
            stats,
        }
    }

    fn hand(&self, reclaim: HistoryReclaim<WrappedRocksDb<FlatHistoricalTable>>) {
        self.send
            .as_ref()
            .unwrap()
            .send((Instant::now(), reclaim))
            .unwrap();
    }

    /// The stats since the last call.
    fn take(&self) -> ReclaimStats {
        let mut stats = self.stats.lock();
        let taken = stats.clone();
        *stats = ReclaimStats {
            last_seconds: stats.last_seconds,
            ..Default::default()
        };
        taken
    }

    /// Waits for the reclamations handed over to end.
    fn finish(mut self) -> ReclaimStats {
        drop(self.send.take());
        self.thread.take().unwrap().join().unwrap();
        self.take()
    }
}

#[derive(Default)]
struct Window {
    epochs: u64,
    reads: u64,
    read_time: Duration,
    read_max: Duration,
    commit_time: Duration,
    commit_max: Duration,
    confirms: u64,
    confirm_time: Duration,
    confirm_max: Duration,
    snapshot_time: Duration,
    cleanup_time: Duration,
    gcs: u64,
    gc_time: Duration,
}

impl Window {
    fn print(&self, phase: &str, epoch: u64, dir: &Path, reclaimed: Option<ReclaimStats>) {
        let per = |d: Duration, n: u64| d.as_secs_f64() / n.max(1) as f64;
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        let (rss, hwm) = memory_mib();
        let reclaimed = reclaimed.map_or(String::new(), |r| {
            format!(
                " reclaims={} batches={} batch_ms={:.2} batch_max_ms={:.2} log_rows={} \
                 versions={} last_reclaim_s={:.2}",
                r.done,
                r.batches,
                per(r.batch_time, r.batches) * 1e3,
                ms(r.batch_max),
                r.log_rows,
                r.versions,
                r.last_seconds,
            )
        });
        println!(
            "{phase} epoch={epoch} read_us={:.2} read_max_ms={:.3} commit_ms={:.3} \
             commit_max_ms={:.3} confirms={} confirm_s={:.4} confirm_max_s={:.4} snapshot_s={:.4} \
             cleanup_s={:.4} gcs={} gc_s={:.3} rss_mib={rss} hwm_mib={hwm} disk_mib={}{reclaimed}",
            per(self.read_time, self.reads) * 1e6,
            ms(self.read_max),
            per(self.commit_time, self.epochs) * 1e3,
            ms(self.commit_max),
            self.confirms,
            per(self.confirm_time, self.confirms),
            self.confirm_max.as_secs_f64(),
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
/// (10000) confirmed heights is collected: the floor is raised (`gc_s`), and
/// the reclamation runs in another thread, while the epochs go on. Each
/// read, commit and confirmation is timed: the longest are printed.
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
    let reclaimer = (gc_every > 0).then(Reclaimer::new);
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
                    let one = Instant::now();
                    std::hint::black_box(reader.get(&parent, &k).unwrap());
                    window.read_max = window.read_max.max(one.elapsed());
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
            let elapsed = start.elapsed();
            window.confirm_time += elapsed;
            window.confirm_max = window.confirm_max.max(elapsed);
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
                let (_, reclaim) = store
                    .gc_history_deferring_reclaim(epoch - lag - gc_keep)
                    .unwrap();
                window.gc_time += start.elapsed();
                window.gcs += 1;
                reclaimer.as_ref().unwrap().hand(reclaim);
            }
        }
        if (epoch + 1) % report_every == 0 {
            let phase = if fill { "fill" } else { "steady" };
            let reclaimed = reclaimer.as_ref().map(Reclaimer::take);
            window.print(phase, epoch + 1, &dir, reclaimed);
            window = Window::default();
        }
    }
    if let Some(reclaimer) = reclaimer {
        let r = reclaimer.finish();
        println!(
            "reclaimed reclaims={} batches={} batch_max_ms={:.2} last_reclaim_s={:.2}",
            r.done,
            r.batches,
            r.batch_max.as_secs_f64() * 1e3,
            r.last_seconds
        );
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

/// Collections after an import: a state of `FLAT_KEYS` keys (100M) imported
/// in chunks of `FLAT_IMPORT_CHUNK` keys (100000) at height 1000; then
/// `FLAT_EPOCHS` epochs (3000) on it, each reading `FLAT_READS` keys (500) at
/// its parent, the checkout, and writing `FLAT_WRITES` keys (200); every 50
/// epochs, the commits more than 100 epochs old are confirmed. Every
/// `FLAT_GC_EVERY` epochs (500), the floor is raised to `FLAT_GC_KEEP` (1000)
/// heights below the confirmed ones, and the reclamation runs in another
/// thread while the epochs go on: the floor passes the import height at the
/// first collection. Prints a line every `FLAT_REPORT_EVERY` epochs (100),
/// with the longest read, commit, confirmation and batch of reclamation.
#[test]
#[ignore]
fn bench_import_gc() {
    let keys = env("FLAT_KEYS", 100_000_000);
    let chunk = env("FLAT_IMPORT_CHUNK", 100_000);
    let epochs = env("FLAT_EPOCHS", 3_000);
    let reads = env("FLAT_READS", 500);
    let writes = env("FLAT_WRITES", 200);
    let gc_every = env("FLAT_GC_EVERY", 500);
    let gc_keep = env("FLAT_GC_KEEP", 1_000);
    let report_every = env("FLAT_REPORT_EVERY", 100);
    let (lag, confirm_every, base_height) = (100, 50, 1000);
    let dir = bench_dir("import_gc");
    println!(
        "keys={keys} chunk={chunk} epochs={epochs} reads={reads} writes={writes} \
         gc_every={gc_every} gc_keep={gc_keep} lag={lag} confirm_every={confirm_every}"
    );
    let mut store = open(&dir);
    let mut rng = StdRng::seed_from_u64(3);

    let start = Instant::now();
    let import = store
        .begin_import(commit_id(base_height), base_height)
        .unwrap();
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
    let (rss, hwm) = memory_mib();
    println!(
        "import keys={keys} seconds={:.1} rss_mib={rss} hwm_mib={hwm} disk_mib={}",
        start.elapsed().as_secs_f64(),
        disk_mib(&dir)
    );

    let reclaimer = Reclaimer::new();
    let mut window = Window::default();
    for e in 0..epochs {
        let height = base_height + 1 + e;
        let parent = commit_id(height - 1);
        store.checkout_current(parent).ok();
        let reader = store.as_reader().unwrap();
        let start = Instant::now();
        for _ in 0..reads {
            let k = key(rng.gen_range(0..keys));
            let one = Instant::now();
            std::hint::black_box(reader.get(&parent, &k).unwrap());
            window.read_max = window.read_max.max(one.elapsed());
        }
        window.read_time += start.elapsed();
        window.reads += reads;
        drop(reader);

        let changes: Vec<_> = (0..writes)
            .map(|_| (key(rng.gen_range(0..keys)), value(&mut rng)))
            .collect();
        let start = Instant::now();
        store
            .commit(Some(parent), commit_id(height), changes)
            .unwrap();
        let elapsed = start.elapsed();
        window.commit_time += elapsed;
        window.commit_max = window.commit_max.max(elapsed);
        window.epochs += 1;

        if e % confirm_every == 0 && e >= lag {
            let start = Instant::now();
            let snapshot = store
                .confirm_deferring_snapshot(height - lag, commit_id(height))
                .unwrap();
            let elapsed = start.elapsed();
            window.confirm_time += elapsed;
            window.confirm_max = window.confirm_max.max(elapsed);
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
            if e % gc_every == 0 && e >= lag + gc_keep {
                let floor = height - lag - gc_keep;
                let start = Instant::now();
                let (applied, reclaim) = store.gc_history_deferring_reclaim(floor).unwrap();
                window.gc_time += start.elapsed();
                window.gcs += 1;
                println!("gc epoch={} floor={applied}", e + 1);
                reclaimer.hand(reclaim);
            }
        }
        if (e + 1) % report_every == 0 {
            window.print("epochs", e + 1, &dir, Some(reclaimer.take()));
            window = Window::default();
        }
    }
    let r = reclaimer.finish();
    let (rss, hwm) = memory_mib();
    println!(
        "end reclaims={} batches={} batch_max_ms={:.2} last_reclaim_s={:.2} rss_mib={rss} \
         hwm_mib={hwm} disk_mib={} floor={}",
        r.done,
        r.batches,
        r.batch_max.as_secs_f64() * 1e3,
        r.last_seconds,
        disk_mib(&dir),
        store.history_floor().unwrap(),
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
    let log = db
        .view::<super::tables::OverwriteLogTable>()
        .unwrap()
        .iter_from_start()
        .unwrap()
        .count();
    format!("index_rows={index} change_rows={changes} log_rows={log}")
}
