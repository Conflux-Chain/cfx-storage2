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

/// Process CPU time (user + system) so far, in seconds.
fn cpu_seconds() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The fields after the command name, which is in parentheses.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map_or("", |(_, rest)| rest)
        .split_whitespace()
        .collect();
    let ticks = |i: usize| fields.get(i).and_then(|f| f.parse::<f64>().ok()).unwrap_or(0.0);
    // utime and stime are fields 14 and 15 of the line, 12 and 13 here.
    (ticks(11) + ticks(12)) / 100.0
}

/// Lock waits of the execution: their total, longest and count over 1 ms.
#[derive(Default, Clone, Copy)]
struct Waits {
    total: Duration,
    max: Duration,
    over_1ms: u64,
}

impl Waits {
    fn add(&mut self, d: Duration) {
        self.total += d;
        self.max = self.max.max(d);
        self.over_1ms += (d > Duration::from_millis(1)) as u64;
    }
}

/// What the confirmations did.
#[derive(Default, Clone, Copy)]
struct ConfirmStats {
    confirms: u64,
    /// Inline or with the lock held: the whole confirmation.
    locked: Duration,
    locked_max: Duration,
    /// Split: preparing (read lock, its wait included), writing the history
    /// (no lock), finishing (write lock, its wait included), what is left
    /// (no lock).
    prepare: Duration,
    prepare_max: Duration,
    run: Duration,
    run_max: Duration,
    finish: Duration,
    finish_max: Duration,
    /// Split: finishing, the write lock held (its wait not included).
    finish_held_max: Duration,
    after: Duration,
}

impl ConfirmStats {
    fn merge(&mut self, o: &Self) {
        self.confirms += o.confirms;
        self.locked += o.locked;
        self.locked_max = self.locked_max.max(o.locked_max);
        self.prepare += o.prepare;
        self.prepare_max = self.prepare_max.max(o.prepare_max);
        self.run += o.run;
        self.run_max = self.run_max.max(o.run_max);
        self.finish += o.finish;
        self.finish_max = self.finish_max.max(o.finish_max);
        self.finish_held_max = self.finish_held_max.max(o.finish_held_max);
        self.after += o.after;
    }
}

type Shared = Arc<parking_lot::RwLock<Store>>;

/// One confirmation to `height` on `pivot`, as `mode` says; see
/// [`bench_confirm`].
fn confirm_once(store: &Shared, mode: u64, height: u64, pivot: CommitID, stats: &mut ConfirmStats) {
    stats.confirms += 1;
    if mode == 2 {
        return confirm_split(store, height, pivot, stats);
    }
    let start = Instant::now();
    let snapshot = store
        .write()
        .confirm_deferring_snapshot(height, pivot)
        .unwrap();
    let elapsed = start.elapsed();
    stats.locked += elapsed;
    stats.locked_max = stats.locked_max.max(elapsed);
    let start = Instant::now();
    if let Some(snapshot) = snapshot {
        snapshot.run().unwrap();
    }
    let cleanup = store.read().pending_cleanup().unwrap();
    if let Some(cleanup) = cleanup {
        cleanup.run().unwrap();
    }
    stats.after += start.elapsed();
}

fn confirm_split(store: &Shared, height: u64, pivot: CommitID, stats: &mut ConfirmStats) {
    let limits = super::ConfirmLimits {
        changes: env("FLAT_CONFIRM_BATCH", super::ConfirmLimits::default().changes as u64)
            as usize,
    };
    let timed = |total: &mut Duration, max: &mut Duration, start: Instant| {
        let elapsed = start.elapsed();
        *total += elapsed;
        *max = (*max).max(elapsed);
    };
    let start = Instant::now();
    let confirm = store.read().prepare_confirm(height, pivot).unwrap();
    timed(&mut stats.prepare, &mut stats.prepare_max, start);
    let Some(confirm) = confirm else { return };
    let mut confirm = confirm.with_limits(limits);
    let start = Instant::now();
    confirm.run().unwrap();
    timed(&mut stats.run, &mut stats.run_max, start);
    let start = Instant::now();
    let mut guard = store.write();
    let held = Instant::now();
    let after = guard.finish_confirm(confirm).unwrap();
    drop(guard);
    stats.finish_held_max = stats.finish_held_max.max(held.elapsed());
    timed(&mut stats.finish, &mut stats.finish_max, start);
    let start = Instant::now();
    after.run().unwrap();
    let cleanup = store.read().pending_cleanup().unwrap();
    if let Some(cleanup) = cleanup {
        cleanup.run().unwrap();
    }
    stats.after += start.elapsed();
}

/// The load of the host's layout bench: `FLAT_KEYS` keys (5M) written in
/// `FLAT_FILL_EPOCHS` epochs (2000), then `FLAT_STEADY_EPOCHS` epochs (8000)
/// each reading `FLAT_READS` keys (460) at its parent, the checkout, and
/// writing `FLAT_WRITES` keys (336), half of them among `FLAT_HOT_KEYS` keys
/// (10000). Every `FLAT_CONFIRM_EVERY` epochs (50) the commit `FLAT_LAG`
/// (100) epochs old may be confirmed: it is, if the pending root moves by
/// `FLAT_INTERVAL` (100) epochs at least.
///
/// `FLAT_CONFIRM_MODE`: 0, by the execution, holding the lock around the
/// store; 1, by a thread of its own, holding the lock; 2, by a thread of its
/// own in three parts, holding the lock only to prepare (shared) and to
/// finish (exclusive). The execution takes the lock shared to read, exclusive
/// to commit: the waits for it are timed. With `FLAT_EPOCH_SLEEP_US` above 0,
/// each epoch also sleeps that long without the lock, as the execution of its
/// transactions would. Prints a line every `FLAT_REPORT_EVERY` epochs (1000).
#[test]
#[ignore]
fn bench_confirm() {
    let keys = env("FLAT_KEYS", 5_000_000);
    let fill_epochs = env("FLAT_FILL_EPOCHS", 2_000);
    let steady_epochs = env("FLAT_STEADY_EPOCHS", 8_000);
    let reads = env("FLAT_READS", 460);
    let writes = env("FLAT_WRITES", 336);
    let hot = env("FLAT_HOT_KEYS", 10_000);
    let lag = env("FLAT_LAG", 100);
    let confirm_every = env("FLAT_CONFIRM_EVERY", 50);
    let interval = env("FLAT_INTERVAL", 100);
    let mode = env("FLAT_CONFIRM_MODE", 2);
    let sleep = Duration::from_micros(env("FLAT_EPOCH_SLEEP_US", 0));
    let report_every = env("FLAT_REPORT_EVERY", 1_000);
    let dir = bench_dir("confirm");
    println!(
        "keys={keys} fill_epochs={fill_epochs} steady_epochs={steady_epochs} reads={reads} \
         writes={writes} hot={hot} lag={lag} confirm_every={confirm_every} interval={interval} \
         mode={mode} epoch_sleep_us={}",
        sleep.as_micros()
    );
    let store: Shared = Arc::new(parking_lot::RwLock::new(open(&dir)));
    let stats = Arc::new(Mutex::new(ConfirmStats::default()));
    // The latest confirmation asked for, and whether the epochs are over.
    let asked = Arc::new((Mutex::new((None::<(u64, CommitID)>, false)), parking_lot::Condvar::new()));
    let confirmer = (mode > 0).then(|| {
        let (store, stats, asked) = (store.clone(), stats.clone(), asked.clone());
        thread::spawn(move || loop {
            let (target, done) = {
                let (lock, cvar) = &*asked;
                let mut asked = lock.lock();
                while asked.0.is_none() && !asked.1 {
                    cvar.wait(&mut asked);
                }
                (asked.0.take(), asked.1)
            };
            if let Some((height, pivot)) = target {
                let mut s = ConfirmStats::default();
                confirm_once(&store, mode, height, pivot, &mut s);
                stats.lock().merge(&s);
            } else if done {
                return;
            }
        })
    });

    let mut rng = StdRng::seed_from_u64(0);
    let mut written = 0u64;
    let (mut read_wait, mut commit_wait) = (Waits::default(), Waits::default());
    let (mut read_time, mut commit_time) = (Duration::ZERO, Duration::ZERO);
    let mut last_asked = 0;
    let per_fill_epoch = keys.div_ceil(fill_epochs.max(1));
    let (wall, cpu) = (Instant::now(), cpu_seconds());
    let mut window = (Instant::now(), cpu_seconds());
    for epoch in 0..fill_epochs + steady_epochs {
        let parent = epoch.checked_sub(1).map(commit_id);
        let fill = epoch < fill_epochs;
        if !sleep.is_zero() {
            thread::sleep(sleep);
        }
        if let Some(parent) = parent {
            let start = Instant::now();
            let s = store.read();
            read_wait.add(start.elapsed());
            let start = Instant::now();
            s.checkout_current(parent).unwrap();
            if !fill && written > 0 {
                let reader = s.as_reader().unwrap();
                for _ in 0..reads {
                    let k = key(rng.gen_range(0..written));
                    std::hint::black_box(reader.get(&parent, &k).unwrap());
                }
            }
            read_time += start.elapsed();
        }
        let changes: Vec<_> = if fill {
            let end = (written + per_fill_epoch).min(keys);
            let changes = (written..end).map(|i| (key(i), value(&mut rng))).collect();
            written = end;
            changes
        } else {
            (0..writes)
                .map(|i| {
                    let k = if i % 2 == 0 {
                        rng.gen_range(0..hot.min(written))
                    } else {
                        rng.gen_range(0..written)
                    };
                    (key(k), value(&mut rng))
                })
                .collect()
        };
        let start = Instant::now();
        let mut s = store.write();
        commit_wait.add(start.elapsed());
        let start = Instant::now();
        s.commit(parent, commit_id(epoch), changes).unwrap();
        drop(s);
        commit_time += start.elapsed();

        if epoch % confirm_every == 0 && epoch >= lag && epoch - lag >= last_asked + interval {
            last_asked = epoch - lag;
            let target = (epoch - lag, commit_id(epoch));
            if mode == 0 {
                let mut s = ConfirmStats::default();
                confirm_once(&store, mode, target.0, target.1, &mut s);
                stats.lock().merge(&s);
            } else {
                let (lock, cvar) = &*asked;
                lock.lock().0 = Some(target);
                cvar.notify_one();
            }
        }
        if (epoch + 1) % report_every == 0 {
            let s = *stats.lock();
            let (rss, hwm) = memory_mib();
            let ms = |d: Duration| d.as_secs_f64() * 1e3;
            println!(
                "{} epoch={} wall_s={:.1} cpu_s={:.1} read_ms={:.0} commit_ms={:.0} \
                 read_wait_ms={:.1} read_wait_max_ms={:.2} read_waits_over_1ms={} \
                 commit_wait_ms={:.1} commit_wait_max_ms={:.2} commit_waits_over_1ms={} \
                 confirms={} locked_ms={:.0} locked_max_ms={:.1} prepare_ms={:.1} \
                 prepare_max_ms={:.2} run_ms={:.0} run_max_ms={:.0} finish_ms={:.1} \
                 finish_max_ms={:.2} finish_held_max_ms={:.2} after_ms={:.0} root={} \
                 rss_mib={rss} hwm_mib={hwm}",
                if fill { "fill" } else { "steady" },
                epoch + 1,
                window.0.elapsed().as_secs_f64(),
                cpu_seconds() - window.1,
                ms(read_time),
                ms(commit_time),
                ms(read_wait.total),
                ms(read_wait.max),
                read_wait.over_1ms,
                ms(commit_wait.total),
                ms(commit_wait.max),
                commit_wait.over_1ms,
                s.confirms,
                ms(s.locked),
                ms(s.locked_max),
                ms(s.prepare),
                ms(s.prepare_max),
                ms(s.run),
                ms(s.run_max),
                ms(s.finish),
                ms(s.finish_max),
                ms(s.finish_held_max),
                ms(s.after),
                store.read().height_of_pending_root(),
            );
            window = (Instant::now(), cpu_seconds());
            read_wait = Waits::default();
            commit_wait = Waits::default();
            read_time = Duration::ZERO;
            commit_time = Duration::ZERO;
            *stats.lock() = ConfirmStats::default();
        }
    }
    let epochs_s = wall.elapsed().as_secs_f64();
    {
        let (lock, cvar) = &*asked;
        lock.lock().1 = true;
        cvar.notify_one();
    }
    if let Some(confirmer) = confirmer {
        confirmer.join().unwrap();
    }
    let (rss, hwm) = memory_mib();
    println!(
        "end epochs_s={epochs_s:.1} total_s={:.1} cpu_s={:.1} root={} rss_mib={rss} \
         hwm_mib={hwm} disk_mib={}",
        wall.elapsed().as_secs_f64(),
        cpu_seconds() - cpu,
        store.read().height_of_pending_root(),
        disk_mib(&dir),
    );
    drop(store);
    if env("FLAT_KEEP", 0) == 0 {
        clear_dir(dir.to_str().unwrap());
    }
}

/// The CPU time of the calling thread: `(total, user, system)` in seconds.
/// The total is in nanoseconds from the scheduler, user and system in clock
/// ticks (10 ms), good only over many reads.
fn thread_cpu() -> (f64, f64, f64) {
    let total = std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()
        .and_then(|s| s.split_whitespace().next().and_then(|n| n.parse::<u64>().ok()))
        .unwrap_or(0) as f64
        / 1e9;
    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap_or_default();
    // The fields after the command name, which is in parentheses.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map_or("", |(_, rest)| rest)
        .split_whitespace()
        .collect();
    let tick = |i: usize| fields.get(i).and_then(|f| f.parse::<u64>().ok()).unwrap_or(0) as f64 / 100.0;
    // utime and stime are fields 14 and 15 of the line, 12 and 13 after the name.
    (total, tick(11), tick(12))
}

/// The key of index `i` in the read benchmark: an account key (20 bytes)
/// below `accounts`, a storage key (52 bytes) above, both looking random.
fn host_key(i: u64, accounts: u64) -> Box<[u8]> {
    let len = if i < accounts { 20 } else { 52 };
    let mut out = vec![0u8; 56];
    for (j, chunk) in out.chunks_mut(8).enumerate() {
        chunk.copy_from_slice(&splitmix64(i.wrapping_mul(8).wrapping_add(j as u64)).to_be_bytes());
    }
    out.truncate(len);
    out.into_boxed_slice()
}

/// The reads the host sends to the store, on its load: `FLAT_KEYS` keys
/// (20M), the first `FLAT_ACCOUNTS` (4M) of 20 bytes, the others of 52,
/// values of `FLAT_VALUE_LEN` bytes (32), written in `FLAT_FILL_EPOCHS`
/// epochs (8000); then `FLAT_STEADY_EPOCHS` epochs (42000), each reading
/// `FLAT_READS` keys (288: the 62.5% of 460 reads that reach the store)
/// uniformly at its parent, the checkout, and writing `FLAT_WRITES` keys
/// (336), `FLAT_HOT_WRITES` of them (half) among the first `FLAT_HOT` (10000)
/// storage keys. Every `FLAT_CONFIRM_EVERY` epochs (1000), the commits more
/// than `FLAT_LAG` (1000) epochs old are confirmed. The databases are opened
/// with the host's memory: `FLAT_HIST_CACHE_MIB` / `FLAT_HIST_WB_MIB`
/// (384 / 384) and `FLAT_PEND_CACHE_MIB` / `FLAT_PEND_WB_MIB` (64 / 192).
///
/// Every `FLAT_REPORT_EVERY` epochs (1000) prints the CPU time of the reads
/// on the reading thread, per read, and its wall time; the steady totals at
/// the end. The RocksDB LOG of the historical db stays in the directory with
/// `FLAT_KEEP`.
#[test]
#[ignore]
fn bench_reads() {
    use super::FlatMemory;
    use crate::backends::impls::kvdb_rocksdb::RocksDbMemory;

    let keys = env("FLAT_KEYS", 20_000_000);
    let accounts = env("FLAT_ACCOUNTS", 4_000_000);
    let value_len = env("FLAT_VALUE_LEN", 32) as usize;
    let fill_epochs = env("FLAT_FILL_EPOCHS", 8_000);
    let steady_epochs = env("FLAT_STEADY_EPOCHS", 42_000);
    let reads = env("FLAT_READS", 288);
    let writes = env("FLAT_WRITES", 336);
    let hot_writes = env("FLAT_HOT_WRITES", writes / 2);
    let hot = env("FLAT_HOT", 10_000);
    let lag = env("FLAT_LAG", 1_000);
    let confirm_every = env("FLAT_CONFIRM_EVERY", 1_000);
    let report_every = env("FLAT_REPORT_EVERY", 1_000);
    let memory = FlatMemory {
        historical: RocksDbMemory {
            block_cache_mib: env("FLAT_HIST_CACHE_MIB", 384) as usize,
            write_buffer_mib: env("FLAT_HIST_WB_MIB", 384) as usize,
        },
        pending: RocksDbMemory {
            block_cache_mib: env("FLAT_PEND_CACHE_MIB", 64) as usize,
            write_buffer_mib: env("FLAT_PEND_WB_MIB", 192) as usize,
        },
    };
    let dir = bench_dir("reads");
    println!(
        "keys={keys} accounts={accounts} value_len={value_len} fill_epochs={fill_epochs} \
         steady_epochs={steady_epochs} reads={reads} writes={writes} hot_writes={hot_writes} \
         hot={hot} lag={lag} confirm_every={confirm_every} memory={memory:?}"
    );
    let (h, p) = (dir.join("historical"), dir.join("pending"));
    clear_dir_then_create(h.to_str().unwrap());
    clear_dir_then_create(p.to_str().unwrap());
    let mut store = Store::open_paths_with_memory(&h, &p, Some(memory)).unwrap();
    let mut rng = StdRng::seed_from_u64(0);
    let value = |rng: &mut StdRng| -> Option<Box<[u8]>> {
        Some((0..value_len).map(|_| rng.gen::<u8>()).collect())
    };
    let per_fill_epoch = keys.div_ceil(fill_epochs.max(1));
    let mut written = 0u64;
    // (reads, cpu, user, sys, wall) in the window and in the steady phase.
    let mut window = (0u64, 0f64, 0f64, 0f64, 0f64);
    let mut steady = window;
    let (mut commit_wall, mut confirm_wall) = (0f64, 0f64);
    let start_all = Instant::now();
    for epoch in 0..fill_epochs + steady_epochs {
        let parent = epoch.checked_sub(1).map(commit_id);
        let fill = epoch < fill_epochs;
        if let Some(parent) = parent {
            store.checkout_current(parent).unwrap();
            if !fill {
                let picks: Vec<_> = (0..reads)
                    .map(|_| host_key(rng.gen_range(0..keys), accounts))
                    .collect();
                let (c0, u0, s0) = thread_cpu();
                let start = Instant::now();
                for k in &picks {
                    std::hint::black_box(store.get(&parent, k).unwrap());
                }
                let wall = start.elapsed().as_secs_f64();
                let (c1, u1, s1) = thread_cpu();
                for w in [&mut window, &mut steady] {
                    w.0 += reads;
                    w.1 += c1 - c0;
                    w.2 += u1 - u0;
                    w.3 += s1 - s0;
                    w.4 += wall;
                }
            }
        }
        let changes: Vec<_> = if fill {
            let end = (written + per_fill_epoch).min(keys);
            let changes = (written..end)
                .map(|i| (host_key(i, accounts), value(&mut rng)))
                .collect();
            written = end;
            changes
        } else {
            (0..writes)
                .map(|j| {
                    let i = if j < hot_writes {
                        accounts + rng.gen_range(0..hot)
                    } else {
                        rng.gen_range(0..keys)
                    };
                    (host_key(i, accounts), value(&mut rng))
                })
                .collect()
        };
        let start = Instant::now();
        store.commit(parent, commit_id(epoch), changes).unwrap();
        if !fill {
            commit_wall += start.elapsed().as_secs_f64();
        }
        if epoch % confirm_every == 0 && epoch >= lag {
            let start = Instant::now();
            let snapshot = store
                .confirm_deferring_snapshot(epoch - lag, commit_id(epoch))
                .unwrap();
            if let Some(snapshot) = snapshot {
                snapshot.run().unwrap();
            }
            if let Some(cleanup) = store.pending_cleanup().unwrap() {
                cleanup.run().unwrap();
            }
            if !fill {
                confirm_wall += start.elapsed().as_secs_f64();
            }
        }
        if (epoch + 1) % report_every == 0 {
            let phase = if fill { "fill" } else { "steady" };
            let n = window.0.max(1) as f64;
            let (rss, hwm) = memory_mib();
            println!(
                "{phase} epoch={} t_s={:.0} read_cpu_us={:.2} read_user_us={:.2} \
                 read_sys_us={:.2} read_wall_us={:.2} rss_mib={rss} hwm_mib={hwm} disk_mib={}",
                epoch + 1,
                start_all.elapsed().as_secs_f64(),
                window.1 / n * 1e6,
                window.2 / n * 1e6,
                window.3 / n * 1e6,
                window.4 / n * 1e6,
                disk_mib(&dir),
            );
            window = (0, 0.0, 0.0, 0.0, 0.0);
        }
    }
    let n = steady.0.max(1) as f64;
    println!(
        "total reads={} read_cpu_s={:.1} read_user_s={:.1} read_sys_s={:.1} read_wall_s={:.1} \
         read_cpu_us={:.2} commit_wall_s={:.1} confirm_wall_s={:.1}",
        steady.0,
        steady.1,
        steady.2,
        steady.3,
        steady.4,
        steady.1 / n * 1e6,
        commit_wall,
        confirm_wall,
    );
    drop(store);
    if env("FLAT_KEEP", 0) == 0 {
        clear_dir(dir.to_str().unwrap());
    }
}

/// The CPU time of a read on each layer of the store, its blocks all in the
/// block cache: `FLAT_KEYS` keys (2M, a fifth of them accounts) of
/// `FLAT_VALUE_LEN` bytes (32), confirmed to history in 200 commits, one
/// pending commit above. Reads `FLAT_READS` (2M) random keys per layer, twice:
/// the store (a reader made per read), one reader, one reader at the
/// historical tip, the index table, RocksDB.
#[test]
#[ignore]
fn bench_read_layers() {
    use super::FlatMemory;
    use crate::{
        backends::{impls::kvdb_rocksdb::RocksDbMemory, serde::Encode, DatabaseTrait, TableRead},
        middlewares::{table_schema::HistoryIndicesTable, HistoryIndexKey},
    };
    let keys = env("FLAT_KEYS", 2_000_000);
    let accounts = keys / 5;
    let value_len = env("FLAT_VALUE_LEN", 32) as usize;
    let reads = env("FLAT_READS", 2_000_000);
    let memory = FlatMemory {
        historical: RocksDbMemory {
            block_cache_mib: env("FLAT_HIST_CACHE_MIB", 4096) as usize,
            write_buffer_mib: 384,
        },
        pending: RocksDbMemory { block_cache_mib: 64, write_buffer_mib: 192 },
    };
    let dir = bench_dir("read_layers");
    let (h, p) = (dir.join("historical"), dir.join("pending"));
    clear_dir_then_create(h.to_str().unwrap());
    clear_dir_then_create(p.to_str().unwrap());
    let mut store = Store::open_paths_with_memory(&h, &p, Some(memory)).unwrap();
    let mut rng = StdRng::seed_from_u64(0);
    let epochs = 200u64;
    let per = keys.div_ceil(epochs);
    for epoch in 0..epochs {
        let changes: Vec<_> = (epoch * per..((epoch + 1) * per).min(keys))
            .map(|i| {
                let v: Box<[u8]> = (0..value_len).map(|_| rng.gen::<u8>()).collect();
                (host_key(i, accounts), Some(v))
            })
            .collect();
        store
            .commit(epoch.checked_sub(1).map(commit_id), commit_id(epoch), changes)
            .unwrap();
    }
    store.commit(Some(commit_id(epochs - 1)), commit_id(epochs), vec![]).unwrap();
    store.confirm(epochs - 1, commit_id(epochs)).unwrap();
    let parent = commit_id(epochs);
    let tip = commit_id(epochs - 1);
    store.checkout_current(parent).unwrap();
    let picks: Vec<_> = (0..reads)
        .map(|_| host_key(rng.gen_range(0..keys), accounts))
        .collect();
    let index = store
        .historical_db
        .view::<HistoryIndicesTable<super::tables::FlatKeyValues>>()
        .unwrap();
    let encoded: Vec<Vec<u8>> = picks
        .iter()
        .map(|k| HistoryIndexKey::latest_of(k.clone()).encode().into_owned())
        .collect();
    let col = u32::from(FlatHistoricalTable::HistoryIndex);
    for pass in 0..2 {
        let mut layer = |name: &str, f: &mut dyn FnMut(usize)| {
            let (c0, _, _) = thread_cpu();
            for i in 0..picks.len() {
                f(i);
            }
            let (c1, _, _) = thread_cpu();
            println!("pass={pass} layer={name} cpu_us={:.3}", (c1 - c0) / picks.len() as f64 * 1e6);
        };
        layer("store_get", &mut |i| {
            std::hint::black_box(store.get(&parent, &picks[i]).unwrap());
        });
        let reader = store.as_reader().unwrap();
        layer("reader_get", &mut |i| {
            std::hint::black_box(reader.get(&parent, &picks[i]).unwrap());
        });
        layer("reader_get_tip", &mut |i| {
            std::hint::black_box(reader.get(&tip, &picks[i]).unwrap());
        });
        layer("index_get", &mut |i| {
            std::hint::black_box(
                index.get(&HistoryIndexKey::latest_of(picks[i].clone())).unwrap(),
            );
        });
        layer("rocksdb_get", &mut |i| {
            std::hint::black_box(store.historical_db.raw_get(col, &encoded[i]));
        });
        layer("encode_only", &mut |i| {
            std::hint::black_box(HistoryIndexKey::latest_of(picks[i].clone()).encode());
        });
    }
    drop(index);
    drop(store);
    clear_dir(dir.to_str().unwrap());
}
