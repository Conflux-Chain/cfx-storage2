//! Commits while an export is prepared through a [`crate::HistoricalReader`]:
//! the time of each commit (and confirmation) with no export, then while one
//! is prepared, and the time of the preparation with commits going on and
//! (optionally) without.
//!
//! Runs on a database built by `bench_snapshot_export_old_n` (its `historical`
//! and `pending` directories under `BENCH_DIR`), which it changes: commits are
//! added on top of its highest commit, like the ones it was built with
//! (`BENCH_WRITES` (1500) writes, `BENCH_NEW_PERCENT` (10) of them new keys;
//! every 100 commits, the one 10 below the head is confirmed), one every
//! `BENCH_INTERVAL_MS` (500) ms, or right after the previous one if it took
//! longer. Not run by default:
//!
//! ```text
//! BENCH_DIR=/some/dir BENCH_DEPTH=2100 BENCH_BASELINE_COMMITS=600 \
//!     cargo test -r --lib bench_export_alongside_commits -- --ignored --nocapture
//! ```
//!
//! `N` is the historical commit `BENCH_DEPTH` below the historical tip, the
//! export is a full one with chunks of `BENCH_BUDGET` (256 KiB) bytes; set
//! `BENCH_PREP_ALONE` to prepare it once more after, with no commits.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::*;

type RocksStorage =
    LvmtStorage<WrappedRocksDb<HistoricalTableName>, WrappedRocksDb<PendingTableName>>;

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// Commits like the ones the database was built with, on top of its head.
struct Writer {
    rng: StdRng,
    ids: StdRng,
    writes: usize,
    new_percent: usize,
    /// Below every key the build wrote: the keys it loaded are `0..40_000_000`.
    updated_keys: u64,
    next_new_key: u64,
    chain: Vec<CommitID>,
    since_confirm: usize,
}

/// The time of one commit and, if one was made after it, of the confirmation.
struct Step {
    commit: Duration,
    confirm: Option<Duration>,
}

impl Writer {
    fn step(&mut self, db: &mut RocksStorage) -> Step {
        let changes: Vec<_> = (0..self.writes)
            .map(|_| {
                let k = if self.rng.gen_range(0..100) < self.new_percent {
                    self.next_new_key += 1;
                    self.next_new_key
                } else {
                    self.rng.gen_range(0..self.updated_keys)
                };
                (u64_to_boxed_u8(k), Some(u64_to_boxed_u8(self.rng.gen())))
            })
            .collect();
        let id = CommitID::from(self.ids.gen::<[u8; 32]>());
        let start = Instant::now();
        db.as_manager()
            .unwrap()
            .commit(self.chain.last().copied(), id, changes.into_iter(), &AMT)
            .unwrap();
        let commit = start.elapsed();
        self.chain.push(id);
        self.since_confirm += 1;
        let confirm = (self.since_confirm == 100).then(|| {
            self.since_confirm = 0;
            let start = Instant::now();
            db.confirmed_pending_to_history_with_commit_id(self.chain[self.chain.len() - 10])
                .unwrap();
            start.elapsed()
        });
        Step { commit, confirm }
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

fn summary(name: &str, mut times: Vec<Duration>) {
    if times.is_empty() {
        eprintln!("  {name}: none");
        return;
    }
    times.sort();
    let at = |q: f64| times[((times.len() - 1) as f64 * q).round() as usize];
    let mean = times.iter().sum::<Duration>() / times.len() as u32;
    eprintln!(
        "  {name}: {} of them; mean {:.1} ms, p50 {:.1} ms, p99 {:.1} ms, max {:.1} ms",
        times.len(),
        ms(mean),
        ms(at(0.5)),
        ms(at(0.99)),
        ms(*times.last().unwrap())
    );
}

/// Steps one every `interval` until `stop` (or for `count` steps).
fn run(
    db: &mut RocksStorage,
    writer: &mut Writer,
    interval: Duration,
    count: Option<usize>,
    stop: &AtomicBool,
) -> Vec<Step> {
    let mut steps = vec![];
    let mut next = Instant::now();
    while count.map_or(!stop.load(Ordering::Relaxed), |c| steps.len() < c) {
        steps.push(writer.step(db));
        next += interval;
        let now = Instant::now();
        if next > now {
            std::thread::sleep(next - now);
        } else {
            next = now;
        }
    }
    steps
}

fn report(name: &str, steps: Vec<Step>, interval: Duration) {
    eprintln!("{name}:");
    let late = steps
        .iter()
        .filter(|s| s.commit + s.confirm.unwrap_or_default() > interval)
        .count();
    summary("commit", steps.iter().map(|s| s.commit).collect());
    summary(
        "confirmation",
        steps.iter().filter_map(|s| s.confirm).collect(),
    );
    eprintln!("  steps longer than the interval: {late}");
}

#[test]
#[ignore]
fn bench_export_alongside_commits() {
    let dir = std::env::var("BENCH_DIR").expect("set BENCH_DIR");
    let depth = env_or("BENCH_DEPTH", 2100) as u64;
    let baseline = env_or("BENCH_BASELINE_COMMITS", 600);
    let budget = env_or("BENCH_BUDGET", 256 * 1024);
    let interval = Duration::from_millis(env_or("BENCH_INTERVAL_MS", 500) as u64);
    let prep_alone = std::env::var("BENCH_PREP_ALONE").is_ok();

    let open_start = Instant::now();
    let mut db = RocksStorage::new(
        Arc::new(WrappedRocksDb::open(format!("{dir}/historical")).unwrap()),
        Arc::new(WrappedRocksDb::open(format!("{dir}/pending")).unwrap()),
    )
    .unwrap();
    let (tip, tip_height, head, n, n_height) = {
        let reader = db.as_reader().unwrap();
        let (tip, tip_height) = reader.historical_tip().unwrap().expect("a historical tip");
        let head = db
            .key_value_cache
            .pending_commit_ids()
            .into_iter()
            .map(|c| (reader.commit_height(c).unwrap(), c))
            .max()
            .map_or(tip, |(_, c)| c);
        let n_height = tip_height - depth;
        let n = reader
            .key_value_reader()
            .get_ancestor_at_height(&tip, n_height)
            .unwrap();
        (tip, tip_height, head, n, n_height)
    };
    eprintln!(
        "opened in {:.1} s; historical tip {tip:?} at {tip_height}; N at {n_height}; budget {budget}; one commit every {} ms",
        open_start.elapsed().as_secs_f64(),
        interval.as_millis()
    );

    let mut writer = Writer {
        rng: StdRng::seed_from_u64(11),
        ids: StdRng::seed_from_u64(0x5eed_c0ff_ee00),
        writes: env_or("BENCH_WRITES", 1500),
        new_percent: env_or("BENCH_NEW_PERCENT", 10),
        updated_keys: 40_000_000,
        next_new_key: 1 << 40,
        chain: vec![head],
        since_confirm: 0,
    };
    let never = AtomicBool::new(false);

    let steps = run(&mut db, &mut writer, interval, Some(baseline), &never);
    report("no export", steps, interval);

    let _pin = db.pin_export(n_height);
    let reader = db.historical_reader();
    let done = AtomicBool::new(false);
    let (prep_time, steps) = std::thread::scope(|scope| {
        let preparing = scope.spawn(|| {
            let start = Instant::now();
            let export = reader.prepare_snapshot(n, budget).unwrap();
            done.store(true, Ordering::Relaxed);
            (start.elapsed(), export.manifest().chunks.len())
        });
        let steps = run(&mut db, &mut writer, interval, None, &done);
        (preparing.join().unwrap(), steps)
    });
    eprintln!(
        "\nexport prepared in {:.1} s ({} chunk ids), with commits going on",
        prep_time.0.as_secs_f64(),
        prep_time.1
    );
    report("while the export is prepared", steps, interval);

    if prep_alone {
        let start = Instant::now();
        let export = reader.prepare_snapshot(n, budget).unwrap();
        eprintln!(
            "\nexport prepared again in {:.1} s ({} chunk ids), with no commits",
            start.elapsed().as_secs_f64(),
            export.manifest().chunks.len()
        );
    }
    eprintln!("\n{} commits added", writer.chain.len() - 1);
}
