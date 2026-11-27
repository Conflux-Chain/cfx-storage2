//! The cost of an incremental snapshot: the items of `N` last written above the
//! receiver's historical tip `L`, against `L`'s height gap to `N`.
//!
//! Not run by default. Two benches:
//!
//! - `bench_snapshot_incremental_sender`: on the store built by
//!   `bench_snapshot_export_old_n` (`BENCH_DIR`, opened as is), `N` is the
//!   historical commit `BENCH_DEPTH` (default 2100) below the historical tip,
//!   and for every gap `g` of `BENCH_GAPS` (default `100,1000,5000`), `L` is
//!   the commit `g` below `N`: `prepare_snapshot_with_base` and serving every
//!   chunk are timed.
//! - `bench_snapshot_incremental_import`: builds a sender and, with the same
//!   commits, a receiver whose historical tip is `L` (`BENCH_DIR`, two stores),
//!   then for one gap (`BENCH_GAP`, default 1000) times the export, every
//!   `apply_chunk` and `finalize`, and checks the state root of `N` and of a
//!   commit on top on both sides. `BENCH_KEYS` (default 4_000_000) keys, then
//!   `BENCH_COMMITS` (default 3000) commits of `BENCH_WRITES` (1500) writes,
//!   10% of them new keys; `N` is the last commit but 10.
//!
//! ```text
//! BENCH_DIR=/cfx-storage2/__bench_export_old_n_40m \
//!     cargo test -r --lib bench_snapshot_incremental_sender -- --ignored --nocapture
//! BENCH_DIR=/cfx-storage2/__bench_incremental_4m \
//!     cargo test -r --lib bench_snapshot_incremental_import -- --ignored --nocapture
//! ```

use std::time::Instant;

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::*;
use crate::lvmt::{
    snapshot_sync::{Applied, ChunkId, Manifest, SnapshotChunk},
    storage::LvmtStoreReader,
};

type RocksLvmt = LvmtStorage<WrappedRocksDb<HistoricalTableName>, WrappedRocksDb<PendingTableName>>;

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

fn open(dir: &str, fresh: bool) -> RocksLvmt {
    let (historical, pending) = (format!("{dir}/historical"), format!("{dir}/pending"));
    if fresh {
        clear_dir_then_create(&historical);
        clear_dir_then_create(&pending);
    }
    LvmtStorage::new(
        Arc::new(WrappedRocksDb::open(&historical).unwrap()),
        Arc::new(WrappedRocksDb::open(&pending).unwrap()),
    )
    .unwrap()
}

const BUDGET: usize = 256 * 1024;

/// Times the export of `n` with base `l` and serving every chunk; returns the
/// manifest and chunks.
fn export(
    reader: &LvmtStoreReader<'_, '_, WrappedRocksDb<PendingTableName>>,
    n: CommitID,
    l: (CommitID, u64),
) -> (Vec<u8>, Vec<Vec<u8>>) {
    let t = Instant::now();
    let export = reader
        .prepare_snapshot_with_base(n, Some(l), BUDGET)
        .unwrap();
    let manifest: &Manifest = export.manifest();
    eprintln!(
        "  prepare_snapshot_with_base: {:.2} s; {} anchor commits, {} chunk ids",
        t.elapsed().as_secs_f64(),
        manifest.anchor_commits.len(),
        manifest.chunks.len()
    );
    let t = Instant::now();
    let (mut bytes, mut keys, mut amts) = (0u64, 0usize, 0usize);
    let mut chunks = vec![];
    for (id, id_bytes) in manifest.chunks.iter().zip(manifest.chunk_id_bytes()) {
        let chunk = export.load_chunk(reader, &id_bytes, 2 * BUDGET).unwrap();
        bytes += chunk.len() as u64;
        if let ChunkId::Data { .. } = id {
            if let SnapshotChunk::Data {
                flat_kv_pairs,
                amt_versions,
                ..
            } = SnapshotChunk::from_bytes(&chunk).unwrap()
            {
                keys += flat_kv_pairs.len();
                amts += amt_versions.len();
            }
        }
        chunks.push(chunk);
    }
    eprintln!(
        "  load every chunk: {:.2} s; {keys} keys, {amts} AMTs, {:.1} MB",
        t.elapsed().as_secs_f64(),
        bytes as f64 / 1e6
    );
    (export.manifest_bytes(usize::MAX).unwrap(), chunks)
}

#[test]
#[ignore]
fn bench_snapshot_incremental_sender() {
    let dir = std::env::var("BENCH_DIR").expect("set BENCH_DIR");
    let depth = env_or("BENCH_DEPTH", 2100);
    let gaps: Vec<usize> = std::env::var("BENCH_GAPS")
        .unwrap_or_else(|_| "100,1000,5000".into())
        .split(',')
        .map(|g| g.trim().parse().unwrap())
        .collect();
    let chain: Vec<CommitID> = std::fs::read(format!("{dir}/chain"))
        .unwrap()
        .chunks_exact(32)
        .map(CommitID::from_slice)
        .collect();
    let db = open(&dir, false);
    let reader = db.as_reader().unwrap();
    let (tip, tip_height) = reader.historical_tip().unwrap().unwrap();
    let tip_index = chain.iter().position(|c| *c == tip).unwrap();
    let n = chain[tip_index - depth];
    let n_height = reader.commit_height(n).unwrap();
    eprintln!("historical tip at height {tip_height}; N at height {n_height}");
    for gap in gaps {
        let l = chain[tip_index - depth - gap];
        eprintln!("\ngap {gap}: L at height {}", n_height - gap as u64);
        export(&reader, n, (l, n_height - gap as u64));
    }
}

/// The commits of the import bench, the same on every call: the load, then
/// `commits` commits of `writes` writes; calls `stop(i)` after commit `i`
/// (from 0, the load included) and stops when it returns `true`.
fn build(
    db: &mut RocksLvmt,
    keys: u64,
    commits: usize,
    writes: usize,
    mut stop: impl FnMut(&mut RocksLvmt, &[CommitID]) -> bool,
) -> Vec<CommitID> {
    let mut rng = get_rng_for_test();
    let mut previous = HashSet::new();
    let mut chain: Vec<CommitID> = vec![];
    let mut commit = |db: &mut RocksLvmt,
                      chain: &mut Vec<CommitID>,
                      changes: Vec<(Box<[u8]>, Option<Box<[u8]>>)>| {
        let id = gen_novel_commit_id(&mut rng, &mut previous);
        db.as_manager()
            .unwrap()
            .commit(chain.last().copied(), id, changes.into_iter(), &AMT)
            .unwrap();
        chain.push(id);
    };
    let mut next_key = 0u64;
    while next_key < keys {
        let end = (next_key + 50_000).min(keys);
        commit(
            db,
            &mut chain,
            (next_key..end)
                .map(|k| (u64_to_boxed_u8(k), Some(u64_to_boxed_u8(k))))
                .collect(),
        );
        next_key = end;
        if stop(db, &chain) {
            return chain;
        }
    }
    let mut value_rng = StdRng::seed_from_u64(7);
    for i in 0..commits {
        let changes = (0..writes)
            .map(|_| {
                let k = if value_rng.gen_range(0..100) < 10 {
                    next_key += 1;
                    next_key - 1
                } else {
                    value_rng.gen_range(0..next_key)
                };
                (u64_to_boxed_u8(k), Some(u64_to_boxed_u8(value_rng.gen())))
            })
            .collect();
        commit(db, &mut chain, changes);
        if (i + 1) % 100 == 0 {
            db.confirmed_pending_to_history_with_commit_id(chain[chain.len() - 10])
                .unwrap();
        }
        if stop(db, &chain) {
            return chain;
        }
    }
    chain
}

#[test]
#[ignore]
fn bench_snapshot_incremental_import() {
    let dir = std::env::var("BENCH_DIR").expect("set BENCH_DIR");
    let keys = env_or("BENCH_KEYS", 4_000_000) as u64;
    let commits = env_or("BENCH_COMMITS", 3000);
    let writes = env_or("BENCH_WRITES", 1500);
    let gap = env_or("BENCH_GAP", 1000);

    let t = Instant::now();
    let mut sender = open(&format!("{dir}/sender"), true);
    let chain = build(&mut sender, keys, commits, writes, |_, _| false);
    let n_index = chain.len() - 11;
    let n = chain[n_index];
    // N historical, as a stable checkpoint is.
    sender
        .confirmed_pending_to_history_with_commit_id(chain[chain.len() - 1])
        .unwrap();
    eprintln!(
        "sender: {} commits in {:.0} s",
        chain.len(),
        t.elapsed().as_secs_f64()
    );

    // The receiver: the same commits up to L + 1, confirmed so that L is its
    // historical tip.
    let t = Instant::now();
    let l_index = n_index - gap;
    let mut receiver = open(&format!("{dir}/receiver"), true);
    build(&mut receiver, keys, commits, writes, |db, chain| {
        if chain.len() == l_index + 2 {
            db.confirmed_pending_to_history_with_commit_id(chain[l_index + 1])
                .unwrap();
            true
        } else {
            false
        }
    });
    let l = (chain[l_index], l_index as u64);
    assert_eq!(
        receiver.as_reader().unwrap().historical_tip().unwrap(),
        Some(l)
    );
    eprintln!("receiver: up to L in {:.0} s", t.elapsed().as_secs_f64());

    eprintln!("\ngap {gap}: L at height {}, N at height {n_index}", l.1);
    let (manifest, chunks) = export(&sender.as_reader().unwrap(), n, l);

    let t = Instant::now();
    let mut session = receiver.begin_import(&manifest, &AMT).unwrap();
    let begin = t.elapsed().as_secs_f64();
    let t = Instant::now();
    for chunk in &chunks {
        assert_eq!(
            session.apply_chunk(&receiver, chunk, &AMT).unwrap(),
            Applied::Accepted
        );
    }
    let apply = t.elapsed().as_secs_f64();
    let t = Instant::now();
    session.finalize(&mut receiver).unwrap();
    eprintln!(
        "  import: begin {begin:.2} s, apply every chunk {apply:.2} s, finalize {:.2} s",
        t.elapsed().as_secs_f64()
    );

    let state_root = |db: &RocksLvmt, c| db.as_reader().unwrap().get_state_root(c).unwrap();
    assert_eq!(state_root(&receiver, n), state_root(&sender, n));
    let on_top = |db: &mut RocksLvmt| {
        db.as_manager()
            .unwrap()
            .commit(
                Some(n),
                CommitID::repeat_byte(0x55),
                (0..1500u64).map(|k| {
                    (
                        u64_to_boxed_u8(k * 2654435761 % keys),
                        Some(u64_to_boxed_u8(k)),
                    )
                }),
                &AMT,
            )
            .unwrap()
    };
    // The sender's N is not its tip: put the commit on top in a dry run.
    let expected = sender
        .as_reader()
        .unwrap()
        .commit_dry_run(
            Some(n),
            (0..1500u64).map(|k| {
                (
                    u64_to_boxed_u8(k * 2654435761 % keys),
                    Some(u64_to_boxed_u8(k)),
                )
            }),
            &AMT,
        )
        .unwrap();
    assert_eq!(on_top(&mut receiver), expected);
    eprintln!("  state roots of N and of a commit on top match");
}
