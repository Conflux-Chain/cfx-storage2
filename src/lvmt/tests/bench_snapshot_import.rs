//! The cost of importing the snapshot of a commit `N` (verification and
//! `finalize`), on the database `bench_snapshot_export` keeps. In three
//! processes, so that the receiver's memory is measured alone:
//!
//! ```text
//! BENCH_DIR=<kept db> BENCH_OUT=/some/dir BENCH_PHASE=export \
//!     cargo test -r --lib bench_snapshot_import -- --ignored --nocapture
//! # then BENCH_PHASE=import, then BENCH_PHASE=check
//! ```
//!
//! - `export`: the manifest and every chunk of the latest historical commit of
//!   `BENCH_DIR`, written to `BENCH_OUT/snapshot.bin`;
//! - `import`: imports that file into a new database `BENCH_OUT/receiver`,
//!   timing and sampling memory per stage;
//! - `check`: the state root of `N` on both sides, and the same commit on top of
//!   `N` gives the same state root (a dry run on the sender, which already has a
//!   child of `N`; written on the receiver).
//!
//! `BENCH_BUDGET` is `max_chunk_bytes` (262144).

use std::{
    io::{BufReader, BufWriter, Read, Write},
    time::Instant,
};

use super::bench_snapshot_export::{mb, rss, with_peak_rss};
use super::*;
use crate::lvmt::snapshot_sync::{Applied, ChunkId, Manifest};

type RocksLvmt = LvmtStorage<WrappedRocksDb<HistoricalTableName>, WrappedRocksDb<PendingTableName>>;

fn open(dir: &str, fresh: bool) -> RocksLvmt {
    let historical = format!("{dir}/historical");
    let pending = format!("{dir}/pending");
    if fresh {
        clear_dir_then_create(&historical);
        clear_dir_then_create(&pending);
    }
    RocksLvmt::new(
        Arc::new(WrappedRocksDb::open(&historical).unwrap()),
        Arc::new(WrappedRocksDb::open(&pending).unwrap()),
    )
    .unwrap()
}

fn write_record(out: &mut impl Write, bytes: &[u8]) {
    out.write_all(&(bytes.len() as u64).to_le_bytes()).unwrap();
    out.write_all(bytes).unwrap();
}

fn read_record(input: &mut impl Read) -> Option<Vec<u8>> {
    let mut len = [0u8; 8];
    input.read_exact(&mut len).ok()?;
    let mut bytes = vec![0u8; u64::from_le_bytes(len) as usize];
    input.read_exact(&mut bytes).unwrap();
    Some(bytes)
}

fn latest_historical(db: &RocksLvmt) -> CommitID {
    db.as_reader()
        .unwrap()
        .key_value_reader()
        .get_latest_historical_commit()
        .unwrap()
}

#[test]
#[ignore]
fn bench_snapshot_import() {
    let dir = std::env::var("BENCH_DIR").expect("set BENCH_DIR");
    let out = std::env::var("BENCH_OUT").expect("set BENCH_OUT");
    let phase = std::env::var("BENCH_PHASE").expect("set BENCH_PHASE");
    let budget = std::env::var("BENCH_BUDGET").map_or(256 * 1024, |v| v.parse().unwrap());
    let file = format!("{out}/snapshot.bin");
    eprintln!("phase {phase}, RSS at start {}", mb(rss()));

    match phase.as_str() {
        "export" => {
            std::fs::create_dir_all(&out).unwrap();
            let db = open(&dir, false);
            let n = latest_historical(&db);
            let reader = db.as_reader().unwrap();
            let t = Instant::now();
            let export = reader.prepare_snapshot(n, budget).unwrap();
            eprintln!("prepare_snapshot: {:.1} s", t.elapsed().as_secs_f64());
            let mut w = BufWriter::new(std::fs::File::create(&file).unwrap());
            let manifest = export.manifest_bytes(usize::MAX).unwrap();
            write_record(&mut w, &manifest);
            let t = Instant::now();
            let mut total = manifest.len() as u64;
            for id in export.manifest().chunk_id_bytes() {
                let chunk = export.load_chunk(&reader, &id, 2 * budget).unwrap();
                total += chunk.len() as u64;
                write_record(&mut w, &chunk);
            }
            w.flush().unwrap();
            eprintln!(
                "chunks loaded and written: {:.1} s, {}",
                t.elapsed().as_secs_f64(),
                mb(total)
            );
        }
        "import" => {
            let mut input = BufReader::new(std::fs::File::open(&file).unwrap());
            let manifest_bytes = read_record(&mut input).unwrap();
            let manifest = Manifest::from_bytes(&manifest_bytes).unwrap();
            let mut receiver = open(&format!("{out}/receiver"), true);
            eprintln!("receiver opened, RSS {}", mb(rss()));

            let start = Instant::now();
            let t = Instant::now();
            let mut session = receiver.begin_import(&manifest_bytes, &AMT).unwrap();
            eprintln!(
                "begin_import (manifest verified): {:.1} s, RSS {}",
                t.elapsed().as_secs_f64(),
                mb(rss())
            );

            let stage = |name: &str,
                         anchors: bool,
                         receiver: &RocksLvmt,
                         session: &mut _,
                         input: &mut _| {
                let t = Instant::now();
                let (count, peak) = with_peak_rss(|| {
                    let session: &mut crate::lvmt::ImportSession = session;
                    let mut count = 0;
                    let wanted = manifest
                        .chunks
                        .iter()
                        .filter(|id| matches!(id, ChunkId::Anchor { .. }) == anchors)
                        .count();
                    while count < wanted {
                        let chunk = read_record(input).unwrap();
                        assert_eq!(
                            session.apply_chunk(receiver, &chunk, &AMT).unwrap(),
                            Applied::Accepted
                        );
                        count += 1;
                    }
                    count
                });
                eprintln!(
                    "{name}: {count} chunks, {:.1} s; RSS peak {}, after {}",
                    t.elapsed().as_secs_f64(),
                    mb(peak),
                    mb(rss())
                );
            };
            // The file holds the chunks in manifest order: anchors, then data.
            stage("anchor chunks", true, &receiver, &mut session, &mut input);
            stage("data chunks", false, &receiver, &mut session, &mut input);
            assert!(read_record(&mut input).is_none());

            let t = Instant::now();
            let (n, peak) = with_peak_rss(|| session.finalize(&mut receiver).unwrap());
            eprintln!(
                "finalize: {:.1} s; RSS peak {}, after {}",
                t.elapsed().as_secs_f64(),
                mb(peak),
                mb(rss())
            );
            assert_eq!(n, manifest.header.commit_id);
            eprintln!("import total: {:.1} s", start.elapsed().as_secs_f64());
        }
        "check" => {
            let sender = open(&dir, false);
            let mut receiver = open(&format!("{out}/receiver"), false);
            let n = latest_historical(&receiver);
            assert_eq!(n, latest_historical(&sender));
            let root = |db: &RocksLvmt| db.as_reader().unwrap().get_state_root(n).unwrap();
            assert_eq!(root(&receiver), root(&sender));
            let id = CommitID::repeat_byte(0x5a);
            let changes = || {
                (0..1000u64).map(|i| {
                    let key = if i % 10 == 0 {
                        100_000_000 + i
                    } else {
                        i * 37_003
                    };
                    (u64_to_boxed_u8(key), Some(u64_to_boxed_u8(i)))
                })
            };
            // N already has a pending child on the sender: compute without writing.
            let on_sender = sender
                .as_reader()
                .unwrap()
                .commit_dry_run(Some(n), changes(), &AMT)
                .unwrap();
            let on_receiver = receiver
                .as_manager()
                .unwrap()
                .commit(Some(n), id, changes(), &AMT)
                .unwrap();
            assert_eq!(on_receiver, on_sender);
            eprintln!("state root of N and of a commit on top of N agree");
        }
        other => panic!("unknown BENCH_PHASE {other}"),
    }
}
