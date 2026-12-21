//! The memory of RocksDB with the block cache and the write buffers set when
//! the store is opened, see [`FlatStorage::open_paths_with_memory`].

use std::path::Path;

use rand::{rngs::StdRng, Rng, SeedableRng};

use super::{
    CommitID, ConfirmLimits, FlatHistoricalTable, FlatMemory, FlatPendingTable, FlatStorage,
    RocksDbMemory, RocksDbMemoryUsage,
};
use crate::{
    backends::impls::kvdb_rocksdb::WrappedRocksDb,
    middlewares::{clear_dir, clear_dir_then_create},
};

type Store = FlatStorage<WrappedRocksDb<FlatHistoricalTable>, WrappedRocksDb<FlatPendingTable>>;

const MIB: u64 = 1 << 20;

fn open(dir: &Path, memory: Option<FlatMemory>) -> Store {
    let (h, p) = (dir.join("historical"), dir.join("pending"));
    clear_dir_then_create(h.to_str().unwrap());
    clear_dir_then_create(p.to_str().unwrap());
    Store::open_paths_with_memory(&h, &p, memory).unwrap()
}

fn key(i: u64) -> Box<[u8]> {
    let mut out = [0u8; 32];
    out[..8].copy_from_slice(&i.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
    out[8..16].copy_from_slice(&i.to_be_bytes());
    Box::new(out)
}

fn commit_id(epoch: u64) -> CommitID {
    CommitID::from_low_u64_be(epoch + 1)
}

fn usage(store: &Store) -> (RocksDbMemoryUsage, RocksDbMemoryUsage) {
    (
        store.historical_db.memory_usage(),
        store.pending_db.memory_usage(),
    )
}

/// The options RocksDB logs for each column family of a database, in order.
fn column_options(db_path: &Path) -> Vec<String> {
    let log = std::fs::read_to_string(db_path.join("LOG")).unwrap();
    log.split("--------------- Options for column family [")
        .skip(1)
        .map(str::to_string)
        .collect()
}

fn option(options: &str, name: &str) -> u64 {
    let start = options.find(name).unwrap_or_else(|| panic!("{name}")) + name.len();
    options[start..]
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

/// Without a memory, the block cache is a third of the memory budgets and
/// each column has six write buffers of a quarter of its budget.
#[test]
fn test_default_memory() {
    let dir = Path::new("__test_flat_default_memory");
    let store = open(dir, None);
    drop(store);
    // The default column family first, then the tables in order.
    let historical = column_options(&dir.join("historical"));
    let pending = column_options(&dir.join("pending"));
    assert_eq!(historical.len(), 1 + 8);
    assert_eq!(pending.len(), 1 + 2);
    let historical_budgets = [2048, 2048, 2048, 2048, 8, 8, 256, 8];
    for (options, budget) in historical[1..].iter().zip(historical_budgets) {
        assert_eq!(option(options, "capacity :"), (8472 * MIB) / 3);
        assert_eq!(
            option(options, "Options.write_buffer_size:"),
            budget * MIB / 4
        );
        assert_eq!(option(options, "Options.max_write_buffer_number:"), 6);
        assert_eq!(
            option(options, "Options.min_write_buffer_number_to_merge:"),
            2
        );
        assert_eq!(
            option(options, "Options.max_bytes_for_level_base:"),
            budget * MIB
        );
    }
    for options in &pending[1..] {
        assert_eq!(option(options, "capacity :"), (2048 * MIB) / 3);
        assert_eq!(option(options, "Options.write_buffer_size:"), 256 * MIB);
        assert_eq!(option(options, "Options.max_write_buffer_number:"), 6);
    }
    let log = std::fs::read_to_string(dir.join("historical").join("LOG")).unwrap();
    assert_eq!(option(&log, "Options.db_write_buffer_size:"), 0);
    clear_dir(dir.to_str().unwrap());
}

/// Commits, reads and confirmations in batches of at most 1000 changes, the
/// block cache and the write buffers 64 MiB in all: RocksDB takes no more
/// for them in each database.
#[test]
fn test_memory_within_budget() {
    let memory = FlatMemory {
        historical: RocksDbMemory {
            block_cache_mib: 16,
            write_buffer_mib: 32,
        },
        pending: RocksDbMemory {
            block_cache_mib: 4,
            write_buffer_mib: 12,
        },
    };
    let total = 64 * MIB;
    let dir = Path::new("__test_flat_memory_within_budget");
    let mut store = open(dir, Some(memory));
    let options = column_options(&dir.join("historical"));
    assert_eq!(option(&options[1], "capacity :"), 16 * MIB);
    assert_eq!(option(&options[1], "Options.max_write_buffer_number:"), 3);

    const KEYS: u64 = 400_000;
    const CHANGES: u64 = 1_000;
    const EPOCHS: u64 = 1_500;
    const LAG: u64 = 10;
    const READS: u64 = 300;
    let limits = ConfirmLimits {
        changes: CHANGES as usize,
    };
    let mut rng = StdRng::seed_from_u64(0);
    let mut written = 0;
    let mut max_total = 0;
    let (mut max_cache, mut max_memtables) = (0, 0);
    for epoch in 0..EPOCHS {
        let parent = epoch.checked_sub(1).map(commit_id);
        if let Some(parent) = parent {
            store.checkout_current(parent).unwrap();
            let reader = store.as_reader().unwrap();
            for _ in 0..READS.min(written) {
                let k = key(rng.gen_range(0..written));
                assert!(reader.get(&parent, &k).unwrap().is_some());
            }
        }
        let changes: Vec<_> = (0..CHANGES)
            .map(|_| {
                let i = if written < KEYS {
                    written += 1;
                    written - 1
                } else {
                    rng.gen_range(0..KEYS)
                };
                let mut value = vec![0u8; 64];
                rng.fill(&mut value[..]);
                (key(i), Some(value.into_boxed_slice()))
            })
            .collect();
        store.commit(parent, commit_id(epoch), changes).unwrap();
        if epoch % 5 == 0 && epoch >= LAG {
            if let Some(confirm) = store
                .prepare_confirm(epoch - LAG, commit_id(epoch))
                .unwrap()
            {
                let mut confirm = confirm.with_limits(limits);
                confirm.run().unwrap();
                store.finish_confirm(confirm).unwrap().run().unwrap();
            }
            if let Some(cleanup) = store.pending_cleanup().unwrap() {
                cleanup.run().unwrap();
            }
        }
        let (h, p) = usage(&store);
        let cache = h.block_cache_bytes + p.block_cache_bytes;
        let memtables = h.memtable_bytes + p.memtable_bytes;
        max_cache = max_cache.max(cache);
        max_memtables = max_memtables.max(memtables);
        max_total = max_total.max(cache + memtables);
        let within = |used: RocksDbMemoryUsage, memory: RocksDbMemory| {
            used.block_cache_bytes <= memory.block_cache_mib as u64 * MIB
                && used.memtable_bytes <= memory.write_buffer_mib as u64 * MIB
        };
        assert!(
            within(h, memory.historical) && within(p, memory.pending),
            "epoch {epoch}: historical {h:?}, pending {p:?}"
        );
        assert!(cache + memtables <= total);
    }
    println!(
        "max: block cache {:.1} MiB, memtables {:.1} MiB, both {:.1} MiB",
        max_cache as f64 / MIB as f64,
        max_memtables as f64 / MIB as f64,
        max_total as f64 / MIB as f64,
    );
    // The reads fill the block cache.
    assert!(max_cache > 16 * MIB, "{max_cache}");
    drop(store);
    clear_dir(dir.to_str().unwrap());
}
