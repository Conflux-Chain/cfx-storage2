//! Truncating the history of a schema ([`super::truncate_history_from`]): the
//! tables afterwards are exactly those of a history built only up to the target
//! height, and stay so when the history goes on.

use std::{collections::HashMap, sync::Arc};

use nonempty::NonEmpty;
use rand_chacha::{
    rand_core::{RngCore, SeedableRng},
    ChaChaRng,
};

use super::{
    confirm_ids_to_history, confirm_maps_to_history, table_schema::VersionedKeyValueSchema,
    truncate_history_batch, truncate_history_from, truncate_ids_batch, truncate_ids_from,
    ChangeKey, HistoryChangeTable, HistoryIndicesTable, TruncateLimits,
};
use crate::middlewares::test_tables::TestHistoricalTable;
use crate::{
    backends::{DatabaseTrait, TableRead, WrappedInMemoryDb},
    middlewares::{CommitID, CommitIDSchema, HistoryNumberSchema},
};

#[derive(Clone, Copy, Debug)]
struct Schema;

impl VersionedKeyValueSchema for Schema {
    crate::middlewares::test_tables::test_schema_tables!();
    type Key = u64;
    type Value = u64;
}

type Db = WrappedInMemoryDb<TestHistoricalTable>;

/// The changes at `height`, the same on every call: key `k` is written every
/// `period(k)` heights (from every height to once in 997), so that index chains
/// get bitmaps, vectors and several records.
fn changes(height: u64, salt: u64) -> HashMap<u64, u64> {
    let mut out = HashMap::new();
    for k in 0..24u64 {
        let period = [1, 2, 3, 7, 13, 40, 97, 300, 997][(k % 9) as usize];
        if (height + k) % period == 0 {
            out.insert(k, height * 1000 + k + salt);
        }
    }
    let mut rng = ChaChaRng::seed_from_u64(height ^ salt);
    out.insert(100 + rng.next_u64() % 50, height + salt);
    out
}

fn commit_id(height: u64, salt: u64) -> CommitID {
    CommitID::from_low_u64_be(height * 7919 + salt + 1)
}

fn write(db: &Arc<Db>, heights: std::ops::Range<u64>, salt: u64) {
    for height in heights {
        let ws = Db::write_schema();
        confirm_ids_to_history::<_, Db>(
            db.clone(),
            height,
            &NonEmpty::new(commit_id(height, salt)),
            &ws,
        )
        .unwrap();
        confirm_maps_to_history::<Db, Schema>(
            db.clone(),
            height,
            NonEmpty::new(
                changes(height, salt)
                    .into_iter()
                    .map(|(k, v)| (k, Some(v)))
                    .collect(),
            ),
            &ws,
        )
        .unwrap();
        db.commit(ws).unwrap();
    }
}

#[allow(clippy::type_complexity)]
fn tables(db: &Arc<Db>) -> (Vec<String>, Vec<String>, Vec<String>, Vec<String>) {
    fn rows<T: crate::backends::TableSchema<TableName = TestHistoricalTable>>(
        db: &Arc<Db>,
    ) -> Vec<String> {
        db.view::<T>()
            .unwrap()
            .iter_from_start()
            .unwrap()
            .map(|item| {
                let (k, v) = item.unwrap();
                format!("{:?} {:?}", k.as_ref(), v.as_ref())
            })
            .collect()
    }
    (
        rows::<HistoryIndicesTable<Schema>>(db),
        rows::<HistoryChangeTable<Schema>>(db),
        rows::<CommitIDSchema<TestHistoricalTable>>(db),
        rows::<HistoryNumberSchema<TestHistoricalTable>>(db),
    )
}

#[test]
fn test_truncate_history_matches_a_shorter_history() {
    const TOP: u64 = 3000;
    for target in [0, 1, 2, 511, 512, 1234, 2995, TOP - 2] {
        let full = Arc::new(Db::empty());
        write(&full, 0..TOP, 0);
        let ws = Db::write_schema();
        truncate_history_from::<Db, Schema>(full.clone(), target + 1, 0, &ws).unwrap();
        let removed = truncate_ids_from::<_, Db>(full.clone(), target + 1, &ws).unwrap();
        full.commit(ws).unwrap();
        assert_eq!(
            removed,
            (target + 1..TOP)
                .map(|h| commit_id(h, 0))
                .collect::<Vec<_>>()
        );

        let short = Arc::new(Db::empty());
        write(&short, 0..target + 1, 0);
        assert_eq!(tables(&full), tables(&short), "target {target}");

        // Another fork on top.
        write(&full, target + 1..target + 400, 5);
        write(&short, target + 1..target + 400, 5);
        assert_eq!(tables(&full), tables(&short), "target {target}, then on");
    }
}

#[test]
fn test_truncate_the_whole_history() {
    let db = Arc::new(Db::empty());
    write(&db, 0..700, 0);
    let ws = Db::write_schema();
    truncate_history_from::<Db, Schema>(db.clone(), 0, 0, &ws).unwrap();
    assert_eq!(
        truncate_ids_from::<_, Db>(db.clone(), 0, &ws)
            .unwrap()
            .len(),
        700
    );
    db.commit(ws).unwrap();
    assert_eq!(tables(&db), tables(&Arc::new(Db::empty())));
}

#[test]
fn test_truncate_history_to_the_tip_changes_nothing() {
    let db = Arc::new(Db::empty());
    write(&db, 0..700, 0);
    let before = tables(&db);
    let ws = Db::write_schema();
    truncate_history_from::<Db, Schema>(db.clone(), 700, 0, &ws).unwrap();
    assert!(truncate_ids_from::<_, Db>(db.clone(), 700, &ws)
        .unwrap()
        .is_empty());
    db.commit(ws).unwrap();
    assert_eq!(tables(&db), before);
}

/// In batches of any size, also stopped after some of them and started again
/// from the first change: the same tables as in one batch.
#[test]
fn test_truncate_history_in_batches() {
    const TOP: u64 = 900;
    let limits = |rows, bytes| TruncateLimits { rows, bytes };
    for first in [0, 1, 512, 850] {
        let short = Arc::new(Db::empty());
        write(&short, 0..first, 0);
        for (limits, stop_after) in [
            (limits(1, usize::MAX), None),
            (limits(1, usize::MAX), Some(40)),
            (limits(7, usize::MAX), Some(1)),
            (limits(100, usize::MAX), None),
            (limits(usize::MAX, 1), Some(3)),
            (limits(0, 0), None),
        ] {
            let db = Arc::new(Db::empty());
            write(&db, 0..TOP, 0);
            let run = |stop_after: Option<usize>| {
                let mut batches = 0;
                let mut next = Some(ChangeKey::new(first, 0));
                while let Some(from) = next {
                    let ws = Db::write_schema();
                    next = truncate_history_batch::<Db, Schema>(&db, first, from, limits, &ws)
                        .unwrap();
                    db.commit(ws).unwrap();
                    batches += 1;
                    if stop_after == Some(batches) {
                        return batches;
                    }
                }
                batches
            };
            if stop_after.is_some() {
                run(stop_after);
            }
            let changes = tables(&db).1.len() - tables(&short).1.len();
            let batches = run(None);
            assert!(batches >= changes.div_ceil(limits.rows.max(1)));
            // Removing the whole history writes no index record again.
            assert!(batches > 1 || (first == 0 && limits.rows == usize::MAX));
            let mut next = Some(first);
            while let Some(from) = next {
                let ws = Db::write_schema();
                let (removed, then) = truncate_ids_batch::<_, Db>(&db, from, 9, &ws).unwrap();
                assert!(removed.len() <= 9);
                next = then;
                db.commit(ws).unwrap();
            }
            assert_eq!(tables(&db), tables(&short), "first {first}, {limits:?}");
        }
    }
}
