//! The snapshot sync of an LVMT commit (`lvmt::snapshot_export`,
//! `lvmt::snapshot_sync`): export a pending or historical commit from one store,
//! check that the chunks carry every item of the commit with everything its
//! anchor needs, import them in another store (which then holds the same state
//! and goes on with the same state roots), refuse every kind of tampering, and
//! the errors on the way.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use rand_chacha::ChaChaRng;

use crate::lvmt::table_name::{HistoricalTableName, PendingTableName};
use crate::lvmt::LvmtError;
use crate::{
    backends::WrappedInMemoryDb,
    lvmt::{
        auth_changes::{amt_change_hash, key_value_hash},
        mmr::{bag_peaks, MmrProof},
        snapshot_sync::{Applied, ChunkId, Manifest, ManifestHeader, SnapshotChunk},
        types::{key_digest, AmtId, AuthChangeKey, AuthChangeNode},
    },
    lvmt::{Result, SnapshotSyncError},
    middlewares::{get_rng_for_test, CommitID},
    StorageError,
};

use super::{gen_novel_commit_id, u64_to_boxed_u8, LvmtStorage, AMT};

type Db = LvmtStorage<WrappedInMemoryDb<HistoricalTableName>, WrappedInMemoryDb<PendingTableName>>;

const MAX_CHUNK: usize = 1 << 20;
const MAX_MANIFEST: usize = 1 << 22;

fn new_db() -> Db {
    Db::new(
        Arc::new(WrappedInMemoryDb::empty()),
        Arc::new(WrappedInMemoryDb::empty()),
    )
    .unwrap()
}

struct Chain {
    rng: ChaChaRng,
    previous: HashSet<CommitID>,
    next: u64,
}

impl Chain {
    fn new() -> Self {
        Self {
            rng: get_rng_for_test(),
            previous: HashSet::new(),
            next: 0,
        }
    }

    fn commit_changes(
        &mut self,
        db: &mut Db,
        parent: Option<CommitID>,
        changes: Vec<(Box<[u8]>, Option<Box<[u8]>>)>,
    ) -> CommitID {
        let id = gen_novel_commit_id(&mut self.rng, &mut self.previous);
        db.as_manager()
            .unwrap()
            .commit(parent, id, changes.into_iter(), &AMT)
            .unwrap();
        id
    }

    /// A commit on `parent` writing 5 new keys, overwriting one key of the
    /// previous commit and deleting one key of the commit before.
    fn commit(&mut self, db: &mut Db, parent: Option<CommitID>) -> CommitID {
        self.next += 1;
        let n = self.next;
        let mut changes: Vec<_> = (0..5)
            .map(|i| (u64_to_boxed_u8(n * 10 + i), Some(u64_to_boxed_u8(i))))
            .collect();
        if n > 1 {
            changes.push((u64_to_boxed_u8((n - 1) * 10), Some(u64_to_boxed_u8(n))));
        }
        if n > 2 {
            changes.push((u64_to_boxed_u8((n - 2) * 10 + 1), None));
        }
        self.commit_changes(db, parent, changes)
    }

    fn chain(&mut self, db: &mut Db, parent: Option<CommitID>, n: usize) -> Vec<CommitID> {
        let mut out: Vec<CommitID> = vec![];
        for _ in 0..n {
            let p = out.last().copied().or(parent);
            out.push(self.commit(db, p));
        }
        out
    }
}

fn sync_err<T>(result: Result<T>) -> SnapshotSyncError {
    match result {
        Err(LvmtError::SnapshotSync(e)) => e,
        Err(e) => panic!("not a snapshot sync error: {e:?}"),
        Ok(_) => panic!("expected an error"),
    }
}

/// The manifest and every chunk of the snapshot of `n`, chunks of at most
/// `budget` bytes, checked by [`check_snapshot`].
fn export_with(sender: &Db, n: CommitID, budget: usize) -> (Vec<u8>, Vec<Vec<u8>>) {
    let reader = sender.as_reader().unwrap();
    let export = reader.prepare_snapshot(n, budget).unwrap();
    let manifest_bytes = export.manifest_bytes(MAX_MANIFEST).unwrap();
    let manifest = Manifest::from_bytes(&manifest_bytes).unwrap();
    assert_eq!(manifest.to_bytes(), manifest_bytes);
    assert_eq!(&manifest, export.manifest());
    assert_eq!(export.header(), manifest.header);
    let chunks: Vec<_> = manifest
        .chunk_id_bytes()
        .iter()
        .map(|id| {
            let chunk = export.load_chunk(&reader, id, 2 * budget).unwrap();
            assert!(chunk.len() <= budget, "{} > {budget}", chunk.len());
            assert_eq!(
                &SnapshotChunk::from_bytes(&chunk).unwrap().id().to_bytes(),
                id
            );
            chunk
        })
        .collect();
    check_snapshot(sender, n, &manifest_bytes, &chunks);
    (manifest_bytes, chunks)
}

fn export(sender: &Db, n: CommitID) -> (Vec<u8>, Vec<Vec<u8>>) {
    export_with(sender, n, MAX_CHUNK)
}

/// Checks a snapshot of `n` against the sender's own reads, the way a verifier
/// would use it: the manifest against the state root of `n`; every anchor part
/// closed under ancestors and hashing up to its commit's auth-change root; the
/// data chunks holding exactly the keys and non-root AMTs of `n`, each in the
/// chunk of its `w0`, and found in the received nodes of its anchor commit,
/// which is the commit that last wrote it; the MMR nodes proving every anchor
/// commit's state root in the `hroot` of `n`.
fn check_snapshot(sender: &Db, n: CommitID, manifest_bytes: &[u8], chunks: &[Vec<u8>]) {
    let reader = sender.as_reader().unwrap();
    let manifest = Manifest::from_bytes(manifest_bytes).unwrap();
    let header = ManifestHeader::from_manifest_bytes(manifest_bytes).unwrap();
    assert_eq!(manifest.header, header);
    assert_eq!(header.commit_id, n);
    assert_eq!(header.height, reader.commit_height(n).unwrap());
    assert_eq!(Some(header.state_root), reader.get_state_root(n).unwrap());
    let parts = &manifest.state_root_parts;
    assert_eq!(parts, &reader.state_root_parts(n).unwrap());
    assert_eq!(parts.state_root(), header.state_root);
    assert_eq!(
        bag_peaks(header.height, &manifest.parent_mmr_peaks),
        parts.hroot
    );
    assert_eq!(
        manifest.root_leaf_versions,
        reader.get_root_leaf_versions(n).unwrap()
    );

    // Anchor commits: ordered by height, with their parts, proven in the hroot.
    let mmr_nodes: BTreeMap<_, _> = manifest.mmr_nodes.iter().copied().collect();
    let mut previous_height = None;
    for (c, height, c_parts) in &manifest.anchor_commits {
        assert!(previous_height < Some(*height));
        previous_height = Some(*height);
        assert_eq!(*height, reader.commit_height(*c).unwrap());
        assert_eq!(c_parts, &reader.state_root_parts(*c).unwrap());
        if *c == n {
            continue;
        }
        let siblings = MmrProof::sibling_positions(header.height, *height)
            .unwrap()
            .iter()
            .map(|position| mmr_nodes[position])
            .collect();
        let proof = MmrProof {
            leaf_count: header.height,
            leaf_index: *height,
            siblings,
            peaks: manifest.parent_mmr_peaks.clone(),
        };
        assert!(proof.verify(&parts.hroot, &c_parts.state_root()));
    }

    // Chunks.
    let mut trees: Vec<HashMap<AuthChangeKey, AuthChangeNode>> =
        vec![HashMap::new(); manifest.anchor_commits.len()];
    let mut keys = BTreeMap::new();
    let mut amts = BTreeMap::new();
    let ids: Vec<ChunkId> = chunks
        .iter()
        .map(|chunk| SnapshotChunk::from_bytes(chunk).unwrap().id())
        .collect();
    assert_eq!(ids, manifest.chunks);
    let first_data = ids
        .iter()
        .position(|id| matches!(id, ChunkId::Data { .. }))
        .unwrap();
    assert!(ids[first_data..]
        .iter()
        .all(|id| matches!(id, ChunkId::Data { .. })));
    let mut next_w0 = 0u32;
    for chunk in chunks {
        match SnapshotChunk::from_bytes(chunk).unwrap() {
            SnapshotChunk::Anchor {
                commit_index,
                nodes,
                ..
            } => {
                let root = manifest.anchor_commits[commit_index as usize]
                    .2
                    .auth_change_root;
                let part: HashMap<_, _> = nodes.into_iter().collect();
                assert_eq!(part[&AuthChangeKey::root()].hash(), root);
                for (key, node) in &part {
                    if let Some((parent, position)) = key.parent() {
                        assert_eq!(part[&parent].hashes()[position], node.hash());
                    }
                }
                trees[commit_index as usize].extend(part);
            }
            SnapshotChunk::Data {
                w0_start,
                w0_end,
                flat_kv_pairs,
                amt_versions,
            } => {
                assert_eq!(w0_start as u32, next_w0);
                next_w0 = w0_end;
                let in_range = |w0: u16| (w0_start as u32..w0_end).contains(&(w0 as u32));
                for (key, value, anchor) in flat_kv_pairs {
                    let digest = key_digest(&key);
                    assert!(in_range(u16::from_be_bytes([digest[0], digest[1]])));
                    assert!(keys.insert(key, (value, anchor)).is_none());
                }
                for (amt_id, version, anchor) in amt_versions {
                    assert!(in_range(amt_id[0]));
                    assert!(amts.insert(amt_id, (version, anchor)).is_none());
                }
            }
        }
    }
    assert_eq!(next_w0, 1 << 16);

    let in_tree = |anchor: u32, hash| {
        let tree = &trees[anchor as usize];
        let mut key = AuthChangeKey::root();
        loop {
            let node = &tree[&key];
            if node.is_leaf() {
                return node.hashes().contains(&hash);
            }
            key = key.child(node.child_for(&hash).unwrap());
        }
    };
    let state = reader.get_state(n, false).unwrap();
    let expected_keys: Vec<_> = state
        .iter_range(Box::from(&[][..]), None)
        .unwrap()
        .collect();
    assert_eq!(expected_keys.len(), keys.len());
    for (key, value) in expected_keys {
        let (got, anchor) = &keys[&key];
        assert_eq!(got, &value);
        let (c, _) = reader.get_key_last_modified(n, &key).unwrap().unwrap();
        assert_eq!(manifest.anchor_commits[*anchor as usize].0, c);
        assert!(in_tree(*anchor, key_value_hash(&key, &value)));
    }
    let amt_view = reader
        .amt_node_reader()
        .get_versioned_store(&n, false)
        .unwrap();
    let expected_amts: Vec<_> = amt_view
        .iter_range(AmtId::root().child(0), None)
        .unwrap()
        .collect();
    assert_eq!(expected_amts.len(), amts.len());
    for (amt_id, point) in expected_amts {
        let (version, anchor) = amts[&amt_id];
        assert_eq!(version, point.version);
        let (c, _) = reader.get_amt_last_modified(n, &amt_id).unwrap().unwrap();
        assert_eq!(manifest.anchor_commits[anchor as usize].0, c);
        assert!(in_tree(anchor, amt_change_hash(&amt_id, &point)));
    }
}

/// Imports a snapshot, applying every chunk twice.
fn import(receiver: &mut Db, manifest: &[u8], chunks: &[Vec<u8>]) -> CommitID {
    let mut session = receiver.begin_import(manifest, &AMT).unwrap();
    assert_eq!(session.missing_chunks(), chunks.len());
    for chunk in chunks {
        assert_eq!(
            session.apply_chunk(receiver, chunk, &AMT).unwrap(),
            Applied::Accepted
        );
        assert_eq!(
            session.apply_chunk(receiver, chunk, &AMT).unwrap(),
            Applied::AlreadyApplied
        );
    }
    assert_eq!(session.missing_chunks(), 0);
    session.finalize(receiver).unwrap()
}

#[test]
fn test_lvmt_snapshot_sync_round_trip() {
    let mut sender = new_db();
    let mut chain = Chain::new();
    let main = chain.chain(&mut sender, None, 12);
    sender
        .confirmed_pending_to_history_with_commit_id(main[5])
        .unwrap();

    // Historical N.
    let (manifest, chunks) = export(&sender, main[4]);
    let mut receiver = new_db();
    assert_eq!(import(&mut receiver, &manifest, &chunks), main[4]);

    // Pending N, moving to the historical part between two exports.
    let n = main[9];
    let is_pending = |db: &Db| {
        let reader = db.as_reader().unwrap();
        reader.is_newer_than_pending_root(reader.commit_height(n).unwrap())
    };
    assert!(is_pending(&sender));
    let before = export(&sender, n);
    sender
        .confirmed_pending_to_history_with_commit_id(main[11])
        .unwrap();
    assert!(!is_pending(&sender));
    assert_eq!(export(&sender, n), before);
    let mut receiver = new_db();
    assert_eq!(import(&mut receiver, &before.0, &before.1), n);
}

#[test]
fn test_lvmt_snapshot_sync_chunks_by_budget() {
    // A large first commit, then small ones; small chunks.
    let mut sender = new_db();
    let mut chain = Chain::new();
    let load = (0..3000u64)
        .map(|i| (u64_to_boxed_u8(1_000_000 + i), Some(u64_to_boxed_u8(i))))
        .collect();
    let first = chain.commit_changes(&mut sender, None, load);
    let main = chain.chain(&mut sender, Some(first), 6);
    sender
        .confirmed_pending_to_history_with_commit_id(main[2])
        .unwrap();
    let n = main[4];

    let budget = 4096;
    let (manifest_bytes, chunks) = export_with(&sender, n, budget);
    let manifest = Manifest::from_bytes(&manifest_bytes).unwrap();
    let parts_of_first = manifest
        .chunks
        .iter()
        .filter(|id| {
            matches!(
                id,
                ChunkId::Anchor {
                    commit_index: 0,
                    ..
                }
            )
        })
        .count();
    assert_eq!(manifest.anchor_commits[0].0, first);
    assert!(parts_of_first > 1, "{parts_of_first}");
    let data_chunks = manifest
        .chunks
        .iter()
        .filter(|id| matches!(id, ChunkId::Data { .. }))
        .count();
    assert!(data_chunks > 1, "{data_chunks}");

    // The same plan and bytes on every call.
    assert_eq!(
        export_with(&sender, n, budget),
        (manifest_bytes.clone(), chunks.clone())
    );
    let mut receiver = new_db();
    assert_eq!(import(&mut receiver, &manifest_bytes, &chunks), n);
}

#[test]
fn test_lvmt_snapshot_sync_sender_errors() {
    let mut sender = new_db();
    let mut chain = Chain::new();
    let main = chain.chain(&mut sender, None, 8);
    let fork = chain.chain(&mut sender, Some(main[3]), 2);
    let n = main[6];
    let reader = sender.as_reader().unwrap();
    let export = reader.prepare_snapshot(n, MAX_CHUNK).unwrap();
    let ids = export.manifest().chunk_id_bytes();
    let data_id = ids.last().unwrap().clone();
    let fork_export = reader.prepare_snapshot(fork[1], MAX_CHUNK).unwrap();
    let fork_id = fork_export.manifest().chunk_id_bytes()[0].clone();
    fork_export
        .load_chunk(&reader, &fork_id, MAX_CHUNK)
        .unwrap();

    let unknown = CommitID::repeat_byte(0xee);
    assert_eq!(
        sync_err(reader.prepare_snapshot(unknown, MAX_CHUNK)),
        SnapshotSyncError::CommitNotFound(unknown)
    );
    assert!(matches!(
        sync_err(export.manifest_bytes(100)),
        SnapshotSyncError::ManifestTooLarge { max: 100, .. }
    ));
    assert!(matches!(
        sync_err(export.load_chunk(&reader, &data_id, 5)),
        SnapshotSyncError::ChunkTooLarge { max: 5, .. }
    ));
    let n_anchors = export.manifest().anchor_commits.len() as u32;
    for id in [
        ChunkId::Data {
            w0_start: 0,
            w0_end: 7,
        },
        ChunkId::Anchor {
            commit_index: n_anchors,
            part: 0,
        },
        ChunkId::Anchor {
            commit_index: 0,
            part: 1000,
        },
    ] {
        assert_eq!(
            sync_err(export.load_chunk(&reader, &id.to_bytes(), MAX_CHUNK)),
            SnapshotSyncError::UnknownChunk
        );
    }
    let mut bad_version = data_id.clone();
    bad_version[0] += 1;
    assert_eq!(
        sync_err(export.load_chunk(&reader, &bad_version, MAX_CHUNK)),
        SnapshotSyncError::UnsupportedFormatVersion(bad_version[0])
    );
    drop(reader);

    // A discarded commit can no longer be exported or served.
    assert!(sender.as_manager().unwrap().make_pivot(main[7]).unwrap());
    let reader = sender.as_reader().unwrap();
    assert_eq!(
        sync_err(reader.prepare_snapshot(fork[1], MAX_CHUNK)),
        SnapshotSyncError::CommitNotFound(fork[1])
    );
    assert_eq!(
        sync_err(fork_export.load_chunk(&reader, &fork_id, MAX_CHUNK)),
        SnapshotSyncError::CommitNotFound(fork[1])
    );
}

#[test]
fn test_lvmt_snapshot_sync_receiver_errors_and_deferral() {
    let mut sender = new_db();
    let mut chain = Chain::new();
    let main = chain.chain(&mut sender, None, 4);
    let n = main[3];
    let (manifest_bytes, chunks) = export(&sender, n);
    let mut receiver = new_db();

    // Format errors.
    let mut bad_version = manifest_bytes.clone();
    bad_version[0] = 0;
    assert_eq!(
        sync_err(ManifestHeader::from_manifest_bytes(&bad_version)),
        SnapshotSyncError::UnsupportedFormatVersion(0)
    );
    assert_eq!(
        sync_err(receiver.begin_import(&bad_version, &AMT)),
        SnapshotSyncError::UnsupportedFormatVersion(0)
    );
    let truncated = &manifest_bytes[..manifest_bytes.len() - 1];
    assert_eq!(
        sync_err(receiver.begin_import(truncated, &AMT)),
        SnapshotSyncError::Malformed("truncated")
    );
    let mut trailing = manifest_bytes.clone();
    trailing.push(0);
    assert_eq!(
        sync_err(receiver.begin_import(&trailing, &AMT)),
        SnapshotSyncError::Malformed("trailing bytes")
    );
    assert_eq!(
        sync_err(receiver.begin_import(&chunks[0], &AMT)),
        SnapshotSyncError::Malformed("kind")
    );

    // Unknown chunks and an incomplete import.
    let mut session = receiver.begin_import(&manifest_bytes, &AMT).unwrap();
    let mut bad_chunk = chunks[0].clone();
    bad_chunk[0] = 9;
    assert_eq!(
        sync_err(session.apply_chunk(&receiver, &bad_chunk, &AMT)),
        SnapshotSyncError::UnsupportedFormatVersion(9)
    );
    let unlisted = SnapshotChunk::Data {
        w0_start: 1,
        w0_end: 2,
        flat_kv_pairs: vec![],
        amt_versions: vec![],
    };
    assert_eq!(
        sync_err(session.apply_chunk(&receiver, &unlisted.to_bytes(), &AMT)),
        SnapshotSyncError::UnknownChunk
    );
    session.apply_chunk(&receiver, &chunks[0], &AMT).unwrap();
    assert_eq!(
        sync_err(session.finalize(&mut receiver)),
        SnapshotSyncError::Incomplete(chunks.len() - 1)
    );

    // A data chunk waits for every anchor chunk of the anchor commits it uses.
    let reader = sender.as_reader().unwrap();
    let mut manifest = Manifest::from_bytes(&manifest_bytes).unwrap();
    let parts = manifest.state_root_parts.clone();
    manifest.anchor_commits = vec![(n, manifest.header.height, parts)];
    let anchor = |part| SnapshotChunk::Anchor {
        commit_index: 0,
        part,
        nodes: vec![(
            AuthChangeKey::root(),
            reader
                .get_auth_change_node(n, &AuthChangeKey::root())
                .unwrap()
                .unwrap(),
        )],
    };
    let key = u64_to_boxed_u8(41);
    let value = reader.get(n, key.clone()).unwrap().unwrap();
    let data = SnapshotChunk::Data {
        w0_start: 0,
        w0_end: 1 << 16,
        flat_kv_pairs: vec![(key, value, 0)],
        amt_versions: vec![(AmtId::root().child(7), 3, 0)],
    };
    for chunk in [anchor(0), anchor(1), data.clone()] {
        assert_eq!(SnapshotChunk::from_bytes(&chunk.to_bytes()).unwrap(), chunk);
    }
    manifest.chunks = vec![anchor(0).id(), anchor(1).id(), data.id()];
    let mut session = receiver.begin_import(&manifest.to_bytes(), &AMT).unwrap();
    assert_eq!(
        session
            .apply_chunk(&receiver, &data.to_bytes(), &AMT)
            .unwrap(),
        Applied::Deferred
    );
    assert_eq!(
        session
            .apply_chunk(&receiver, &anchor(1).to_bytes(), &AMT)
            .unwrap(),
        Applied::Accepted
    );
    assert_eq!(
        session
            .apply_chunk(&receiver, &data.to_bytes(), &AMT)
            .unwrap(),
        Applied::Deferred
    );
    assert_eq!(
        session
            .apply_chunk(&receiver, &anchor(0).to_bytes(), &AMT)
            .unwrap(),
        Applied::Accepted
    );
    // Once its anchors are in, the made-up data chunk is verified and refused.
    assert!(matches!(
        sync_err(session.apply_chunk(&receiver, &data.to_bytes(), &AMT)),
        SnapshotSyncError::Invalid(_)
    ));

    // An anchor index out of range, and an anchor chunk of an unknown commit.
    let SnapshotChunk::Data {
        w0_start,
        w0_end,
        flat_kv_pairs,
        ..
    } = data
    else {
        unreachable!()
    };
    let out_of_range = SnapshotChunk::Data {
        w0_start,
        w0_end,
        flat_kv_pairs,
        amt_versions: vec![(AmtId::root().child(7), 3, 1)],
    };
    let mut session = receiver.begin_import(&manifest.to_bytes(), &AMT).unwrap();
    assert_eq!(
        sync_err(session.apply_chunk(&receiver, &out_of_range.to_bytes(), &AMT)),
        SnapshotSyncError::Malformed("anchor index out of range")
    );
    manifest.chunks.push(ChunkId::Anchor {
        commit_index: 1,
        part: 0,
    });
    assert_eq!(
        sync_err(receiver.begin_import(&manifest.to_bytes(), &AMT)),
        SnapshotSyncError::Malformed("anchor chunk of an unknown commit")
    );
}

/// A key whose digest is all zeros but the last byte: these collide down to
/// depth 6 (5 key slots per leaf), giving AMTs below depth 1.
fn colliding_key(tail: u8) -> Box<[u8]> {
    let mut digest = [0u8; 32];
    digest[31] = tail;
    [crate::lvmt::types::TEST_DIGEST_PREFIX, &digest[..]]
        .concat()
        .into()
}

/// A sender with a large first commit (including 26 colliding keys), small
/// commits with overwrites and deletions, some confirmed; `N = main[4]` is
/// pending.
fn sender_for_import() -> (Db, Vec<CommitID>) {
    let (mut sender, _, _, main) = prefix_of_sender(6);
    sender
        .confirmed_pending_to_history_with_commit_id(main[2])
        .unwrap();
    (sender, main)
}

/// The commits of [`sender_for_import`] (with the same ids) up to `main[k - 1]`,
/// all pending, on a new store; with the chain to go on, and the first commit.
fn prefix_of_sender(k: usize) -> (Db, Chain, CommitID, Vec<CommitID>) {
    let mut db = new_db();
    let mut chain = Chain::new();
    let load = (0..3000u64)
        .map(|i| (u64_to_boxed_u8(1_000_000 + i), Some(u64_to_boxed_u8(i))))
        .chain((1..=26u8).map(|t| (colliding_key(t), Some(u64_to_boxed_u8(t as u64)))))
        .collect();
    let first = chain.commit_changes(&mut db, None, load);
    let main = chain.chain(&mut db, Some(first), k);
    (db, chain, first, main)
}

const IMPORT_BUDGET: usize = 4096;

/// Every key, AMT node and slot allocation of `n`, and its state root.
#[allow(clippy::type_complexity)]
fn full_state(
    db: &Db,
    n: CommitID,
) -> (
    Vec<(Box<[u8]>, crate::lvmt::types::LvmtValue)>,
    Vec<(AmtId, crate::lvmt::types::CurvePointWithVersion)>,
    Vec<(AmtId, crate::lvmt::types::AllocationKeyInfo)>,
    Option<crate::lvmt::StateRoot>,
) {
    let reader = db.as_reader().unwrap();
    let keys = reader
        .get_state(n, false)
        .unwrap()
        .iter_range(Box::from(&[][..]), None)
        .unwrap()
        .collect();
    let amts = reader
        .amt_node_reader()
        .get_versioned_store(&n, false)
        .unwrap()
        .iter_range(AmtId::root(), None)
        .unwrap()
        .collect();
    let slots = reader
        .slot_alloc_reader()
        .get_versioned_store(&n, false)
        .unwrap()
        .iter_range(AmtId::root(), None)
        .unwrap()
        .collect();
    (keys, amts, slots, reader.get_state_root(n).unwrap())
}

#[test]
fn test_lvmt_snapshot_sync_import_matches_sender() {
    let (mut sender, main) = sender_for_import();
    let n = main[4];
    let (manifest, chunks) = export_with(&sender, n, IMPORT_BUDGET);
    let mut receiver = new_db();
    assert_eq!(import(&mut receiver, &manifest, &chunks), n);

    let state = full_state(&sender, n);
    assert!(state.0.iter().any(|(_, v)| v.get_value().is_none()));
    assert_eq!(full_state(&receiver, n), state);
    {
        let reader = receiver.as_reader().unwrap();
        assert_eq!(reader.commit_height(n).unwrap(), 5);
        assert!(!reader.is_newer_than_pending_root(5));
    }
    assert_eq!(
        sync_err(receiver.begin_import(&manifest, &AMT)),
        SnapshotSyncError::BaseIsNotTheTip {
            base: None,
            tip: Some((n, 5))
        }
    );

    // The same commits on top of N give the same state roots on both sides.
    let mut parent = n;
    for round in 0..3u64 {
        let id = CommitID::repeat_byte(0x70 + round as u8);
        let changes = || {
            vec![
                (
                    u64_to_boxed_u8(1_000_000 + round),
                    Some(u64_to_boxed_u8(77)),
                ),
                (u64_to_boxed_u8(30), None),
                (
                    u64_to_boxed_u8(5_000_000 + round),
                    Some(u64_to_boxed_u8(round)),
                ),
            ]
            .into_iter()
        };
        let on_sender = sender
            .as_manager()
            .unwrap()
            .commit(Some(parent), id, changes(), &AMT)
            .unwrap();
        let on_receiver = receiver
            .as_manager()
            .unwrap()
            .commit(Some(parent), id, changes(), &AMT)
            .unwrap();
        assert_eq!(on_receiver, on_sender);
        parent = id;
    }
    receiver
        .confirmed_pending_to_history_with_commit_id(parent)
        .unwrap();
    assert_eq!(full_state(&receiver, parent), full_state(&sender, parent));
}

/// Applies a snapshot to an empty store, stopping at the first error.
fn try_import(manifest: &[u8], chunks: &[Vec<u8>]) -> Result<CommitID> {
    let mut receiver = new_db();
    let mut session = receiver.begin_import(manifest, &AMT)?;
    for chunk in chunks {
        assert_ne!(
            session.apply_chunk(&receiver, chunk, &AMT)?,
            Applied::Deferred
        );
    }
    session.finalize(&mut receiver)
}

fn assert_invalid(result: Result<CommitID>) {
    match sync_err(result) {
        SnapshotSyncError::Invalid(why) => eprintln!("refused: {why}"),
        other => panic!("expected Invalid, got {other:?}"),
    }
}

#[test]
fn test_lvmt_snapshot_sync_import_refuses_tampering() {
    let (sender, main) = sender_for_import();
    let n = main[4];
    let (manifest_bytes, chunks) = export_with(&sender, n, IMPORT_BUDGET);
    try_import(&manifest_bytes, &chunks).unwrap();
    let manifest = Manifest::from_bytes(&manifest_bytes).unwrap();
    let decoded: Vec<SnapshotChunk> = chunks
        .iter()
        .map(|c| SnapshotChunk::from_bytes(c).unwrap())
        .collect();

    // Manifest.
    let tamper_manifest = |f: &dyn Fn(&mut Manifest)| {
        let mut m = manifest.clone();
        f(&mut m);
        try_import(&m.to_bytes(), &chunks)
    };
    assert_invalid(tamper_manifest(&|m| {
        let i = m.root_leaf_versions.iter().position(|v| *v > 0).unwrap();
        m.root_leaf_versions[i] += 1;
    }));
    assert_invalid(tamper_manifest(&|m| m.parent_mmr_peaks[0].0[0] ^= 1));
    assert_invalid(tamper_manifest(&|m| m.state_root_parts.hroot.0[0] ^= 1));
    assert_invalid(tamper_manifest(&|m| {
        m.anchor_commits[0].2.auth_change_root.0[0] ^= 1;
    }));
    assert_invalid(tamper_manifest(&|m| {
        m.mmr_nodes.pop();
    }));
    assert_invalid(tamper_manifest(&|m| {
        let i = m
            .chunks
            .iter()
            .position(|id| matches!(id, ChunkId::Data { .. }))
            .unwrap();
        m.chunks.remove(i);
    }));
    assert_invalid(tamper_manifest(&|m| {
        let i = m
            .chunks
            .iter()
            .position(|id| {
                matches!(
                    id,
                    ChunkId::Anchor {
                        commit_index: 0,
                        part: 0
                    }
                )
            })
            .unwrap();
        m.chunks.remove(i);
    }));

    // Chunks: replace chunk `i` by `f` of it.
    let tamper_chunk = |i: usize, f: &dyn Fn(&mut SnapshotChunk)| {
        let mut tampered = chunks.clone();
        let mut chunk = decoded[i].clone();
        f(&mut chunk);
        tampered[i] = chunk.to_bytes();
        try_import(&manifest_bytes, &tampered)
    };
    let anchor_index = |c: CommitID| {
        manifest
            .anchor_commits
            .iter()
            .position(|(id, _, _)| *id == c)
            .unwrap() as u32
    };
    let first_anchor = 0;
    assert_invalid(tamper_chunk(first_anchor, &|chunk| {
        let SnapshotChunk::Anchor { nodes, .. } = chunk else {
            unreachable!()
        };
        nodes.retain(|(k, _)| *k != AuthChangeKey::root());
    }));
    // The nodes of another commit's tree.
    let other = decoded
        .iter()
        .find_map(|c| match c {
            SnapshotChunk::Anchor {
                commit_index: 1,
                nodes,
                ..
            } => Some(nodes.clone()),
            _ => None,
        })
        .unwrap();
    assert_invalid(tamper_chunk(first_anchor, &|chunk| {
        let SnapshotChunk::Anchor { nodes, .. } = chunk else {
            unreachable!()
        };
        *nodes = other.clone();
    }));

    // Data: the chunk holding key 30 (written by main[2], overwritten by main[3]).
    let key = u64_to_boxed_u8(30);
    let (data_index, key_index) = decoded
        .iter()
        .enumerate()
        .find_map(|(i, c)| match c {
            SnapshotChunk::Data { flat_kv_pairs, .. } => flat_kv_pairs
                .iter()
                .position(|(k, _, _)| *k == key)
                .map(|j| (i, j)),
            _ => None,
        })
        .unwrap();
    let with_kv = |f: &dyn Fn(&mut Vec<(Box<[u8]>, crate::lvmt::types::LvmtValue, u32)>)| {
        tamper_chunk(data_index, &|chunk| {
            let SnapshotChunk::Data { flat_kv_pairs, .. } = chunk else {
                unreachable!()
            };
            f(flat_kv_pairs);
        })
    };
    assert_invalid(with_kv(&|kvs| {
        kvs[key_index].1.value = Some(Box::from(&b"forged"[..]));
    }));
    assert_invalid(with_kv(&|kvs| kvs[key_index].1.version += 1));
    assert_invalid(with_kv(&|kvs| {
        kvs.remove(key_index);
    }));
    // A stale value: the one main[2] wrote, anchored in main[2]'s tree.
    let stale = sender
        .as_reader()
        .unwrap()
        .get(main[2], key.clone())
        .unwrap()
        .unwrap();
    assert_ne!(stale, decoded_value(&decoded[data_index], key_index));
    assert_invalid(with_kv(&|kvs| {
        kvs[key_index].1 = stale.clone();
        kvs[key_index].2 = anchor_index(main[2]);
    }));
    let with_amts = |f: &dyn Fn(&mut Vec<(AmtId, u64, u32)>)| {
        tamper_chunk(data_index, &|chunk| {
            let SnapshotChunk::Data { amt_versions, .. } = chunk else {
                unreachable!()
            };
            f(amt_versions);
        })
    };
    assert_invalid(with_amts(&|amts| amts[0].1 += 1));
    assert_invalid(with_amts(&|amts| {
        amts.pop();
    }));

    // AMTs below depth 1: the chunk of w0 = 0 holds the colliding keys.
    let deep_index = decoded
        .iter()
        .position(|c| matches!(c, SnapshotChunk::Data { w0_start: 0, .. }))
        .unwrap();
    let with_deep_amts = |f: &dyn Fn(&mut Vec<(AmtId, u64, u32)>)| {
        tamper_chunk(deep_index, &|chunk| {
            let SnapshotChunk::Data { amt_versions, .. } = chunk else {
                unreachable!()
            };
            assert!(amt_versions.iter().any(|(id, _, _)| id.len() == 5));
            f(amt_versions);
        })
    };
    let at_depth = |depth: usize| {
        move |amts: &Vec<(AmtId, u64, u32)>| {
            amts.iter()
                .position(|(id, _, _)| id.len() == depth)
                .unwrap()
        }
    };
    // A deep AMT's version is slot 5 of its parent: the parent's commitment changes.
    assert_invalid(with_deep_amts(&|amts| {
        let i = at_depth(5)(amts);
        amts[i].1 += 1;
    }));
    // A middle AMT left out: its child has no parent.
    assert_invalid(with_deep_amts(&|amts| {
        let i = at_depth(3)(amts);
        amts.remove(i);
    }));
    // The deepest AMT left out: its keys have no AMT.
    assert_invalid(with_deep_amts(&|amts| {
        let deepest = amts.iter().map(|(id, _, _)| id.len()).max().unwrap();
        let i = at_depth(deepest)(amts);
        amts.remove(i);
    }));
}

fn decoded_value(chunk: &SnapshotChunk, i: usize) -> crate::lvmt::types::LvmtValue {
    match chunk {
        SnapshotChunk::Data { flat_kv_pairs, .. } => flat_kv_pairs[i].1.clone(),
        _ => unreachable!(),
    }
}

/// Keys of the sender of [`sender_for_import`] to prove at `N` and later: keys of
/// the first commit (anchored at height 0), colliding keys (in AMTs below depth
/// 1), keys of later commits, an overwritten key, a deleted key, and keys never
/// written.
fn keys_to_prove() -> Vec<Box<[u8]>> {
    let mut keys: Vec<Box<[u8]>> = vec![];
    keys.extend(
        (0..3000u64)
            .step_by(397)
            .map(|i| u64_to_boxed_u8(1_000_000 + i)),
    );
    keys.extend([1u8, 5, 6, 13, 26].map(colliding_key));
    keys.extend([10, 14, 20, 21, 30, 40, 44, 50].map(u64_to_boxed_u8));
    keys.extend([7, 9_999_999].map(u64_to_boxed_u8));
    keys.push(colliding_key(27));
    keys
}

/// Proves every key of [`keys_to_prove`] at `commit` on both stores: the proofs
/// are the same and verify against `commit`'s state root.
fn assert_same_proofs(sender: &Db, receiver: &Db, commit: CommitID) {
    let state_root = receiver
        .as_reader()
        .unwrap()
        .get_state_root(commit)
        .unwrap()
        .unwrap();
    for key in keys_to_prove() {
        let expected = sender
            .as_reader()
            .unwrap()
            .get_with_proof(commit, &key, &AMT)
            .unwrap();
        let got = receiver
            .as_reader()
            .unwrap()
            .get_with_proof(commit, &key, &AMT)
            .unwrap();
        assert_eq!(got, expected, "{commit:?} {key:?}");
        assert_eq!(
            crate::lvmt::proof::verify_lvmt_proof(&AMT, &state_root, &key, &got.1),
            Ok(got.0.clone())
        );
    }
}

/// The same changes on top of `parent` on both stores, three times; the ids of
/// the new commits.
fn commit_on_both(sender: &mut Db, receiver: &mut Db, parent: CommitID) -> Vec<CommitID> {
    let mut parent = parent;
    let mut out = vec![];
    for round in 0..3u64 {
        let id = CommitID::repeat_byte(0x70 + round as u8);
        let changes = || {
            vec![
                (
                    u64_to_boxed_u8(1_000_000 + round),
                    Some(u64_to_boxed_u8(77)),
                ),
                (colliding_key(12 + round as u8), Some(u64_to_boxed_u8(78))),
                (
                    u64_to_boxed_u8(5_000_000 + round),
                    Some(u64_to_boxed_u8(round)),
                ),
            ]
            .into_iter()
        };
        let on_sender = sender
            .as_manager()
            .unwrap()
            .commit(Some(parent), id, changes(), &AMT)
            .unwrap();
        let on_receiver = receiver
            .as_manager()
            .unwrap()
            .commit(Some(parent), id, changes(), &AMT)
            .unwrap();
        assert_eq!(on_receiver, on_sender);
        out.push(id);
        parent = id;
    }
    out
}

#[test]
fn test_lvmt_snapshot_sync_import_writes_items_at_their_anchors() {
    let (mut sender, main) = sender_for_import();
    let n = main[4];
    let (manifest, chunks) = export_with(&sender, n, IMPORT_BUDGET);
    let mut receiver = new_db();
    assert_eq!(import(&mut receiver, &manifest, &chunks), n);

    // Every item's last writer is its anchor commit, as on the sender.
    let anchors: Vec<CommitID> = Manifest::from_bytes(&manifest)
        .unwrap()
        .anchor_commits
        .iter()
        .map(|(c, _, _)| *c)
        .collect();
    assert!(anchors.len() >= 4, "{}", anchors.len());
    {
        let (keys, amts, _, _) = full_state(&sender, n);
        let (s, r) = (sender.as_reader().unwrap(), receiver.as_reader().unwrap());
        for (key, _) in &keys {
            let got = r.get_key_last_modified(n, key).unwrap();
            assert_eq!(got, s.get_key_last_modified(n, key).unwrap());
            assert!(anchors.contains(&got.unwrap().0));
        }
        for (amt_id, _) in amts.iter().filter(|(id, _)| !id.is_empty()) {
            let got = r.get_amt_last_modified(n, amt_id).unwrap();
            assert_eq!(got, s.get_amt_last_modified(n, amt_id).unwrap());
            assert!(anchors.contains(&got.unwrap().0));
        }
    }

    // Proofs at N, including items anchored below it.
    assert_same_proofs(&sender, &receiver, n);

    // The anchor commits below N are not readable.
    {
        let r = receiver.as_reader().unwrap();
        for c in anchors.iter().filter(|c| **c != n) {
            assert!(!r.query_commit_existence(c).unwrap());
            assert_eq!(r.get_state_root(*c).unwrap(), None);
            assert_eq!(r.readable_range_of(c).unwrap(), None);
            assert!(matches!(
                r.key_value_reader().get_versioned_store(c, false),
                Err(StorageError::StateUnavailable(x)) if x == *c
            ));
            assert!(matches!(
                r.get_key_last_modified(*c, &u64_to_boxed_u8(1_000_000)),
                Err(LvmtError::Storage(StorageError::StateUnavailable(_)))
            ));
            assert!(r.get(*c, u64_to_boxed_u8(1_000_000)).is_err());
            assert!(r
                .get_with_proof(*c, &u64_to_boxed_u8(1_000_000), &AMT)
                .is_err());
            assert_eq!(
                r.state_root_parts(*c).unwrap(),
                sender.as_reader().unwrap().state_root_parts(*c).unwrap()
            );
        }
        assert!(r.query_commit_existence(&n).unwrap());
        assert_eq!(r.readable_range_of(&n).unwrap(), Some((5, u64::MAX)));
    }

    // Commits on top: the same proofs, pending and once historical (the older
    // ones below the tip, from the tip without crossing N).
    let next = commit_on_both(&mut sender, &mut receiver, n);
    assert_same_proofs(&sender, &receiver, next[2]);
    for db in [&mut sender, &mut receiver] {
        db.confirmed_pending_to_history_with_commit_id(next[2])
            .unwrap();
    }
    for c in [n, next[0], next[1]] {
        assert_same_proofs(&sender, &receiver, c);
        assert_eq!(
            receiver
                .as_reader()
                .unwrap()
                .get_root_leaf_versions(c)
                .unwrap(),
            sender
                .as_reader()
                .unwrap()
                .get_root_leaf_versions(c)
                .unwrap()
        );
    }
}

#[test]
fn test_lvmt_snapshot_sync_export_from_an_imported_store() {
    let (mut sender, main) = sender_for_import();
    let n = main[4];
    let (manifest, chunks) = export_with(&sender, n, IMPORT_BUDGET);
    let mut receiver = new_db();
    import(&mut receiver, &manifest, &chunks);

    // N itself, then a commit above it whose anchors are partly below N.
    let mut third = new_db();
    let (manifest, chunks) = export_with(&receiver, n, IMPORT_BUDGET);
    assert_eq!(import(&mut third, &manifest, &chunks), n);
    assert_eq!(full_state(&third, n), full_state(&sender, n));

    let next = commit_on_both(&mut sender, &mut receiver, n);
    let q = next[1];
    let (manifest, chunks) = export_with(&receiver, q, IMPORT_BUDGET);
    assert_eq!(
        Manifest::from_bytes(&manifest).unwrap(),
        Manifest::from_bytes(&export_with(&sender, q, IMPORT_BUDGET).0).unwrap()
    );
    let mut fourth = new_db();
    assert_eq!(import(&mut fourth, &manifest, &chunks), q);
    assert_eq!(full_state(&fourth, q), full_state(&sender, q));
    assert_same_proofs(&sender, &fourth, q);
}

/// The snapshot of `n` from `sender` for a receiver whose historical tip is
/// `base`.
fn export_on(sender: &Db, n: CommitID, base: Option<(CommitID, u64)>) -> (Vec<u8>, Vec<Vec<u8>>) {
    let reader = sender.as_reader().unwrap();
    let export = reader
        .prepare_snapshot_with_base(n, base, IMPORT_BUDGET)
        .unwrap();
    let manifest_bytes = export.manifest_bytes(MAX_MANIFEST).unwrap();
    assert_eq!(Manifest::from_bytes(&manifest_bytes).unwrap().base, base);
    let chunks = Manifest::from_bytes(&manifest_bytes)
        .unwrap()
        .chunk_id_bytes()
        .iter()
        .map(|id| export.load_chunk(&reader, id, 2 * IMPORT_BUDGET).unwrap())
        .collect();
    (manifest_bytes, chunks)
}

#[test]
fn test_lvmt_snapshot_sync_import_onto_the_historical_tip() {
    let (mut sender, main) = sender_for_import();
    let n = main[4];

    // The receiver has the sender's history up to L = main[1] (height 2), and a
    // pending part above: main[2] on N's chain, and a commit on another fork.
    let (mut receiver, _, first, _) = prefix_of_sender(3);
    receiver
        .confirmed_pending_to_history_with_commit_id(main[2])
        .unwrap();
    // (Ids of their own: the chain would give main[3]'s.)
    let fork = CommitID::repeat_byte(0xee);
    receiver
        .as_manager()
        .unwrap()
        .commit(
            Some(main[2]),
            fork,
            [(u64_to_boxed_u8(1_000_001), Some(u64_to_boxed_u8(99)))].into_iter(),
            &AMT,
        )
        .unwrap();
    let l = (main[1], 2);
    assert_eq!(
        receiver.as_reader().unwrap().historical_tip().unwrap(),
        Some(l)
    );

    // The base must be the historical tip.
    for base in [None, Some((main[0], 1)), Some((main[2], 3))] {
        let (manifest, _) = export_on(&sender, n, base);
        assert_eq!(
            sync_err(receiver.begin_import(&manifest, &AMT)),
            SnapshotSyncError::BaseIsNotTheTip { base, tip: Some(l) }
        );
    }

    let (manifest, chunks) = export_on(&sender, n, Some(l));
    assert_eq!(import(&mut receiver, &manifest, &chunks), n);
    assert_eq!(
        receiver.as_reader().unwrap().historical_tip().unwrap(),
        Some((n, 5))
    );
    assert_eq!(full_state(&receiver, n), full_state(&sender, n));
    assert_same_proofs(&sender, &receiver, n);

    // Up to L: readable as before. Between L and N: not readable. The pending
    // part is gone.
    {
        let r = receiver.as_reader().unwrap();
        for c in [first, main[0], main[1]] {
            assert_eq!(full_state(&receiver, c), full_state(&sender, c));
            assert_eq!(r.readable_range_of(&c).unwrap(), Some((0, 2)));
        }
        for c in [main[2], main[3], fork] {
            assert!(!r.query_commit_existence(&c).unwrap());
            assert_eq!(r.get_state_root(c).unwrap(), None);
        }
        assert_eq!(r.get_auth_change_root(fork).unwrap(), None);
        assert_eq!(r.readable_range_of(&n).unwrap(), Some((5, u64::MAX)));
    }
    assert_same_proofs(&sender, &receiver, main[1]);

    // On top of N: the same state roots and proofs, also at L once historical.
    let next = commit_on_both(&mut sender, &mut receiver, n);
    for db in [&mut sender, &mut receiver] {
        db.confirmed_pending_to_history_with_commit_id(next[2])
            .unwrap();
    }
    for c in [main[1], n, next[1]] {
        assert_same_proofs(&sender, &receiver, c);
        assert_eq!(
            receiver
                .as_reader()
                .unwrap()
                .get_root_leaf_versions(c)
                .unwrap(),
            sender
                .as_reader()
                .unwrap()
                .get_root_leaf_versions(c)
                .unwrap()
        );
    }

    // A store that imported onto its tip exports a commit whose anchors are
    // below L, in the gap and above N.
    let (manifest, chunks) = export_with(&receiver, next[1], IMPORT_BUDGET);
    let mut third = new_db();
    assert_eq!(import(&mut third, &manifest, &chunks), next[1]);
    assert_eq!(full_state(&third, next[1]), full_state(&sender, next[1]));
}

#[test]
fn test_lvmt_snapshot_sync_truncate_then_import_from_a_fork() {
    let (sender, main) = sender_for_import();
    let n = main[4];

    // The receiver shares first and main[0], then went on another fork, now
    // historical up to its tip at height 3.
    // Fork commits at heights 2..=5, with ids of their own (the chain would
    // give main[1]'s and on).
    let (mut receiver, _, first, _) = prefix_of_sender(1);
    let mut fork = vec![];
    for i in 0..4u64 {
        let id = CommitID::repeat_byte(0xe0 + i as u8);
        receiver
            .as_manager()
            .unwrap()
            .commit(
                Some(fork.last().copied().unwrap_or(main[0])),
                id,
                [
                    (
                        u64_to_boxed_u8(1_000_000 + i),
                        Some(u64_to_boxed_u8(500 + i)),
                    ),
                    (u64_to_boxed_u8(8_000_000 + i), Some(u64_to_boxed_u8(i))),
                    (colliding_key(1), Some(u64_to_boxed_u8(600 + i))),
                ]
                .into_iter(),
                &AMT,
            )
            .unwrap();
        fork.push(id);
    }
    receiver
        .confirmed_pending_to_history_with_commit_id(fork[3])
        .unwrap();
    let tip = (fork[2], 4);
    assert_eq!(
        receiver.as_reader().unwrap().historical_tip().unwrap(),
        Some(tip)
    );

    // The tip is not an ancestor of N.
    let (manifest, _) = export_on(&sender, n, Some(tip));
    assert_eq!(
        sync_err(receiver.begin_import(&manifest, &AMT)),
        SnapshotSyncError::BaseNotAncestor
    );

    // Truncation: not above the tip.
    assert!(receiver.truncate_history(5).is_err());

    // Back to the common ancestor main[0] (height 1): the store is the one that
    // only ever had first and main[0].
    receiver.truncate_history(1).unwrap();
    let (mut reference, _, _, _) = prefix_of_sender(2);
    reference
        .confirmed_pending_to_history_with_commit_id(main[1])
        .unwrap();
    assert_eq!(
        receiver.as_reader().unwrap().historical_tip().unwrap(),
        Some((main[0], 1))
    );
    for c in [first, main[0]] {
        assert_eq!(full_state(&receiver, c), full_state(&reference, c));
    }
    {
        let r = receiver.as_reader().unwrap();
        for c in &fork {
            assert!(!r.query_commit_existence(c).unwrap());
            assert_eq!(r.get_auth_change_root(*c).unwrap(), None);
        }
        assert!(r.query_commit_existence(&main[0]).unwrap());
    }

    // Then the import onto it.
    let (manifest, chunks) = export_on(&sender, n, Some((main[0], 1)));
    assert_eq!(import(&mut receiver, &manifest, &chunks), n);
    assert_eq!(full_state(&receiver, n), full_state(&sender, n));
    assert_same_proofs(&sender, &receiver, n);
    assert_same_proofs(&sender, &receiver, main[0]);

    // Truncating into the gap below N is refused; to the base it is not, and
    // the store is again the one before the import.
    assert!(matches!(
        receiver.truncate_history(3),
        Err(LvmtError::Storage(StorageError::StateUnavailable(_)))
    ));
    receiver.truncate_history(1).unwrap();
    for c in [first, main[0]] {
        assert_eq!(full_state(&receiver, c), full_state(&reference, c));
    }
    assert!(!receiver
        .as_reader()
        .unwrap()
        .query_commit_existence(&n)
        .unwrap());
    let (manifest, chunks) = export_on(&sender, n, Some((main[0], 1)));
    assert_eq!(import(&mut receiver, &manifest, &chunks), n);
    assert_eq!(full_state(&receiver, n), full_state(&sender, n));
}

/// A receiver with the sender's history up to `L = main[1]` (height 2) and
/// `main[2]` pending.
fn receiver_at_base(main: &[CommitID]) -> Db {
    let (mut receiver, _, _, _) = prefix_of_sender(3);
    receiver
        .confirmed_pending_to_history_with_commit_id(main[2])
        .unwrap();
    receiver
}

fn try_import_onto_base(
    main: &[CommitID],
    manifest: &[u8],
    chunks: &[Vec<u8>],
) -> Result<CommitID> {
    let mut receiver = receiver_at_base(main);
    let mut session = receiver.begin_import(manifest, &AMT)?;
    for chunk in chunks {
        assert_ne!(
            session.apply_chunk(&receiver, chunk, &AMT)?,
            Applied::Deferred
        );
    }
    session.finalize(&mut receiver)
}

#[test]
fn test_lvmt_snapshot_sync_incremental_import() {
    let (sender, main) = sender_for_import();
    let n = main[4];
    let base = Some((main[1], 2));
    let (manifest_bytes, chunks) = export_on(&sender, n, base);
    let manifest = Manifest::from_bytes(&manifest_bytes).unwrap();
    let decoded: Vec<SnapshotChunk> = chunks
        .iter()
        .map(|c| SnapshotChunk::from_bytes(c).unwrap())
        .collect();

    // Exactly the items last written above L, anchored above it.
    let mut sent_keys = BTreeMap::new();
    let mut sent_amts = BTreeMap::new();
    for chunk in &decoded {
        if let SnapshotChunk::Data {
            flat_kv_pairs,
            amt_versions,
            ..
        } = chunk
        {
            sent_keys.extend(flat_kv_pairs.iter().map(|(k, v, _)| (k.clone(), v.clone())));
            sent_amts.extend(amt_versions.iter().map(|(id, v, _)| (*id, *v)));
        }
    }
    assert!(manifest.anchor_commits.iter().all(|(_, h, _)| *h > 2));
    let (keys, amts, _, _) = full_state(&sender, n);
    let reader = sender.as_reader().unwrap();
    let above = |c: CommitID| reader.commit_height(c).unwrap() > 2;
    let expected_keys: BTreeMap<_, _> = keys
        .iter()
        .filter(|(k, _)| above(reader.get_key_last_modified(n, k).unwrap().unwrap().0))
        .cloned()
        .collect();
    let expected_amts: BTreeMap<_, _> = amts
        .iter()
        .filter(|(id, _)| !id.is_empty())
        .filter(|(id, _)| above(reader.get_amt_last_modified(n, id).unwrap().unwrap().0))
        .map(|(id, p)| (*id, p.version))
        .collect();
    assert_eq!(sent_keys, expected_keys);
    assert_eq!(sent_amts, expected_amts);
    assert!(sent_keys.len() >= 10 && sent_keys.len() * 20 < keys.len());
    drop(reader);
    try_import_onto_base(&main, &manifest_bytes, &chunks).unwrap();

    // Tampering with the data chunks.
    let tamper = |f: &dyn Fn(
        &mut Vec<(Box<[u8]>, crate::lvmt::types::LvmtValue, u32)>,
        &mut Vec<(AmtId, u64, u32)>,
    ) -> bool| {
        let mut changed = false;
        let chunks: Vec<Vec<u8>> = decoded
            .iter()
            .map(|chunk| match chunk.clone() {
                SnapshotChunk::Data {
                    w0_start,
                    w0_end,
                    mut flat_kv_pairs,
                    mut amt_versions,
                } => {
                    changed |= f(&mut flat_kv_pairs, &mut amt_versions);
                    SnapshotChunk::Data {
                        w0_start,
                        w0_end,
                        flat_kv_pairs,
                        amt_versions,
                    }
                    .to_bytes()
                }
                other => other.to_bytes(),
            })
            .collect();
        assert!(changed, "nothing tampered with");
        try_import_onto_base(&main, &manifest_bytes, &chunks)
    };
    let key = |i: u64| u64_to_boxed_u8(i);
    // Leave out a key that existed at L and changed since, and a new one.
    for k in [20, 11, 50] {
        assert_invalid(tamper(&|kvs, _| {
            let before = kvs.len();
            kvs.retain(|(x, _, _)| *x != key(k));
            kvs.len() != before
        }));
    }
    // Send a key as it was at L.
    let at_base = sender
        .as_reader()
        .unwrap()
        .get_key_last_modified(main[1], &key(20))
        .unwrap()
        .unwrap()
        .1;
    assert_invalid(tamper(&|kvs, _| {
        let found = kvs.iter_mut().find(|(x, _, _)| *x == key(20));
        found.map(|(_, v, _)| *v = at_base.clone()).is_some()
    }));
    // Send a key unchanged since L.
    let unchanged = sender
        .as_reader()
        .unwrap()
        .get_key_last_modified(n, &key(1_000_005))
        .unwrap()
        .unwrap()
        .1;
    let w0_of = |k: &[u8]| {
        let d = key_digest(k);
        u16::from_be_bytes([d[0], d[1]])
    };
    let target_w0 = w0_of(&key(1_000_005));
    for (i, chunk) in decoded.iter().enumerate() {
        if let SnapshotChunk::Data {
            w0_start, w0_end, ..
        } = chunk
        {
            if (*w0_start as u32..*w0_end).contains(&(target_w0 as u32)) {
                let mut chunks = chunks.clone();
                let SnapshotChunk::Data {
                    w0_start,
                    w0_end,
                    mut flat_kv_pairs,
                    amt_versions,
                } = chunk.clone()
                else {
                    unreachable!()
                };
                flat_kv_pairs.push((key(1_000_005), unchanged.clone(), 0));
                chunks[i] = SnapshotChunk::Data {
                    w0_start,
                    w0_end,
                    flat_kv_pairs,
                    amt_versions,
                }
                .to_bytes();
                assert_invalid(try_import_onto_base(&main, &manifest_bytes, &chunks));
            }
        }
    }
    // Leave out the AMT of a changed key, or send an unchanged AMT.
    let (amt_of_20, _, _) = sender
        .as_reader()
        .unwrap()
        .get_key_last_modified(n, &key(20))
        .unwrap()
        .unwrap()
        .1
        .allocation
        .amt_info(&key(20));
    assert_invalid(tamper(&|_, amts| {
        let before = amts.len();
        amts.retain(|(id, _, _)| *id != amt_of_20);
        amts.len() != before
    }));
    assert_invalid(tamper(&|_, amts| match amts.first_mut() {
        Some((_, version, _)) => {
            *version -= 1;
            true
        }
        None => false,
    }));

    // The manifest: an anchor at or below L, a wrong MMR node of L's proof.
    let mut m = manifest.clone();
    m.anchor_commits[0].1 = 2;
    assert!(matches!(
        try_import_onto_base(&main, &m.to_bytes(), &chunks),
        Err(LvmtError::SnapshotSync(_))
    ));
    let mut m = manifest.clone();
    for (_, hash) in m.mmr_nodes.iter_mut() {
        hash.0[0] ^= 1;
    }
    assert!(matches!(
        try_import_onto_base(&main, &m.to_bytes(), &chunks),
        Err(LvmtError::SnapshotSync(_))
    ));
}

#[test]
fn test_lvmt_snapshot_sync_incremental_import_of_deep_changes() {
    // Above N, commits writing colliding keys: AMTs below depth 1 change.
    let (mut sender, main) = sender_for_import();
    let (mut twin, _) = sender_for_import();
    let next = commit_on_both(&mut sender, &mut twin, main[4]);
    let q = next[2];
    let (manifest, chunks) = export_on(&sender, q, Some((main[1], 2)));

    let mut receiver = receiver_at_base(&main);
    assert_eq!(import(&mut receiver, &manifest, &chunks), q);
    assert_eq!(full_state(&receiver, q), full_state(&sender, q));
    assert_same_proofs(&sender, &receiver, q);

    // Leave out a changed AMT below depth 1.
    let mut deep_left_out = false;
    let chunks: Vec<Vec<u8>> = chunks
        .iter()
        .map(|c| match SnapshotChunk::from_bytes(c).unwrap() {
            SnapshotChunk::Data {
                w0_start,
                w0_end,
                flat_kv_pairs,
                mut amt_versions,
            } => {
                if let Some(i) = amt_versions.iter().position(|(id, _, _)| id.len() > 1) {
                    amt_versions.remove(i);
                    deep_left_out = true;
                }
                SnapshotChunk::Data {
                    w0_start,
                    w0_end,
                    flat_kv_pairs,
                    amt_versions,
                }
                .to_bytes()
            }
            other => other.to_bytes(),
        })
        .collect();
    assert!(deep_left_out);
    assert_invalid(try_import_onto_base(&main, &manifest, &chunks));
}

/// Where an import is stopped in [`test_lvmt_snapshot_sync_import_survives_a_stop`].
#[derive(Debug, Clone, Copy)]
enum Stop {
    AfterBegin,
    AfterChunks(usize),
    InFinalizeAfterWrite(u8),
}

/// Imports `(manifest, chunks)` into `receiver`, stopped at `stop`, then opens
/// the store again from its databases.
fn import_stopped(receiver: Db, manifest: &[u8], chunks: &[Vec<u8>], stop: Stop) -> Db {
    let mut receiver = receiver;
    let mut session = receiver.begin_import(manifest, &AMT).unwrap();
    let applied = match stop {
        Stop::AfterBegin => 0,
        Stop::AfterChunks(k) => k,
        Stop::InFinalizeAfterWrite(_) => chunks.len(),
    };
    for chunk in &chunks[..applied] {
        session.apply_chunk(&receiver, chunk, &AMT).unwrap();
    }
    if let Stop::InFinalizeAfterWrite(n) = stop {
        crate::lvmt::snapshot_import::STOP_AFTER_WRITE.with(|s| s.set(Some(n)));
        assert!(session.finalize(&mut receiver).is_err());
        crate::lvmt::snapshot_import::STOP_AFTER_WRITE.with(|s| s.set(None));
    }
    let (historical, pending) = (receiver.historical_db.clone(), receiver.pending_db.clone());
    drop(receiver);
    Db::new(historical, pending).unwrap()
}

#[test]
fn test_lvmt_snapshot_sync_import_survives_a_stop() {
    let (sender, main) = sender_for_import();
    let n = main[4];
    let l = (main[1], 2);
    let (incremental, incremental_chunks) = export_on(&sender, n, Some(l));
    let (full, full_chunks) = export_with(&sender, n, IMPORT_BUDGET);
    let at_l = full_state(&sender, main[1]);

    // While the chunks are written above the tip, the state at the tip and at
    // the pending commit on it reads as before.
    {
        let mut receiver = receiver_at_base(&main);
        let pending_before = full_state(&receiver, main[2]);
        let mut session = receiver.begin_import(&incremental, &AMT).unwrap();
        for chunk in &incremental_chunks {
            session.apply_chunk(&receiver, chunk, &AMT).unwrap();
        }
        assert_eq!(full_state(&receiver, main[1]), at_l);
        assert_eq!(full_state(&receiver, main[2]), pending_before);
        assert!(!receiver
            .as_reader()
            .unwrap()
            .query_commit_existence(&n)
            .unwrap());
        session.finalize(&mut receiver).unwrap();
        assert_eq!(full_state(&receiver, n), full_state(&sender, n));
    }

    let half = incremental_chunks.len() / 2;
    for stop in [
        Stop::AfterBegin,
        Stop::AfterChunks(half),
        Stop::AfterChunks(incremental_chunks.len()),
        Stop::InFinalizeAfterWrite(1),
        Stop::InFinalizeAfterWrite(2),
    ] {
        // Onto the tip: back at L, or done.
        let mut receiver = import_stopped(
            receiver_at_base(&main),
            &incremental,
            &incremental_chunks,
            stop,
        );
        let done = matches!(stop, Stop::InFinalizeAfterWrite(2));
        let r = receiver.as_reader().unwrap();
        if done {
            assert_eq!(r.historical_tip().unwrap(), Some((n, 5)), "{stop:?}");
        } else {
            assert_eq!(r.historical_tip().unwrap(), Some(l), "{stop:?}");
            assert!(!r.query_commit_existence(&n).unwrap());
            // Opening removed what the import had written above the tip.
            for h in 3..=5 {
                let changes = r
                    .key_value_reader()
                    .get_historical_changes_by_number(h, Box::from(&[][..]))
                    .unwrap();
                assert!(changes.is_empty(), "{stop:?}: changes at {h}");
            }
            drop(r);
            assert_eq!(receiver.import_marker().unwrap(), None);
            assert_eq!(full_state(&receiver, main[1]), at_l, "{stop:?}");
            assert_eq!(import(&mut receiver, &incremental, &incremental_chunks), n);
        }
        assert_eq!(full_state(&receiver, n), full_state(&sender, n), "{stop:?}");
        assert_same_proofs(&sender, &receiver, n);

        // Into an empty store: back to empty, or done.
        let mut receiver = import_stopped(new_db(), &full, &full_chunks, stop);
        let tip = receiver.as_reader().unwrap().historical_tip().unwrap();
        if done {
            assert_eq!(tip, Some((n, 5)), "{stop:?}");
        } else {
            assert_eq!(tip, None, "{stop:?}");
            assert_eq!(receiver.import_marker().unwrap(), None);
            let changes = receiver
                .as_reader()
                .unwrap()
                .key_value_reader()
                .get_historical_changes_by_number(0, Box::from(&[][..]))
                .unwrap();
            assert!(changes.is_empty(), "{stop:?}");
            assert_eq!(import(&mut receiver, &full, &full_chunks), n);
        }
        assert_eq!(full_state(&receiver, n), full_state(&sender, n), "{stop:?}");
    }

    // A session whose import was given up is refused at finalize.
    let mut receiver = receiver_at_base(&main);
    let mut session = receiver.begin_import(&incremental, &AMT).unwrap();
    for chunk in &incremental_chunks {
        session.apply_chunk(&receiver, chunk, &AMT).unwrap();
    }
    assert!(receiver.abort_import().unwrap());
    assert_eq!(
        sync_err(session.finalize(&mut receiver)),
        SnapshotSyncError::ImportNotInProgress
    );
    assert_eq!(full_state(&receiver, main[1]), at_l);
}

/// Two stores with the commits of [`prefix_of_sender`] up to `main[k - 1]`,
/// historical up to `main[k - 6]`.
fn twins(k: usize) -> (Db, Db, CommitID, Vec<CommitID>) {
    let (mut a, _, first, main) = prefix_of_sender(k);
    let (mut b, _, _, _) = prefix_of_sender(k);
    for db in [&mut a, &mut b] {
        db.confirmed_pending_to_history_with_commit_id(main[k - 5])
            .unwrap();
    }
    (a, b, first, main)
}

/// The number of key-value change rows below height `floor`.
fn rows_below(db: &Db, floor: u64) -> usize {
    let r = db.as_reader().unwrap();
    (0..floor)
        .map(|h| {
            r.key_value_reader()
                .get_historical_changes_by_number(h, Box::from(&[][..]))
                .unwrap()
                .len()
        })
        .sum()
}

#[test]
fn test_lvmt_history_gc_keeps_the_state_from_the_floor() {
    let (mut db, mut twin, first, main) = twins(40);
    // main[i] is at height i + 1; the historical tip is main[34], at 35.
    assert_eq!(
        db.as_reader().unwrap().historical_tip().unwrap(),
        Some((main[34], 35))
    );
    assert_eq!(db.history_floor().unwrap(), 0);

    assert_eq!(db.gc_history(20).unwrap(), 20);
    assert_eq!(db.history_floor().unwrap(), 20);
    {
        let r = db.as_reader().unwrap();
        for c in [first, main[0], main[10], main[17]] {
            assert!(!r.query_commit_existence(&c).unwrap());
            assert_eq!(r.get_state_root(c).unwrap(), None);
        }
        assert_eq!(
            r.readable_range_of(&main[19]).unwrap(),
            Some((20, u64::MAX))
        );
    }
    for c in &main[19..35] {
        assert_eq!(full_state(&db, *c), full_state(&twin, *c));
    }
    for c in [main[19], main[26], main[34], main[38]] {
        assert_same_proofs(&twin, &db, c);
        assert_eq!(
            db.as_reader().unwrap().get_root_leaf_versions(c).unwrap(),
            twin.as_reader().unwrap().get_root_leaf_versions(c).unwrap()
        );
    }

    // Below the floor, exactly the last version at or below it of every key.
    let (keys, _, _, _) = full_state(&twin, main[19]);
    let r = twin.as_reader().unwrap();
    let expected = keys
        .iter()
        .filter(|(k, _)| {
            let (c, _) = r.get_key_last_modified(main[19], k).unwrap().unwrap();
            r.commit_height(c).unwrap() < 20
        })
        .count();
    drop(r);
    assert_eq!(rows_below(&db, 20), expected);
    assert!(rows_below(&twin, 20) > expected);

    // Collecting in steps leaves the same.
    let (mut stepped, _, _, _) = twins(40);
    assert_eq!(stepped.gc_history(7).unwrap(), 7);
    assert_eq!(stepped.gc_history(5).unwrap(), 7);
    assert_eq!(stepped.gc_history(20).unwrap(), 20);
    assert_eq!(rows_below(&stepped, 20), expected);
    for c in [main[19], main[30]] {
        assert_eq!(full_state(&stepped, c), full_state(&twin, c));
        assert_same_proofs(&twin, &stepped, c);
    }

    // The chain goes on the same.
    let next = commit_on_both(&mut twin, &mut db, main[39]);
    for s in [&mut twin, &mut db] {
        s.confirmed_pending_to_history_with_commit_id(next[2])
            .unwrap();
    }
    assert_eq!(db.gc_history(37).unwrap(), 37);
    for c in [main[36], main[39], next[1]] {
        assert_eq!(full_state(&db, c), full_state(&twin, c));
        assert_same_proofs(&twin, &db, c);
    }
    // Not above the historical tip.
    let tip = db.as_reader().unwrap().historical_tip().unwrap().unwrap().1;
    assert_eq!(db.gc_history(u64::MAX).unwrap(), tip);
}

#[test]
fn test_lvmt_history_gc_pins_and_imports() {
    let (mut db, _, _, main) = twins(30);
    let pin = db.pin_export(12);
    assert_eq!(db.gc_history(20).unwrap(), 12);
    drop(pin);
    assert_eq!(db.gc_history(20).unwrap(), 20);

    // Refused while an import is written.
    let (sender, smain) = sender_for_import();
    let (manifest, _) = export_on(&sender, smain[4], Some((smain[1], 2)));
    let mut receiver = receiver_at_base(&smain);
    let session = receiver.begin_import(&manifest, &AMT).unwrap();
    assert_eq!(
        receiver.gc_history(2),
        Err(StorageError::HistoryGc("an import is being written").into())
    );
    session.abort(&mut receiver).unwrap();
}

#[test]
fn test_lvmt_history_gc_then_export() {
    let (mut db, twin, _, main) = twins(40);
    db.gc_history(20).unwrap();

    // A full snapshot of a commit above the floor.
    let (manifest, chunks) = export_with(&db, main[25], IMPORT_BUDGET);
    let mut receiver = new_db();
    assert_eq!(import(&mut receiver, &manifest, &chunks), main[25]);
    assert_eq!(full_state(&receiver, main[25]), full_state(&twin, main[25]));
    assert_same_proofs(&twin, &receiver, main[25]);

    // An incremental one for a receiver whose tip is below the floor (height 10).
    let (mut receiver, _, _, _) = prefix_of_sender(12);
    receiver
        .confirmed_pending_to_history_with_commit_id(main[10])
        .unwrap();
    let l = (main[9], 10);
    assert_eq!(
        receiver.as_reader().unwrap().historical_tip().unwrap(),
        Some(l)
    );
    let (manifest, chunks) = export_on(&db, main[29], Some(l));
    assert_eq!(import(&mut receiver, &manifest, &chunks), main[29]);
    assert_eq!(full_state(&receiver, main[29]), full_state(&twin, main[29]));
    assert_same_proofs(&twin, &receiver, main[29]);
}

#[test]
fn test_lvmt_history_gc_across_an_imported_gap() {
    let (mut sender, main) = sender_for_import();
    let n = main[4];
    let (manifest, chunks) = export_on(&sender, n, Some((main[1], 2)));
    let mut receiver = receiver_at_base(&main);
    import(&mut receiver, &manifest, &chunks);
    let next = commit_on_both(&mut sender, &mut receiver, n);
    for s in [&mut sender, &mut receiver] {
        s.confirmed_pending_to_history_with_commit_id(next[2])
            .unwrap();
    }
    // The floor in the gap, then above N.
    assert_eq!(receiver.gc_history(4).unwrap(), 4);
    assert_eq!(receiver.history_floor().unwrap(), 5);
    assert_same_proofs(&sender, &receiver, n);
    assert_eq!(receiver.gc_history(6).unwrap(), 6);
    for c in [next[0], next[1]] {
        assert_eq!(full_state(&receiver, c), full_state(&sender, c));
        assert_same_proofs(&sender, &receiver, c);
    }
    assert!(!receiver
        .as_reader()
        .unwrap()
        .query_commit_existence(&n)
        .unwrap());
}

type Reader = crate::lvmt::HistoricalReader<
    WrappedInMemoryDb<HistoricalTableName>,
    WrappedInMemoryDb<PendingTableName>,
>;

/// The manifest and every chunk of the snapshot of `n` for a receiver whose
/// historical tip is `base`, through a historical reader.
fn historical_export(
    reader: &Reader,
    n: CommitID,
    base: Option<(CommitID, u64)>,
) -> (Vec<u8>, Vec<Vec<u8>>) {
    let export = reader
        .prepare_snapshot_with_base(n, base, IMPORT_BUDGET)
        .unwrap();
    let manifest_bytes = export.manifest_bytes(MAX_MANIFEST).unwrap();
    let chunks = export
        .manifest()
        .chunk_id_bytes()
        .iter()
        .map(|id| reader.load_chunk(&export, id, 2 * IMPORT_BUDGET).unwrap())
        .collect();
    (manifest_bytes, chunks)
}

/// A pause on the calling thread at a test hook: returns the hook, a receiver
/// told when it is reached, and a sender that ends it (move it into the
/// scope's closure, so that a failing check drops it and the pause ends).
fn pause() -> (
    impl FnOnce() + 'static,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (reached_tx, reached_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let hook = move || {
        reached_tx.send(()).unwrap();
        // Also ends when the test fails and drops the sender.
        let _ = resume_rx.recv();
    };
    (hook, reached_rx, resume_tx)
}

/// Through a historical reader, the exports of historical commits (below the
/// tip and at it, full and with a base) are the store's, byte for byte; a
/// pending commit is not found.
#[test]
fn test_lvmt_historical_reader_exports_as_the_store_does() {
    let (db, _, _, main) = twins(40);
    // main[i] is at height i + 1; the historical tip is main[34].
    let reader = db.historical_reader();
    for (n, base) in [
        (main[20], None),
        (main[30], Some((main[10], 11))),
        (main[34], None),
        (main[34], Some((main[20], 21))),
    ] {
        assert_eq!(historical_export(&reader, n, base), export_on(&db, n, base));
    }
    assert_eq!(
        sync_err(reader.prepare_snapshot(main[36], IMPORT_BUDGET)),
        SnapshotSyncError::CommitNotFound(main[36])
    );
}

/// While a historical reader prepares an export, the store commits and
/// confirms (its tip moves past the exported commit's), GC does nothing, and
/// truncations and imports are refused; the export is the one prepared before,
/// and imports. Then GC goes on.
#[test]
fn test_lvmt_historical_reader_prepares_while_the_store_goes_on() {
    let (mut db, mut chain, _, main) = prefix_of_sender(40);
    db.confirmed_pending_to_history_with_commit_id(main[35])
        .unwrap();
    let (n, base) = (main[30], Some((main[10], 11)));
    let expected = export_on(&db, n, base);
    let _pin = db.pin_export(31);
    let reader = db.historical_reader();

    let (hook, reached, resume) = pause();
    let exported = std::thread::scope(|scope| {
        let resume = resume;
        let preparing = scope.spawn(|| {
            super::super::export_reader::test_hooks::set_mid_preparation(hook);
            historical_export(&reader, n, base)
        });
        reached.recv().unwrap();

        let next = chain.chain(&mut db, Some(main[39]), 5);
        db.confirmed_pending_to_history_with_commit_id(next[2])
            .unwrap();
        assert_eq!(
            db.as_reader().unwrap().historical_tip().unwrap(),
            Some((next[1], 42))
        );
        assert_eq!(db.gc_history(25).unwrap(), 0);
        assert_eq!(db.history_floor().unwrap(), 0);
        assert_eq!(
            sync_err(db.truncate_history(20)),
            SnapshotSyncError::ExportBeingPrepared
        );
        assert_eq!(
            sync_err(db.begin_import(&expected.0, &AMT)),
            SnapshotSyncError::ExportBeingPrepared
        );

        resume.send(()).unwrap();
        preparing.join().unwrap()
    });
    assert_eq!(exported, expected);
    assert_eq!(db.gc_history(25).unwrap(), 25);

    let (mut receiver, _, _, _) = prefix_of_sender(12);
    receiver
        .confirmed_pending_to_history_with_commit_id(main[11])
        .unwrap();
    assert_eq!(import(&mut receiver, &exported.0, &exported.1), n);
    assert_eq!(full_state(&receiver, n), full_state(&db, n));
}

/// The import steps of a store are refused while it prepares an export: an
/// import session begun before goes on after.
#[test]
fn test_lvmt_import_steps_refused_while_preparing() {
    let (sender, smain) = sender_for_import();
    let (manifest, chunks) = export_on(&sender, smain[4], Some((smain[1], 2)));
    let mut receiver = receiver_at_base(&smain);
    let mut session = receiver.begin_import(&manifest, &AMT).unwrap();
    // The receiver exports its own historical commit meanwhile.
    let reader = receiver.historical_reader();

    let (hook, reached, resume) = pause();
    std::thread::scope(|scope| {
        let resume = resume;
        let preparing = scope.spawn(|| {
            super::super::export_reader::test_hooks::set_mid_preparation(hook);
            reader.prepare_snapshot(smain[0], IMPORT_BUDGET).unwrap()
        });
        reached.recv().unwrap();
        assert_eq!(
            sync_err(session.apply_chunk(&receiver, &chunks[0], &AMT)),
            SnapshotSyncError::ExportBeingPrepared
        );
        assert_eq!(
            sync_err(receiver.abort_import()),
            SnapshotSyncError::ExportBeingPrepared
        );
        resume.send(()).unwrap();
        preparing.join().unwrap();
    });
    for chunk in &chunks {
        session.apply_chunk(&receiver, chunk, &AMT).unwrap();
    }
    assert_eq!(session.finalize(&mut receiver).unwrap(), smain[4]);
}

/// A truncation waits for the chunk being loaded, which is the one loaded
/// before; after it removed the exported commit, loading fails.
#[test]
fn test_lvmt_truncation_waits_for_a_chunk_load() {
    let (mut db, _, _, main) = twins(40);
    let n = main[30];
    let reader = db.historical_reader();
    let export = reader.prepare_snapshot(n, IMPORT_BUDGET).unwrap();
    let id = export.manifest().chunk_id_bytes().pop().unwrap();
    let expected = reader.load_chunk(&export, &id, 2 * IMPORT_BUDGET).unwrap();

    let (hook, reached, resume) = pause();
    std::thread::scope(|scope| {
        let resume = resume;
        let loading = scope.spawn(|| {
            super::super::export_reader::test_hooks::set_mid_load(hook);
            reader.load_chunk(&export, &id, 2 * IMPORT_BUDGET).unwrap()
        });
        reached.recv().unwrap();
        let (done_tx, done) = std::sync::mpsc::channel();
        let db = &mut db;
        let truncating = scope.spawn(move || {
            let result = db.truncate_history(20);
            done_tx.send(()).unwrap();
            result
        });
        assert!(done
            .recv_timeout(std::time::Duration::from_millis(200))
            .is_err());
        resume.send(()).unwrap();
        assert_eq!(loading.join().unwrap(), expected);
        truncating.join().unwrap().unwrap();
    });
    assert_eq!(
        sync_err(reader.load_chunk(&export, &id, 2 * IMPORT_BUDGET)),
        SnapshotSyncError::CommitNotFound(n)
    );
}

/// The process-wide pauses of the `test-hooks` feature: a truncation made
/// while a preparation pauses is refused, one made while a load pauses waits.
#[cfg(feature = "test-hooks")]
#[test]
fn test_lvmt_export_pauses() {
    use std::time::{Duration, Instant};

    use crate::lvmt::export_pauses;

    let (mut db, _, _, main) = twins(40);
    let n = main[30];
    let reader = db.historical_reader();
    let export = reader.prepare_snapshot(n, IMPORT_BUDGET).unwrap();
    let id = export.manifest().chunk_id_bytes().pop().unwrap();

    export_pauses::set_preparation_pause(Duration::from_millis(500));
    std::thread::scope(|scope| {
        let preparing = scope.spawn(|| reader.prepare_snapshot(n, IMPORT_BUDGET).unwrap());
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            // At the historical tip (height 35): removes nothing but the pending part.
            match db.truncate_history(35) {
                Err(LvmtError::SnapshotSync(SnapshotSyncError::ExportBeingPrepared)) => break,
                Ok(()) if Instant::now() < deadline => {}
                other => panic!("no refusal before the deadline: {other:?}"),
            }
        }
        preparing.join().unwrap();
    });
    export_pauses::set_preparation_pause(Duration::ZERO);

    export_pauses::set_load_pause(Duration::from_millis(500));
    std::thread::scope(|scope| {
        let loading = scope.spawn(|| reader.load_chunk(&export, &id, 2 * IMPORT_BUDGET).unwrap());
        std::thread::sleep(Duration::from_millis(100));
        let start = Instant::now();
        db.truncate_history(20).unwrap();
        assert!(start.elapsed() >= Duration::from_millis(250));
        loading.join().unwrap();
    });
    export_pauses::set_load_pause(Duration::ZERO);
}

/// Reopening the store after an import (or a truncation) logs one INFO line;
/// clearing the pending db after a failed recovery logs a WARN per schema.
#[test]
fn test_lvmt_pending_reset_log_levels() {
    super::thread_log::start();
    let (sender, main) = sender_for_import();
    let (manifest, chunks) = export(&sender, main[0]);
    let mut receiver = new_db();
    import(&mut receiver, &manifest, &chunks);
    // At the tip: removes nothing but the pending part.
    let (_, tip_height) = receiver
        .as_reader()
        .unwrap()
        .historical_tip()
        .unwrap()
        .unwrap();
    receiver.truncate_history(tip_height).unwrap();
    assert_eq!(
        super::thread_log::levels_of("Reopening the store on its historical tip"),
        vec![log::Level::Info; 2]
    );
    assert!(super::thread_log::levels_of("Clearing all pending data").is_empty());

    Db::from_bootstrap(
        receiver.historical_db.clone(),
        receiver.pending_db.clone(),
        super::super::example::ClearPending::AfterFailedRecovery,
    )
    .unwrap();
    assert_eq!(
        super::thread_log::levels_of("Clearing all pending data"),
        vec![log::Level::Warn; 3]
    );
}
