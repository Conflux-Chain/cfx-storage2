//! Receiver side of the snapshot sync: verifies the manifest and every chunk,
//! and writes the imported commit. Formats in [`super::snapshot_sync`].
//!
//! Trust starts at the manifest header, which conflux-rust checks against
//! consensus. From there:
//!
//! - **manifest** ([`LvmtStorage::begin_import`]): the state root parts hash to
//!   the state root; the parent MMR peaks bag to the `hroot`; the root leaf
//!   versions commit to the root commitment; every anchor commit other than `N`
//!   is a strict ancestor whose state root (of its parts) is proven in the
//!   `hroot` by the MMR nodes; the chunk list covers every anchor commit with
//!   parts `0..k` and the `w0` range `[0, 65536)` with data chunks.
//! - **anchor chunk**: every node's parent is in the chunk with this node's hash
//!   at its position, and the root hashes to the anchor commit's auth-change
//!   root. Parts of one commit are merged.
//! - **base** (the receiver's historical tip `L`, if not empty): it is the
//!   store's tip, its state root (read locally) is proven in the `hroot` by the
//!   MMR nodes, and every anchor commit is above it. Only the items last
//!   written above `L` are sent; the others are in the store, as at `N`.
//! - **data chunk** (once the anchor commits it uses are complete): every
//!   non-root AMT of the range last written above `L` is given with its
//!   version, newer than at `L`; a depth-1 AMT is given iff its root leaf
//!   version differs from its version at `L`. Each given AMT's commitment is
//!   recomputed: the one at `L` (none without a base) plus, per changed slot
//!   (the given keys and child AMTs), the version difference times the slot's
//!   basis; `(AMT, commitment)` must be in its anchor commit's tree, as must
//!   every `(key, value)`. Every deeper AMT's parent must be there, and every
//!   key's AMT; a key keeps its allocation, a new key takes the next free slot.
//!   So a missing, extra or stale key or AMT changes a recomputed commitment,
//!   or a version, and is refused.
//!
//! Writing. [`LvmtStorage::begin_import`] records the import in the historical
//! db ([`ImportMarker`]). Each verified chunk is written at once: an anchor
//! chunk's nodes into the auth-change tree of its commit (the session keeps
//! only the internal nodes and the item hashes of the leaf nodes, 32 bytes per
//! item), a data chunk's key-values and AMT nodes at the heights of their
//! anchor commits, so that the commit a proof finds as an item's last writer
//! is the one whose tree holds it, and the slot allocations of its leaves at
//! `N`. All of this is above the historical tip, where nothing refers to it;
//! reads at the tip and the pending commits are not affected (a read at the
//! tip that meets a version above it in a key's latest index record falls back
//! to the lookup of an older version). [`ImportSession::finalize`] then
//! writes, in one batch, the id rows of the anchor commits and of `N`, the root
//! AMT at `N`, the anchor commits' state root parts ([`AnchorCommitTable`]),
//! the MMR nodes their proofs need ([`MmrNodeTable`]), the readable ranges
//! ([`ReadableRangeSchema`]: up to the base, and from `N`; the gap between
//! holds only the items `N` needs), and removes the marker. A stop before that
//! batch leaves the marker: opening the store removes everything above the base
//! ([`LvmtStorage::abort_import`]). Then the pending part is dropped and the
//! store reopened so that the next commit is a child of `N`.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
};

use amt::AmtParams;
use nonempty::NonEmpty;

use crate::lvmt::table_name::{HistoricalTableName, PendingTableName, ReadableRangeSchema};
use crate::{
    backends::{
        serde::{Decode, Encode},
        DatabaseTrait, TableRead, TableSchema, WriteSchemaTrait,
    },
    errors::{DecResult, DecodeError},
    lvmt::types::{AllocationKeyInfo, KEY_SLOT_SIZE},
    lvmt::{Result, SnapshotSyncError},
    middlewares::{
        confirm_ids_to_history, confirm_maps_at_heights_to_history, confirm_maps_to_history,
        CommitID, KeyValueStoreBulks,
    },
    traits::{KeyValueStoreBulksTrait, KeyValueStoreRead},
    StorageError,
};

use super::{
    auth_changes::{amt_change_hash, key_value_hash, AuthChangeTable},
    checkpoint::ROOT_LEAF_COUNT,
    crypto::{CurveGroup, Fr, G1Aff, VariableBaseMSM, G1, PE},
    example::LvmtStorage,
    mmr::{bag_peaks, peak_positions, MmrEntry, MmrNodeKey, MmrNodeTable, MmrProof, MmrTable},
    snapshot_sync::{
        malformed, Applied, ChunkId, Manifest, ManifestHeader, SnapshotChunk, W0_COUNT,
    },
    state_root::{AnchorCommitTable, StateRootTable},
    table_schema::{AmtNodes, FlatKeyValue, SlotAllocations},
    types::{AmtId, AuthChangeKey, AuthChangeNode, CurvePoint, CurvePointWithVersion, LvmtValue},
};

/// The changed slots of an AMT: `(leaf, slot) → (old version, new version)`.
type SlotChanges = BTreeMap<(u16, usize), (u64, u64)>;

/// The new keys of a leaf, with their slots.
type NewKeys = Vec<(u8, Box<[u8]>)>;

/// Items to write, by the height they are written at.
type ItemsByHeight<K, V> = BTreeMap<u64, HashMap<K, V>>;

/// MMR nodes by `(level, index)`.
type MmrNodes = Vec<((u32, u64), ethereum_types::H256)>;

/// The import being written above the historical tip: its base (the tip) and
/// `N`, with their heights. Written by [`LvmtStorage::begin_import`], removed
/// in the batch that makes `N` readable; while it is there, the items written
/// so far are above the tip and nothing refers to them, and opening the store
/// removes them ([`LvmtStorage::abort_import`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportMarker {
    pub base: Option<(CommitID, u64)>,
    pub commit: (CommitID, u64),
}

impl Encode for ImportMarker {
    fn encode(&self) -> Cow<[u8]> {
        let mut out = vec![];
        let mut push = |(id, height): (CommitID, u64)| {
            out.extend_from_slice(id.as_bytes());
            out.extend_from_slice(&height.to_be_bytes());
        };
        push(self.commit);
        if let Some(base) = self.base {
            push(base);
        }
        Cow::Owned(out)
    }
}

impl Decode for ImportMarker {
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        let pair = |b: &[u8]| {
            (
                CommitID::from_slice(&b[..32]),
                u64::from_be_bytes(b[32..40].try_into().unwrap()),
            )
        };
        match input.len() {
            40 => Ok(Cow::Owned(Self {
                base: None,
                commit: pair(input),
            })),
            80 => Ok(Cow::Owned(Self {
                base: Some(pair(&input[40..])),
                commit: pair(input),
            })),
            _ => Err(DecodeError::IncorrectLength),
        }
    }
}

/// `0 → ImportMarker`, in the historical db.
#[derive(Clone, Copy)]
pub struct ImportInProgressTable;

impl TableSchema for ImportInProgressTable {
    type TableName = HistoricalTableName;
    const NAME: HistoricalTableName = HistoricalTableName::ImportInProgress;
    type Key = u64;
    type Value = ImportMarker;
}

// Test hook: makes `ImportSession::finalize` stop (with an error) right after
// its write number `n` (1: the pending db, 2: the historical db).
#[cfg(test)]
thread_local! {
    pub(crate) static STOP_AFTER_WRITE: std::cell::Cell<Option<u8>> = const { std::cell::Cell::new(None) };
}

fn stop_point(_n: u8) -> Result<()> {
    #[cfg(test)]
    if STOP_AFTER_WRITE.with(|s| s.get()) == Some(_n) {
        return Err(StorageError::DbInitError(format!("stopped after write {_n}")).into());
    }
    Ok(())
}

/// Slot of an AMT leaf holding the version of the child AMT.
const CHILD_SLOT: usize = 5;

/// Deepest allocation: the AMT node id `amt id ‖ leaf` has at most 16 words.
const MAX_ALLOCATION_DEPTH: u8 = 15;

fn invalid(what: &'static str) -> super::LvmtError {
    SnapshotSyncError::Invalid(what).into()
}

/// The commitment of an AMT whose leaves hold `leaves[index][slot]`.
fn commitment(pp: &AmtParams<PE>, leaves: &BTreeMap<u16, [u64; 6]>) -> G1Aff {
    let mut bases = vec![];
    let mut scalars = vec![];
    for (index, slots) in leaves {
        let powers = pp.get_basis_power_at(*index as usize);
        for (slot, version) in slots.iter().enumerate() {
            if *version > 0 {
                bases.push(powers[slot]);
                scalars.push(Fr::from(*version));
            }
        }
    }
    G1::msm(&bases, &scalars)
        .expect("as many scalars as bases")
        .into_affine()
}

impl<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>> LvmtStorage<D, P> {
    /// Checks that the base of `manifest` is this store's historical tip `L`
    /// (both `None` for an empty store) and, if any, that `L` is an ancestor of
    /// `N`: its state root, read locally, is proven in `N`'s hroot by the
    /// manifest's MMR nodes.
    ///
    /// Returns the MMR nodes on `L`'s path in `N`'s MMR, computed from `L`'s
    /// state root: with the siblings, what proofs at `N` and later need of the
    /// nodes created between `L` and `N` (any node containing `L` and an
    /// earlier leaf is on this path).
    fn check_base(&self, manifest: &Manifest) -> Result<MmrNodes> {
        let reader = self.as_reader()?;
        let tip = reader.historical_tip()?;
        if manifest.base != tip {
            return Err(SnapshotSyncError::BaseIsNotTheTip {
                base: manifest.base,
                tip,
            }
            .into());
        }
        let Some((l, l_height)) = tip else {
            return Ok(vec![]);
        };
        let header = &manifest.header;
        if l_height >= header.height {
            return Err(SnapshotSyncError::BaseNotAncestor.into());
        }
        let state_root = reader
            .get_state_root(l)?
            .ok_or(StorageError::StateUnavailable(l))?;
        let mmr_nodes: BTreeMap<(u32, u64), _> = manifest.mmr_nodes.iter().copied().collect();
        let siblings = MmrProof::sibling_positions(header.height, l_height)
            .expect("l_height < N's height")
            .iter()
            .map(|position| mmr_nodes.get(position).copied())
            .collect::<Option<Vec<_>>>()
            .ok_or(invalid("missing MMR node"))?;
        let proof = MmrProof {
            leaf_count: header.height,
            leaf_index: l_height,
            siblings,
            peaks: manifest.parent_mmr_peaks.clone(),
        };
        if !proof.verify(&manifest.state_root_parts.hroot, &state_root) {
            return Err(SnapshotSyncError::BaseNotAncestor.into());
        }
        // Only the items last written above L are sent: their anchors are
        // above it. The others are in the store, the same as at N.
        if manifest
            .anchor_commits
            .iter()
            .any(|(_, h, _)| *h <= l_height)
        {
            return Err(invalid("anchor commit not above the base"));
        }
        Ok(proof.path_nodes(&state_root))
    }

    /// Starts importing the snapshot described by an encoded manifest, after
    /// verifying it (see the module docs). The manifest's base must be the
    /// store's historical tip `L` (`None` for an empty store) and an ancestor of
    /// `N`; `N` goes on top of `L`, and the pending part is dropped at
    /// [`ImportSession::finalize`].
    ///
    /// An unfinished import is removed first. From here on, the chunks are
    /// written as they are applied; until [`ImportSession::finalize`], a stop
    /// (or [`LvmtStorage::abort_import`]) takes the store back to `L`.
    ///
    /// This and every other import step are refused with
    /// [`SnapshotSyncError::ExportBeingPrepared`] while a
    /// [`super::HistoricalReader`] prepares an export, and wait for the chunks
    /// it loads (see [`super::export_reader`]).
    pub fn begin_import(&mut self, manifest: &[u8], pp: &AmtParams<PE>) -> Result<ImportSession> {
        let _writing = self.export_gate.begin_exclusive()?;
        self.abort_import_unguarded()?;
        let manifest = Manifest::from_bytes(manifest)?;
        verify_manifest(&manifest, pp)?;
        self.check_base(&manifest)?;

        let mut position = HashMap::with_capacity(manifest.chunks.len());
        for (i, id) in manifest.chunks.iter().enumerate() {
            if position.insert(*id, i).is_some() {
                return Err(malformed("duplicate chunk id"));
            }
        }
        let mut parts: Vec<Vec<u32>> = vec![vec![]; manifest.anchor_commits.len()];
        let mut data_ranges = vec![];
        for id in &manifest.chunks {
            match *id {
                ChunkId::Anchor { commit_index, part } => parts
                    .get_mut(commit_index as usize)
                    .ok_or(malformed("anchor chunk of an unknown commit"))?
                    .push(part),
                ChunkId::Data { w0_start, w0_end } => data_ranges.push((w0_start as u32, w0_end)),
            }
        }
        for commit_parts in &mut parts {
            commit_parts.sort();
            if commit_parts.is_empty()
                || commit_parts.iter().enumerate().any(|(i, p)| *p != i as u32)
            {
                return Err(invalid("anchor parts of a commit are not 0..k"));
            }
        }
        data_ranges.sort();
        let mut next = 0;
        for (start, end) in data_ranges {
            if start != next {
                return Err(invalid("data chunks do not cover the w0 range once"));
            }
            next = end;
        }
        if next != W0_COUNT {
            return Err(invalid("data chunks do not cover the w0 range once"));
        }

        let marker = ImportMarker {
            base: manifest.base,
            commit: (manifest.header.commit_id, manifest.header.height),
        };
        let write_schema = D::write_schema();
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), Some(Cow::Owned(marker))));
        self.historical_db.commit(write_schema)?;

        Ok(ImportSession {
            applied: vec![false; manifest.chunks.len()],
            position,
            anchor_parts_missing: parts.iter().map(|p| p.len() as u32).collect(),
            anchor_internal_nodes: vec![HashMap::new(); manifest.anchor_commits.len()],
            anchor_items: vec![HashSet::new(); manifest.anchor_commits.len()],
            manifest,
        })
    }

    /// The import being written, if any.
    pub(super) fn import_marker(&self) -> Result<Option<ImportMarker>> {
        Ok(self
            .historical_db
            .view::<ImportInProgressTable>()?
            .get(&0)?
            .map(|m| m.into_owned()))
    }
}

fn verify_manifest(manifest: &Manifest, pp: &AmtParams<PE>) -> Result<()> {
    let header = &manifest.header;
    let parts = &manifest.state_root_parts;
    if parts.state_root() != header.state_root {
        return Err(invalid("state root parts"));
    }
    if manifest.parent_mmr_peaks.len() != header.height.count_ones() as usize
        || bag_peaks(header.height, &manifest.parent_mmr_peaks) != parts.hroot
    {
        return Err(invalid("parent MMR peaks"));
    }
    if manifest.root_leaf_versions.len() != ROOT_LEAF_COUNT {
        return Err(invalid("root leaf versions"));
    }
    let root_leaves: BTreeMap<u16, [u64; 6]> = manifest
        .root_leaf_versions
        .iter()
        .enumerate()
        .filter(|(_, v)| **v > 0)
        .map(|(i, v)| {
            let mut slots = [0; 6];
            slots[CHILD_SLOT] = *v;
            (i as u16, slots)
        })
        .collect();
    if commitment(pp, &root_leaves) != *parts.root_commitment.point.affine() {
        return Err(invalid("root leaf versions"));
    }

    let mmr_nodes: BTreeMap<(u32, u64), _> = manifest.mmr_nodes.iter().copied().collect();
    let mut previous_height = None;
    for (c, height, c_parts) in &manifest.anchor_commits {
        if previous_height >= Some(*height) {
            return Err(invalid("anchor commits not in increasing height"));
        }
        previous_height = Some(*height);
        if *c == header.commit_id {
            if *height != header.height || c_parts != parts {
                return Err(invalid("N as an anchor commit"));
            }
            continue;
        }
        if *height >= header.height {
            return Err(invalid("anchor commit not below N"));
        }
        let siblings = MmrProof::sibling_positions(header.height, *height)
            .expect("height < N's height")
            .iter()
            .map(|position| mmr_nodes.get(position).copied())
            .collect::<Option<Vec<_>>>()
            .ok_or(invalid("missing MMR node"))?;
        let proof = MmrProof {
            leaf_count: header.height,
            leaf_index: *height,
            siblings,
            peaks: manifest.parent_mmr_peaks.clone(),
        };
        if !proof.verify(&parts.hroot, &c_parts.state_root()) {
            return Err(invalid("anchor commit not in the hroot"));
        }
    }
    Ok(())
}

/// An import in progress, see [`LvmtStorage::begin_import`]. It does not borrow
/// the store.
pub struct ImportSession {
    manifest: Manifest,
    /// `applied[i]`: whether `manifest.chunks[i]` has been applied.
    applied: Vec<bool>,
    position: HashMap<ChunkId, usize>,
    /// Per anchor commit, the number of its anchor chunks not applied yet.
    anchor_parts_missing: Vec<u32>,
    /// Per anchor commit, the verified internal nodes received so far, to check
    /// that the parts agree on the paths they share; the nodes themselves are
    /// written when received.
    anchor_internal_nodes: Vec<HashMap<AuthChangeKey, AuthChangeNode>>,
    /// Per anchor commit, the item hashes of the verified leaf nodes received:
    /// the items known to be in its tree (32 bytes each).
    anchor_items: Vec<HashSet<ethereum_types::H256>>,
}

impl ImportSession {
    pub fn header(&self) -> ManifestHeader {
        self.manifest.header
    }

    /// Verifies and applies one encoded chunk. A chunk that fails verification
    /// is refused with [`SnapshotSyncError::Invalid`] and nothing of it is kept.
    ///
    /// `storage` is the store the import goes into: with a base `L`, the items
    /// not sent are read there, at `L`.
    pub fn apply_chunk<
        D: DatabaseTrait<HistoricalTableName>,
        P: DatabaseTrait<PendingTableName>,
    >(
        &mut self,
        storage: &LvmtStorage<D, P>,
        chunk: &[u8],
        pp: &AmtParams<PE>,
    ) -> Result<Applied> {
        let _writing = storage.export_gate.begin_exclusive()?;
        let chunk = SnapshotChunk::from_bytes(chunk)?;
        let id = chunk.id();
        let position = *self
            .position
            .get(&id)
            .ok_or(SnapshotSyncError::UnknownChunk)?;
        if self.applied[position] {
            return Ok(Applied::AlreadyApplied);
        }
        // A bad index is an error even when some anchor chunks are still missing.
        let mut deferred = false;
        for index in chunk.anchor_indices() {
            match self.anchor_parts_missing.get(index as usize) {
                None => return Err(malformed("anchor index out of range")),
                Some(&missing) => deferred |= missing > 0,
            }
        }
        if deferred {
            return Ok(Applied::Deferred);
        }
        match chunk {
            SnapshotChunk::Anchor {
                commit_index,
                nodes,
                ..
            } => self.apply_anchor(storage, commit_index, nodes)?,
            SnapshotChunk::Data {
                w0_start,
                w0_end,
                flat_kv_pairs,
                amt_versions,
            } => self.apply_data(storage, w0_start, w0_end, flat_kv_pairs, amt_versions, pp)?,
        }
        self.applied[position] = true;
        Ok(Applied::Accepted)
    }

    fn apply_anchor<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>>(
        &mut self,
        storage: &LvmtStorage<D, P>,
        commit_index: u32,
        nodes: Vec<(AuthChangeKey, AuthChangeNode)>,
    ) -> Result<()> {
        let index = commit_index as usize;
        let root_hash = self.manifest.anchor_commits[index].2.auth_change_root;
        let mut part = HashMap::with_capacity(nodes.len());
        for (key, node) in nodes {
            if part.insert(key, node).is_some() {
                return Err(invalid("a node twice in an anchor chunk"));
            }
        }
        if part.get(&AuthChangeKey::root()).map(AuthChangeNode::hash) != Some(root_hash) {
            return Err(invalid("anchor root"));
        }
        for (key, node) in &part {
            if let Some((parent, position)) = key.parent() {
                let parent = part
                    .get(&parent)
                    .ok_or(invalid("anchor node without parent"))?;
                if parent.is_leaf() || parent.hashes().get(position) != Some(&node.hash()) {
                    return Err(invalid("anchor node hash"));
                }
            }
        }
        let internal = &self.anchor_internal_nodes[index];
        for (key, node) in &part {
            if internal.get(key).is_some_and(|known| known != node) {
                return Err(invalid("a node differs between anchor parts"));
            }
        }

        let c = self.manifest.anchor_commits[index].0;
        let write_schema = P::write_schema();
        KeyValueStoreBulks::new(storage.pending_db.view::<AuthChangeTable>()?).commit(
            c,
            part.iter().map(|(k, v)| (*k, Some(v.clone()))),
            &write_schema,
        )?;
        storage.pending_db.commit(write_schema)?;
        for (key, node) in part {
            if node.is_leaf() {
                self.anchor_items[index].extend(node.hashes().iter().copied());
            } else {
                self.anchor_internal_nodes[index].insert(key, node);
            }
        }
        self.anchor_parts_missing[index] -= 1;
        Ok(())
    }

    /// Whether `item` is in the received nodes of anchor commit `anchor`.
    fn anchored(&self, anchor: u32, item: &ethereum_types::H256) -> bool {
        self.anchor_items[anchor as usize].contains(item)
    }

    /// Verifies the items of a data chunk: every key and non-root AMT of the
    /// `w0` range last written above the base `L` (all of them without a base).
    ///
    /// A depth-1 AMT is sent iff its version at `N` (in the manifest) differs
    /// from the one at `L`: versions go up by one per change, so an unsent one
    /// did not change, nor did anything below it. A sent AMT's commitment is the
    /// one at `L` plus, per slot that changed, (new version − old version) times
    /// the slot's basis: the slots of the sent keys and of the sent child AMTs.
    /// It must be in the AMT's anchor tree, so an omitted, extra or stale key or
    /// child AMT is refused; an omitted AMT shows in its parent's commitment, or
    /// for depth 1, in the root leaf versions.
    fn apply_data<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>>(
        &mut self,
        storage: &LvmtStorage<D, P>,
        w0_start: u16,
        w0_end: u32,
        flat_kv_pairs: Vec<(Box<[u8]>, LvmtValue, u32)>,
        amt_versions: Vec<(AmtId, u64, u32)>,
        pp: &AmtParams<PE>,
    ) -> Result<()> {
        let in_range = |w0: u16| (w0_start as u32..w0_end).contains(&(w0 as u32));
        let root_versions = &self.manifest.root_leaf_versions;

        // The state at the base, if any.
        let reader = storage.as_reader()?;
        let base = self.manifest.base.map(|(l, _)| l);
        let local_amts = match base {
            Some(l) => Some(reader.amt_node_reader().get_versioned_store(&l, false)?),
            None => None,
        };
        let local_keys = match base {
            Some(l) => Some(reader.key_value_reader().get_versioned_store(&l, false)?),
            None => None,
        };
        let local_slots = match base {
            Some(l) => Some(reader.slot_alloc_reader().get_versioned_store(&l, false)?),
            None => None,
        };
        let local_amt = |id: &AmtId| -> Result<Option<CurvePointWithVersion>> {
            match &local_amts {
                Some(view) => Ok(view.get(id)?),
                None => Ok(None),
            }
        };
        let local_version =
            |id: &AmtId| -> Result<u64> { Ok(local_amt(id)?.map_or(0, |point| point.version)) };

        let mut amts: BTreeMap<AmtId, (u64, u32)> = BTreeMap::new();
        for (amt_id, version, anchor) in amt_versions {
            if amt_id.is_empty() || !in_range(amt_id[0]) || version == 0 {
                return Err(invalid("AMT outside the chunk"));
            }
            if amts.insert(amt_id, (version, anchor)).is_some() {
                return Err(invalid("an AMT twice"));
            }
            if version <= local_version(&amt_id)? {
                return Err(invalid("AMT not newer than at the base"));
            }
        }
        for w0 in w0_start as u32..w0_end {
            let id = AmtId::root().child(w0 as u16);
            let expected = root_versions[w0 as usize];
            let sent = amts.get(&id).map(|(v, _)| *v);
            let ok = if expected == local_version(&id)? {
                sent.is_none()
            } else {
                sent == Some(expected)
            };
            if !ok {
                return Err(invalid("depth-1 AMT version"));
            }
        }

        // Per sent AMT, the changed slots: (leaf, slot) → (old, new version).
        let mut changes: BTreeMap<AmtId, SlotChanges> =
            amts.keys().map(|id| (*id, BTreeMap::new())).collect();
        for (amt_id, (version, _)) in &amts {
            if amt_id.len() > 1 {
                let mut parent = *amt_id;
                let index = parent.pop().unwrap();
                let old = local_version(amt_id)?;
                changes
                    .get_mut(&parent)
                    .ok_or(invalid("AMT without parent"))?
                    .insert((index, CHILD_SLOT), (old, *version));
            }
        }
        let mut new_keys: BTreeMap<AmtId, NewKeys> = BTreeMap::new();
        for (key, value, anchor) in &flat_kv_pairs {
            let digest = super::types::key_digest(key);
            if !in_range(u16::from_be_bytes([digest[0], digest[1]])) {
                return Err(invalid("key outside the chunk"));
            }
            let depth = value.allocation.depth;
            if depth == 0 || depth > MAX_ALLOCATION_DEPTH || value.version == 0 {
                return Err(invalid("key allocation"));
            }
            let (amt_id, node_index, slot) = value.allocation.amt_info(key);
            if slot as usize >= KEY_SLOT_SIZE {
                return Err(invalid("key allocation"));
            }
            let old = match &local_keys {
                Some(view) => match view.get(key)? {
                    Some(local) => {
                        if local.allocation != value.allocation {
                            return Err(invalid("key allocation"));
                        }
                        if value.version <= local.version {
                            return Err(invalid("key not newer than at the base"));
                        }
                        local.version
                    }
                    None => 0,
                },
                None => 0,
            };
            if old == 0 {
                new_keys
                    .entry(amt_id.child(node_index))
                    .or_default()
                    .push((slot, key.clone()));
            }
            let amt_changes = changes
                .get_mut(&amt_id)
                .ok_or(invalid("key without its AMT"))?;
            if amt_changes
                .insert((node_index, slot as usize), (old, value.version))
                .is_some()
            {
                return Err(invalid("two keys in one slot"));
            }
            if !self.anchored(*anchor, &key_value_hash(key, value)) {
                return Err(invalid("key not in its anchor tree"));
            }
        }
        // New keys take the next free slots of their leaf, in order.
        let mut allocations = HashMap::with_capacity(new_keys.len());
        for (node_id, mut slots) in new_keys {
            let local = match &local_slots {
                Some(view) => view.get(&node_id)?,
                None => None,
            };
            let taken = local.as_ref().map_or(0, |info| info.keys().len());
            slots.sort();
            if slots
                .iter()
                .enumerate()
                .any(|(i, (slot, _))| *slot as usize != taken + i)
            {
                return Err(invalid("gap in the allocated slots of a leaf"));
            }
            let mut keys = slots.into_iter().map(|(_, key)| key);
            let mut info = match local {
                Some(info) => info,
                None => AllocationKeyInfo::first(keys.next().expect("a new key")),
            };
            for key in keys {
                info = info.with_next(key);
            }
            allocations.insert(node_id, info);
        }

        let mut amt_nodes = Vec::with_capacity(amts.len());
        for (amt_id, (version, anchor)) in amts {
            let mut bases = vec![];
            let mut scalars = vec![];
            for ((index, slot), (old, new)) in &changes[&amt_id] {
                bases.push(pp.get_basis_power_at(*index as usize)[*slot]);
                scalars.push(Fr::from(*new) - Fr::from(*old));
            }
            let delta = G1::msm(&bases, &scalars).expect("as many scalars as bases");
            let at_base = local_amt(&amt_id)?.map_or(G1Aff::default(), |p| *p.point.affine());
            let point = CurvePointWithVersion {
                version,
                point: CurvePoint::Affine((G1::from(at_base) + delta).into_affine()),
            };
            if !self.anchored(anchor, &amt_change_hash(&amt_id, &point)) {
                return Err(invalid("AMT not in its anchor tree"));
            }
            amt_nodes.push((amt_id, point, anchor));
        }

        drop((local_amts, local_keys, local_slots));

        // Verified: written now, each item at its anchor commit's height and
        // the slot allocations at N, all above the tip.
        let anchor_height = |anchor: u32| self.manifest.anchor_commits[anchor as usize].1;
        let mut key_values: ItemsByHeight<Box<[u8]>, LvmtValue> = BTreeMap::new();
        for (key, value, anchor) in flat_kv_pairs {
            key_values
                .entry(anchor_height(anchor))
                .or_default()
                .insert(key, value);
        }
        let mut amts_by_height: ItemsByHeight<AmtId, CurvePointWithVersion> = BTreeMap::new();
        for (amt_id, point, anchor) in amt_nodes {
            amts_by_height
                .entry(anchor_height(anchor))
                .or_default()
                .insert(amt_id, point);
        }
        let db = storage.historical_db.clone();
        let write_schema = D::write_schema();
        confirm_maps_at_heights_to_history::<D, FlatKeyValue>(
            db.clone(),
            key_values,
            &write_schema,
        )?;
        confirm_maps_at_heights_to_history::<D, AmtNodes>(
            db.clone(),
            amts_by_height,
            &write_schema,
        )?;
        if !allocations.is_empty() {
            confirm_maps_to_history::<D, SlotAllocations>(
                db.clone(),
                self.manifest.header.height,
                NonEmpty::new(allocations),
                &write_schema,
            )?;
        }
        db.commit(write_schema)?;
        Ok(())
    }

    /// The number of chunks of the manifest not applied yet.
    pub fn missing_chunks(&self) -> usize {
        self.applied.iter().filter(|a| !**a).count()
    }

    /// Makes the imported commit readable once every chunk has been applied
    /// (their items are written already, see the module docs) and reopens
    /// `storage` on it; returns the commit id. The next commit goes on top of
    /// it.
    pub fn finalize<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>>(
        self,
        storage: &mut LvmtStorage<D, P>,
    ) -> Result<CommitID> {
        let _writing = storage.export_gate.begin_exclusive()?;
        let missing = self.missing_chunks();
        if missing > 0 {
            return Err(SnapshotSyncError::Incomplete(missing).into());
        }
        let marker = ImportMarker {
            base: self.manifest.base,
            commit: (self.manifest.header.commit_id, self.manifest.header.height),
        };
        if storage.import_marker()? != Some(marker) {
            return Err(SnapshotSyncError::ImportNotInProgress.into());
        }
        let base_path = storage.check_base(&self.manifest)?;
        let Manifest {
            header,
            state_root_parts,
            parent_mmr_peaks,
            base,
            anchor_commits,
            mmr_nodes,
            ..
        } = self.manifest;
        let (n, height) = (header.commit_id, header.height);
        let pending = storage.key_value_cache.pending_commit_ids();
        let base_range = match base {
            Some((l, l_height)) => Some((
                l_height,
                storage
                    .as_reader()?
                    .readable_range_of(&l)?
                    .ok_or(StorageError::StateUnavailable(l))?
                    .0,
            )),
            None => None,
        };

        // Pending db first: rows nothing refers to until N is readable.
        let pending_db = storage.pending_db.clone();
        let pending_write_schema = P::write_schema();
        pending_write_schema
            .write::<StateRootTable>((Cow::Owned(n), Some(Cow::Owned(header.state_root))));
        let mmr_entry = MmrEntry::append(&parent_mmr_peaks, height, &header.state_root);
        pending_write_schema.write::<MmrTable>((Cow::Owned(n), Some(Cow::Owned(mmr_entry))));
        pending_db.commit(pending_write_schema)?;
        stop_point(1)?;

        // Historical part, in one batch: the id rows of the anchor commits and
        // N, the root AMT at N, the two small tables, the readable ranges (up to
        // the base, and N), and the end of the import.
        let historical_db = storage.historical_db.clone();
        let historical_write_schema = D::write_schema();
        let mut ids: Vec<(u64, CommitID)> =
            anchor_commits.iter().map(|(c, h, _)| (*h, *c)).collect();
        if !ids.iter().any(|(_, c)| *c == n) {
            ids.push((height, n));
        }
        for (h, c) in &ids {
            confirm_ids_to_history::<_, D>(
                historical_db.clone(),
                *h,
                &NonEmpty::new(*c),
                &historical_write_schema,
            )?;
        }
        confirm_maps_to_history::<D, AmtNodes>(
            historical_db.clone(),
            height,
            NonEmpty::new(HashMap::from([(
                AmtId::root(),
                state_root_parts.root_commitment,
            )])),
            &historical_write_schema,
        )?;
        for (c, _, parts) in &anchor_commits {
            if *c != n {
                historical_write_schema
                    .write::<AnchorCommitTable>((Cow::Owned(*c), Some(Cow::Owned(parts.clone()))));
            }
        }
        let parent_peaks = peak_positions(height).into_iter().zip(parent_mmr_peaks);
        for ((level, index), hash) in mmr_nodes.into_iter().chain(parent_peaks).chain(base_path) {
            historical_write_schema.write::<MmrNodeTable>((
                Cow::Owned(MmrNodeKey(level, index)),
                Some(Cow::Owned(hash)),
            ));
        }
        if let Some((l_height, start)) = base_range {
            historical_write_schema
                .write::<ReadableRangeSchema>((Cow::Owned(l_height), Some(Cow::Owned(start))));
        }
        historical_write_schema
            .write::<ReadableRangeSchema>((Cow::Owned(u64::MAX), Some(Cow::Owned(height))));
        historical_write_schema.write::<ImportInProgressTable>((Cow::Owned(0), None));
        historical_db.commit(historical_write_schema)?;
        stop_point(2)?;

        // Drop the pending part, but N's rows and the auth-change trees of the
        // pending commits that are anchors (in the gap now, like the others),
        // and reopen: the next commit is a child of N.
        let anchors = anchor_commits.iter().map(|(c, _, _)| *c).collect();
        storage.discard_pending_part(pending, &HashSet::from([n]), &anchors)?;
        Ok(n)
    }

    /// Gives up the import: the store goes back to its base, see
    /// [`LvmtStorage::abort_import`].
    pub fn abort<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>>(
        self,
        storage: &mut LvmtStorage<D, P>,
    ) -> Result<()> {
        storage.abort_import()?;
        Ok(())
    }
}
