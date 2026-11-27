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
//! - **data chunk** (once the anchor commits it uses are complete): every
//!   non-root AMT in the range is given with its version; its commitment is
//!   recomputed from the versions of its keys (key slots) and of its child AMTs
//!   (slot 5), and `(AMT, commitment)` must be in its anchor commit's tree, as
//!   must every `(key, value)`. A depth-1 AMT's version must equal its root leaf
//!   version, every AMT with a non-zero root leaf version must be there, every
//!   deeper AMT's parent must be there, and every key's AMT. So a missing,
//!   extra or stale key or AMT changes a recomputed commitment and is refused.
//!
//! [`ImportSession::finalize`] writes every key-value and AMT node at the height
//! of its anchor commit, so that the commit a proof finds as the item's last
//! writer is the one whose tree holds it. The anchor commits get their id rows,
//! their state root parts ([`AnchorCommitTable`]) and their auth-change nodes;
//! the root AMT and the slot allocations (rebuilt from the keys) are written at
//! `N`, with `N`'s state root and MMR entry, and the MMR nodes the anchors' MMR
//! proofs need ([`MmrNodeTable`]). Only `N`'s height and above are readable
//! ([`ReadableRangeSchema`]): below it, the store holds only the items `N`
//! needs. Then the store is reopened so that the next commit is a child of `N`.
//!
//! The session keeps the verified data in memory until `finalize`.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
};

use amt::AmtParams;
use nonempty::NonEmpty;

use crate::{
    backends::{DatabaseTrait, HistoricalTableName, PendingTableName, WriteSchemaTrait},
    errors::{Result, SnapshotSyncError},
    lvmt::types::{AllocationKeyInfo, KEY_SLOT_SIZE},
    middlewares::{
        confirm_ids_to_history, confirm_maps_at_heights_to_history, confirm_maps_to_history,
        CommitID, KeyValueStoreBulks, ReadableRangeSchema,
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

/// Slot of an AMT leaf holding the version of the child AMT.
const CHILD_SLOT: usize = 5;

/// Deepest allocation: the AMT node id `amt id ‖ leaf` has at most 16 words.
const MAX_ALLOCATION_DEPTH: u8 = 15;

fn invalid(what: &'static str) -> StorageError {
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
    /// manifest's MMR nodes. The anchor commits up to `L`'s height are then
    /// `L`'s ancestors, and must be the local commits at their heights.
    fn check_base(&self, manifest: &Manifest) -> Result<()> {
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
            return Ok(());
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
        for (c, h, _) in manifest
            .anchor_commits
            .iter()
            .filter(|(_, h, _)| *h <= l_height)
        {
            match reader.key_value_reader().get_ancestor_at_height(&l, *h) {
                Ok(local) if local == *c => {}
                Ok(_) | Err(StorageError::CommitIDNotFound) => {
                    return Err(invalid("anchor commit below the base is not the local one"))
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Starts importing the snapshot described by an encoded manifest, after
    /// verifying it (see the module docs). The manifest's base must be the
    /// store's historical tip `L` (`None` for an empty store) and an ancestor of
    /// `N`; `N` goes on top of `L`, and the pending part is dropped at
    /// [`ImportSession::finalize`].
    pub fn begin_import(&self, manifest: &[u8], pp: &AmtParams<PE>) -> Result<ImportSession> {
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

        Ok(ImportSession {
            applied: vec![false; manifest.chunks.len()],
            position,
            anchor_parts_missing: parts.iter().map(|p| p.len() as u32).collect(),
            anchor_trees: vec![HashMap::new(); manifest.anchor_commits.len()],
            key_values: vec![],
            amt_nodes: vec![],
            manifest,
        })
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
    /// Per anchor commit, the verified nodes received so far.
    anchor_trees: Vec<HashMap<AuthChangeKey, AuthChangeNode>>,
    /// Verified items of the applied data chunks, with their anchor indices.
    key_values: Vec<(Box<[u8]>, LvmtValue, u32)>,
    amt_nodes: Vec<(AmtId, CurvePointWithVersion, u32)>,
}

impl ImportSession {
    pub fn header(&self) -> ManifestHeader {
        self.manifest.header
    }

    /// Verifies and applies one encoded chunk. A chunk that fails verification
    /// is refused with [`SnapshotSyncError::Invalid`] and nothing of it is kept.
    pub fn apply_chunk(&mut self, chunk: &[u8], pp: &AmtParams<PE>) -> Result<Applied> {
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
            } => self.apply_anchor(commit_index, nodes)?,
            SnapshotChunk::Data {
                w0_start,
                w0_end,
                flat_kv_pairs,
                amt_versions,
            } => self.apply_data(w0_start, w0_end, flat_kv_pairs, amt_versions, pp)?,
        }
        self.applied[position] = true;
        Ok(Applied::Accepted)
    }

    fn apply_anchor(
        &mut self,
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
        let tree = &mut self.anchor_trees[index];
        for (key, node) in &part {
            if tree.get(key).is_some_and(|known| known != node) {
                return Err(invalid("a node differs between anchor parts"));
            }
        }
        tree.extend(part);
        self.anchor_parts_missing[index] -= 1;
        Ok(())
    }

    /// Whether `item` is in the received nodes of anchor commit `anchor`.
    fn anchored(&self, anchor: u32, item: &ethereum_types::H256) -> bool {
        let tree = &self.anchor_trees[anchor as usize];
        let mut key = AuthChangeKey::root();
        loop {
            let Some(node) = tree.get(&key) else {
                return false;
            };
            if node.is_leaf() {
                return node.hashes().contains(item);
            }
            match node.child_for(item) {
                Some(child) => key = key.child(child),
                None => return false,
            }
        }
    }

    fn apply_data(
        &mut self,
        w0_start: u16,
        w0_end: u32,
        flat_kv_pairs: Vec<(Box<[u8]>, LvmtValue, u32)>,
        amt_versions: Vec<(AmtId, u64, u32)>,
        pp: &AmtParams<PE>,
    ) -> Result<()> {
        let in_range = |w0: u16| (w0_start as u32..w0_end).contains(&(w0 as u32));
        let root_versions = &self.manifest.root_leaf_versions;

        let mut amts: BTreeMap<AmtId, (u64, u32)> = BTreeMap::new();
        for (amt_id, version, anchor) in amt_versions {
            if amt_id.is_empty() || !in_range(amt_id[0]) || version == 0 {
                return Err(invalid("AMT outside the chunk"));
            }
            if amts.insert(amt_id, (version, anchor)).is_some() {
                return Err(invalid("an AMT twice"));
            }
        }
        for w0 in w0_start as u32..w0_end {
            let expected = root_versions[w0 as usize];
            let given = amts.get(&AmtId::root().child(w0 as u16)).map(|(v, _)| *v);
            if given.unwrap_or(0) != expected {
                return Err(invalid("depth-1 AMT version"));
            }
        }

        let mut leaves: BTreeMap<AmtId, BTreeMap<u16, [u64; 6]>> =
            amts.keys().map(|id| (*id, BTreeMap::new())).collect();
        for (amt_id, (version, _)) in &amts {
            if amt_id.len() > 1 {
                let mut parent = *amt_id;
                let index = parent.pop().unwrap();
                let parent_leaves = leaves
                    .get_mut(&parent)
                    .ok_or(invalid("AMT without parent"))?;
                parent_leaves.entry(index).or_default()[CHILD_SLOT] = *version;
            }
        }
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
            let amt_leaves = leaves
                .get_mut(&amt_id)
                .ok_or(invalid("key without its AMT"))?;
            let slot_value = &mut amt_leaves.entry(node_index).or_default()[slot as usize];
            if *slot_value != 0 {
                return Err(invalid("two keys in one slot"));
            }
            *slot_value = value.version;
            if !self.anchored(*anchor, &key_value_hash(key, value)) {
                return Err(invalid("key not in its anchor tree"));
            }
        }

        let mut amt_nodes = Vec::with_capacity(amts.len());
        for (amt_id, (version, anchor)) in amts {
            let point = CurvePointWithVersion {
                version,
                point: CurvePoint::Affine(commitment(pp, &leaves[&amt_id])),
            };
            if !self.anchored(anchor, &amt_change_hash(&amt_id, &point)) {
                return Err(invalid("AMT not in its anchor tree"));
            }
            amt_nodes.push((amt_id, point, anchor));
        }

        self.amt_nodes.extend(amt_nodes);
        self.key_values.extend(flat_kv_pairs);
        Ok(())
    }

    /// The number of chunks of the manifest not applied yet.
    pub fn missing_chunks(&self) -> usize {
        self.applied.iter().filter(|a| !**a).count()
    }

    /// Writes the imported commit once every chunk has been applied, each item
    /// at its anchor commit's height (see the module docs), and reopens
    /// `storage` on it; returns the commit id. The next commit goes on top of it.
    pub fn finalize<D: DatabaseTrait<HistoricalTableName>, P: DatabaseTrait<PendingTableName>>(
        self,
        storage: &mut LvmtStorage<D, P>,
    ) -> Result<CommitID> {
        let missing = self.missing_chunks();
        if missing > 0 {
            return Err(SnapshotSyncError::Incomplete(missing).into());
        }
        storage.check_base(&self.manifest)?;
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
        // Items anchored up to the base are in the store already: same commits.
        let base_height = base.map(|(_, h)| h);
        let below_base = |h: u64| base_height.is_some_and(|b| h <= b);
        let pending = storage.key_value_cache.pending_commit_ids();

        // Slot allocations, rebuilt from the keys on top of the base's.
        let mut slots: BTreeMap<AmtId, BTreeMap<u8, Box<[u8]>>> = BTreeMap::new();
        for (key, value, _) in &self.key_values {
            let (amt_id, node_index, slot) = value.allocation.amt_info(key);
            slots
                .entry(amt_id.child(node_index))
                .or_default()
                .insert(slot, key.clone());
        }
        let mut allocations = HashMap::with_capacity(slots.len());
        let base_range_start;
        {
            let reader = storage.as_reader()?;
            let local_view = match base {
                Some((l, _)) => Some(reader.slot_alloc_reader().get_versioned_store(&l, false)?),
                None => None,
            };
            for (node_id, received) in slots {
                let local: Vec<Box<[u8]>> = match &local_view {
                    Some(view) => view
                        .get(&node_id)?
                        .map(|info| info.keys().to_vec())
                        .unwrap_or_default(),
                    None => vec![],
                };
                let mut keys = local.clone();
                for (slot, key) in received {
                    let slot = slot as usize;
                    if slot < local.len() {
                        if local[slot] != key {
                            return Err(invalid("a key in the slot of another key"));
                        }
                    } else if slot == keys.len() {
                        keys.push(key);
                    } else {
                        return Err(invalid("gap in the allocated slots of a leaf"));
                    }
                }
                if keys.len() == local.len() {
                    continue;
                }
                let mut keys = keys.into_iter();
                let first = AllocationKeyInfo::first(keys.next().expect("a leaf with keys"));
                allocations.insert(node_id, keys.fold(first, |info, key| info.with_next(key)));
            }
            base_range_start = match base {
                Some((l, _)) => Some(
                    reader
                        .readable_range_of(&l)?
                        .ok_or(StorageError::StateUnavailable(l))?
                        .0,
                ),
                None => None,
            };
        }

        // Pending db first: rows nothing refers to until N is in the historical part.
        let pending_db = storage.pending_db.clone();
        let pending_write_schema = P::write_schema();
        pending_write_schema
            .write::<StateRootTable>((Cow::Owned(n), Some(Cow::Owned(header.state_root))));
        let mmr_entry = MmrEntry::append(&parent_mmr_peaks, height, &header.state_root);
        pending_write_schema.write::<MmrTable>((Cow::Owned(n), Some(Cow::Owned(mmr_entry))));
        let auth_changes = KeyValueStoreBulks::new(pending_db.view::<AuthChangeTable>()?);
        for ((c, h, _), tree) in anchor_commits.iter().zip(self.anchor_trees) {
            if below_base(*h) {
                continue;
            }
            auth_changes.commit(
                *c,
                tree.into_iter().map(|(k, v)| (k, Some(v))),
                &pending_write_schema,
            )?;
        }
        pending_db.commit(pending_write_schema)?;

        // Historical part. Every item above the base at the height of its anchor
        // commit, which gets its id rows; the root AMT and the slot allocations
        // (not in any auth-change tree) at N. Readable: up to the base, and N.
        let historical_db = storage.historical_db.clone();
        let historical_write_schema = D::write_schema();
        let anchor_height = |anchor: u32| anchor_commits[anchor as usize].1;
        let mut ids: Vec<(u64, CommitID)> = anchor_commits
            .iter()
            .filter(|(_, h, _)| !below_base(*h))
            .map(|(c, h, _)| (*h, *c))
            .collect();
        if !ids.iter().any(|(_, c)| *c == n) {
            ids.push((height, n));
        }
        for (h, c) in &ids {
            confirm_ids_to_history::<D>(
                historical_db.clone(),
                *h,
                &NonEmpty::new(*c),
                &historical_write_schema,
            )?;
        }
        let mut key_values: BTreeMap<u64, HashMap<Box<[u8]>, LvmtValue>> = BTreeMap::new();
        for (key, value, anchor) in self.key_values {
            if below_base(anchor_height(anchor)) {
                continue;
            }
            key_values
                .entry(anchor_height(anchor))
                .or_default()
                .insert(key, value);
        }
        confirm_maps_at_heights_to_history::<D, FlatKeyValue>(
            historical_db.clone(),
            key_values,
            &historical_write_schema,
        )?;
        let mut amt_nodes: BTreeMap<u64, HashMap<AmtId, CurvePointWithVersion>> = BTreeMap::new();
        for (amt_id, point, anchor) in self.amt_nodes {
            if below_base(anchor_height(anchor)) {
                continue;
            }
            amt_nodes
                .entry(anchor_height(anchor))
                .or_default()
                .insert(amt_id, point);
        }
        amt_nodes
            .entry(height)
            .or_default()
            .insert(AmtId::root(), state_root_parts.root_commitment);
        confirm_maps_at_heights_to_history::<D, AmtNodes>(
            historical_db.clone(),
            amt_nodes,
            &historical_write_schema,
        )?;
        confirm_maps_to_history::<D, SlotAllocations>(
            historical_db.clone(),
            height,
            NonEmpty::new(allocations),
            &historical_write_schema,
        )?;
        for (c, h, parts) in &anchor_commits {
            if *c != n && !below_base(*h) {
                historical_write_schema
                    .write::<AnchorCommitTable>((Cow::Owned(*c), Some(Cow::Owned(parts.clone()))));
            }
        }
        let parent_peaks = peak_positions(height).into_iter().zip(parent_mmr_peaks);
        for ((level, index), hash) in mmr_nodes.into_iter().chain(parent_peaks) {
            historical_write_schema.write::<MmrNodeTable>((
                Cow::Owned(MmrNodeKey(level, index)),
                Some(Cow::Owned(hash)),
            ));
        }
        if let (Some(l_height), Some(start)) = (base_height, base_range_start) {
            historical_write_schema
                .write::<ReadableRangeSchema>((Cow::Owned(l_height), Some(Cow::Owned(start))));
        }
        historical_write_schema
            .write::<ReadableRangeSchema>((Cow::Owned(u64::MAX), Some(Cow::Owned(height))));
        historical_db.commit(historical_write_schema)?;

        // Drop the pending part, but N's rows and the auth-change trees of the
        // pending commits that are anchors (in the gap now, like the others),
        // and reopen: the next commit is a child of N.
        let anchors = anchor_commits.iter().map(|(c, _, _)| *c).collect();
        storage.discard_pending_part(pending, &HashSet::from([n]), &anchors)?;
        Ok(n)
    }
}
