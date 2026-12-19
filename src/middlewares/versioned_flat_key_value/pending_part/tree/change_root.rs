use std::{collections::VecDeque, sync::Arc};

use nonempty::NonEmpty;

use crate::middlewares::versioned_flat_key_value::pending_part::pending_schema::{
    ConfirmedPathInfo, KeyValueMap, PendingKeyValueSchema, RecoverMap, Result as PendResult,
};

use super::{SlabIndex, Tree};

// methods to support VersionedMap::change_root()
impl<S: PendingKeyValueSchema> Tree<S> {
    /// The ancestor-or-self of `commit_id` at `ancestor_height`, which must be
    /// between the height of the root and the height of `commit_id`, both included.
    pub fn get_ancestor_commit_at_height(
        &self,
        ancestor_height: u64,
        commit_id: S::CommitId,
    ) -> PendResult<S::CommitId> {
        let node = self.get_node_by_commit_id(commit_id)?;
        let height = node.get_height();
        if (ancestor_height < self.height_of_root) || (ancestor_height > height) {
            return Err(crate::middlewares::PendingError::InvalidAncestorHeight);
        }

        // The ancestor-or-self: `ancestor_height` may be the height of `commit_id`.
        let mut target_node = node;
        while target_node.get_height() > ancestor_height {
            let parent_slab_index = target_node
                .get_parent()
                .ok_or(crate::middlewares::PendingError::InvalidAncestorHeight)?;
            target_node = self.get_node_by_slab_index(parent_slab_index);
        }
        Ok(target_node.get_commit_id())
    }

    /// Changes the root of the pending tree to the given `commit_id`.
    ///
    /// This function communicates its outcome to the caller via its return value,
    /// clearly distinguishing between a meaningful state change, a no-op, and an error:
    ///
    /// - `Ok(Some(path_info))`: The root was successfully changed. This represents a valid
    ///   state transition that satisfies the core invariant: the new root's height is
    ///   strictly greater than the old one's. The caller should use the returned
    ///   `path_info` to persist these changes (e.g., writing to a database).
    ///
    /// - `Ok(None)`: The given `commit_id` was already the current root. This is treated as a
    ///   successful "no-operation" (no-op). Because the height-increase invariant is not met,
    ///   no change is performed. The caller should interpret this as a signal to safely
    ///   skip any follow-up work.
    ///
    /// - `Err(...)`: An error occurred, for instance, if the `commit_id` was not found.
    pub fn change_root(
        &mut self,
        commit_id: S::CommitId,
    ) -> PendResult<Option<ConfirmedPathInfo<S>>> {
        let slab_index = self.get_slab_index_by_commit_id(commit_id)?;

        // old_root..=new_root's parent
        let to_commit = self.find_path(slab_index);

        // IMPORTANT: Do not persist this operation before this return statement.
        // If the path is empty, the new root is the same as the old root.
        // This is a valid no-op scenario. Return `Ok(None)` to explicitly signal to the
        // caller that no state has changed and no further work is necessary.
        if to_commit.is_empty() {
            return Ok(None);
        }

        let (to_commit_ids, to_commit_maps): (Vec<_>, Vec<_>) = to_commit.into_iter().unzip();
        let start_height_to_commit = self.reroot(commit_id, &to_commit_ids)?;

        Ok(Some(ConfirmedPathInfo {
            start_height: start_height_to_commit,
            commit_ids: NonEmpty::from_vec(to_commit_ids)
                .expect("Logic error: to_commit_ids should be non-empty here."),
            key_value_maps: NonEmpty::from_vec(to_commit_maps)
                .expect("Logic error: to_commit_maps should be non-empty here."),
        }))
    }

    /// The commits from the root to the parent of `commit_id`, each with its
    /// modifications (shared with the tree, not copied); `None` if
    /// `commit_id` is the root. The path [`Self::change_root_by_ids`] to
    /// `commit_id` confirms.
    #[allow(clippy::type_complexity)]
    pub fn confirmed_path(
        &self,
        commit_id: S::CommitId,
    ) -> PendResult<Option<Vec<(S::CommitId, Arc<RecoverMap<S>>)>>> {
        let mut node = self.get_node_by_commit_id(commit_id)?;
        let mut path = VecDeque::new();
        while let Some(parent_slab_index) = node.get_parent() {
            node = self.get_node_by_slab_index(parent_slab_index);
            path.push_front((node.get_commit_id(), node.shared_modifications()));
        }
        Ok((!path.is_empty()).then(|| path.into()))
    }

    /// Like [`Self::change_root`], but returns only the height of the old root
    /// and the ids of the commits from it to the parent of `commit_id`: the
    /// modifications are not copied. The modifications of every commit removed
    /// from the tree (the confirmed ones and the forks dropped) are returned
    /// too, so that the caller frees them when it wants. The time it takes
    /// grows with the commits removed, not with their modifications.
    #[allow(clippy::type_complexity)]
    pub fn change_root_by_ids(
        &mut self,
        commit_id: S::CommitId,
    ) -> PendResult<Option<(u64, Vec<S::CommitId>, Vec<Arc<RecoverMap<S>>>)>> {
        let slab_index = self.get_slab_index_by_commit_id(commit_id)?;
        let to_commit_ids = self.find_path_ids_only(slab_index);
        if to_commit_ids.is_empty() {
            return Ok(None);
        }
        // The nodes removed: the path, and the subtrees off it.
        let mut removed = Vec::new();
        let mut on_path = slab_index;
        while let Some(parent) = self.get_node_by_slab_index(on_path).get_parent() {
            let parent_node = self.get_node_by_slab_index(parent);
            removed.push(parent_node.shared_modifications());
            for &child in parent_node.get_children() {
                if child != on_path {
                    for idx in self.bfs_subtree(child) {
                        removed.push(self.get_node_by_slab_index(idx).shared_modifications());
                    }
                }
            }
            on_path = parent;
        }
        let start_height = self.reroot(commit_id, &to_commit_ids)?;
        Ok(Some((start_height, to_commit_ids, removed)))
    }

    /// Makes `commit_id` the root: drops the forks off the path to it, and
    /// the commits of the path `to_commit_ids` (the old root to the parent of
    /// `commit_id`, non-empty). Returns the height of the old root.
    fn reroot(&mut self, commit_id: S::CommitId, to_commit_ids: &[S::CommitId]) -> PendResult<u64> {
        let slab_index = self.get_slab_index_by_commit_id(commit_id)?;
        let old_root_height = self.height_of_root;

        for ancester in to_commit_ids.iter() {
            self.discard_inner(*ancester)?;
        }
        self.discard_inner(commit_id)?;

        for ancester in to_commit_ids.iter() {
            self.detach_node(self.get_slab_index_by_commit_id(*ancester).unwrap())
        }

        // set new_root as root
        let new_root = self.get_node_mut_by_slab_index(slab_index);
        new_root.set_as_root();
        self.height_of_root = new_root.get_height();
        let last = to_commit_ids
            .last()
            .expect("Logic error: to_commit should be non-empty here.");
        self.parent_of_root = Some(*last);

        // Invariant: A real root change must strictly increase the height.
        assert!(old_root_height < self.height_of_root);

        // height of old_root
        let start_height_to_commit = self.height_of_root - to_commit_ids.len() as u64;
        assert_eq!(start_height_to_commit, old_root_height);
        Ok(start_height_to_commit)
    }

    /// This function discards the siblings of the nodes from the root (excluded) to `commit_id` (included).
    /// If there is at least one node discarded, return `Ok(true)`; otherwise, return `Ok(false)`.
    pub fn make_pivot(&mut self, commit_id: S::CommitId) -> PendResult<bool> {
        let slab_index = self.get_slab_index_by_commit_id(commit_id)?;

        // old_root..=new_root's parent
        let to_check_children = self.find_path_ids_only(slab_index);

        let mut has_discarded_nodes = false;

        if let Some(last) = to_check_children.last() {
            for ancester in to_check_children.iter() {
                if self.discard_inner(*ancester)? {
                    has_discarded_nodes = true;
                };
            }
            if self.discard_inner(commit_id)? {
                has_discarded_nodes = true;
            };
        }

        Ok(has_discarded_nodes)
    }

    // excluding target
    fn find_path(&self, target_slab_index: SlabIndex) -> Vec<(S::CommitId, KeyValueMap<S>)> {
        let mut target_node = self.get_node_by_slab_index(target_slab_index);
        let mut path = VecDeque::new();
        while let Some(parent_slab_index) = target_node.get_parent() {
            target_node = self.get_node_by_slab_index(parent_slab_index);
            path.push_front((target_node.get_commit_id(), target_node.get_updates()));
        }
        path.into()
    }

    // excluding target, returns only commit IDs without cloning KeyValueMaps
    fn find_path_ids_only(&self, target_slab_index: SlabIndex) -> Vec<S::CommitId> {
        let mut target_node = self.get_node_by_slab_index(target_slab_index);
        let mut path = VecDeque::new();
        while let Some(parent_slab_index) = target_node.get_parent() {
            target_node = self.get_node_by_slab_index(parent_slab_index);
            path.push_front(target_node.get_commit_id());
        }
        path.into()
    }
}
