use crate::middlewares::{
    versioned_flat_key_value::pending_part::pending_schema::{
        PendingKeyValueSchema, RecoverMap, Result as PendResult,
    },
    PendingError,
};

use std::sync::Arc;

use super::{node::TreeNode, Tree};

// methods to support VersionedMap::add_node()
//
// Both methods return the modifications as stored in the new node, so that
// callers can log them without keeping their own copy.
impl<S: PendingKeyValueSchema> Tree<S> {
    pub fn add_root(
        // TODO: Tree's &mut fn should only be invoked by tree_with_tracker
        &mut self,
        commit_id: S::CommitId,
        modifications: impl Into<Arc<RecoverMap<S>>>,
    ) -> PendResult<&RecoverMap<S>> {
        // return error if there is root
        if self.has_root() {
            return Err(PendingError::MultipleRootsNotAllowed);
        }
        // PendingError::CommitIdAlreadyExists(_) cannot happend because no root <=> no node

        // new root
        let root = TreeNode::new_root(commit_id, modifications.into(), self.height_of_root);

        // add root to tree
        let slab_index = self.nodes.insert(root);
        self.index_map.insert(commit_id, slab_index);

        Ok(self.nodes[slab_index].get_modifications())
    }

    pub fn add_non_root_node(
        &mut self,
        commit_id: S::CommitId,
        parent_commit_id: S::CommitId,
        modifications: impl Into<Arc<RecoverMap<S>>>,
    ) -> PendResult<&RecoverMap<S>> {
        // return error if parent_commit_id does not exist
        let parent_slab_index = self.get_slab_index_by_commit_id(parent_commit_id)?;

        // return error if commit_id exists
        if self.contains_commit_id(&commit_id) {
            return Err(PendingError::CommitIdAlreadyExists(format!(
                "{:?}",
                commit_id
            )));
        }

        // new node
        let parent_height = self.get_node_by_slab_index(parent_slab_index).get_height();
        let node = TreeNode::new_non_root_node(
            commit_id,
            parent_slab_index,
            parent_height + 1,
            modifications.into(),
        );

        // add node to tree
        let slab_index = self.nodes.insert(node);
        self.index_map.insert(commit_id, slab_index);
        self.nodes[parent_slab_index].insert_child(slab_index);

        Ok(self.nodes[slab_index].get_modifications())
    }
}
