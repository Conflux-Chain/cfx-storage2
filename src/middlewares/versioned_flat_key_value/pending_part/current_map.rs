use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Deref,
};

use super::{
    pending_schema::{ApplyMap, ApplyRecord, PendingKeyValueSchema},
    tree::Tree,
};

pub struct CurrentMap<S: PendingKeyValueSchema> {
    map: BTreeMap<S::Key, ApplyRecord<S>>,
    commit_id: S::CommitId,
}

impl<S: PendingKeyValueSchema> Deref for CurrentMap<S> {
    type Target = BTreeMap<S::Key, ApplyRecord<S>>;

    fn deref(&self) -> &Self::Target {
        &self.map
    }
}

impl<S: PendingKeyValueSchema> CurrentMap<S> {
    pub fn new(commit_id: S::CommitId) -> Self {
        Self {
            map: BTreeMap::new(),
            commit_id,
        }
    }

    pub fn get_commit_id(&self) -> S::CommitId {
        self.commit_id
    }

    pub fn set_commit_id(&mut self, commit_id: S::CommitId) {
        self.commit_id = commit_id;
    }

    pub fn rollback(&mut self, rollbacks: HashMap<S::Key, Option<ApplyRecord<S>>>) {
        for (key, to_rollback) in rollbacks.into_iter() {
            match to_rollback {
                None => {
                    self.map.remove(&key);
                }
                Some(to_rollback_record) => {
                    self.map.insert(key, to_rollback_record);
                }
            }
        }
    }

    pub fn apply(&mut self, applys: ApplyMap<S>) {
        for (key, apply) in applys.into_iter() {
            self.map.insert(key, apply);
        }
    }

    /// Removes the records written by the commits of `removed`, looking at
    /// `limit` records at most from `from` on (`None`: the first); returns
    /// where to go on, `None` once the end is reached.
    pub fn prune_chunk(
        &mut self,
        from: Option<&S::Key>,
        limit: usize,
        removed: &HashSet<S::CommitId>,
    ) -> Option<S::Key> {
        let range = match from {
            Some(from) => self.map.range(from.clone()..),
            None => self.map.range(..),
        };
        let mut next = None;
        let mut to_remove = Vec::new();
        for (seen, (key, record)) in range.enumerate() {
            if seen == limit {
                next = Some(key.clone());
                break;
            }
            if removed.contains(&record.commit_id) {
                to_remove.push(key.clone());
            }
        }
        for key in to_remove {
            self.map.remove(&key);
        }
        next
    }

    pub fn update_rerooted(&mut self, tree: &Tree<S>) {
        self.map
            .retain(|_, ApplyRecord { commit_id, .. }| tree.contains_commit_id(commit_id));
    }
}
