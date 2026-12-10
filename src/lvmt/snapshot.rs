use crate::lvmt::table_name::PendingTableName;
use crate::{
    backends::DatabaseTrait,
    lvmt::Result,
    middlewares::{table_schema::VersionedKeyValueSchema, CommitID, SnapshotView},
    traits::{KeyValueStoreManager, KeyValueStoreRead},
};

use super::{
    storage::{LvmtStore, LvmtStoreReader},
    table_schema::FlatKeyValue,
};

pub struct LvmtSnapshot<'a, 'db, P: DatabaseTrait<PendingTableName>> {
    key_value_view: SnapshotView<'a, 'db, FlatKeyValue, P>,
}

impl<P: DatabaseTrait<PendingTableName>> LvmtStore<'_, '_, P> {
    pub fn get_state(&self, commit: CommitID, checkout_current: bool) -> Result<LvmtSnapshot<P>> {
        let key_value_view = self
            .get_key_value_store()
            .get_versioned_store(&commit, checkout_current)?;

        Ok(LvmtSnapshot { key_value_view })
    }
}

impl<P: DatabaseTrait<PendingTableName>> LvmtStoreReader<'_, '_, P> {
    pub fn get_state(&self, commit: CommitID, checkout_current: bool) -> Result<LvmtSnapshot<P>> {
        let key_value_view = self
            .get_key_value_reader()
            .get_versioned_store(&commit, checkout_current)?;

        Ok(LvmtSnapshot { key_value_view })
    }
}

impl<P: DatabaseTrait<PendingTableName>> LvmtSnapshot<'_, '_, P> {
    pub fn get(
        &self,
        key: &<FlatKeyValue as VersionedKeyValueSchema>::Key,
    ) -> Result<Option<<FlatKeyValue as VersionedKeyValueSchema>::Value>> {
        Ok(self.key_value_view.get(key)?)
    }

    pub fn iter_range(
        &self,
        lower_bound_incl: Box<[u8]>,
        upper_bound_excl: Option<Box<[u8]>>,
    ) -> Result<
        impl '_
            + Iterator<
                Item = (
                    <FlatKeyValue as VersionedKeyValueSchema>::Key,
                    <FlatKeyValue as VersionedKeyValueSchema>::Value,
                ),
            >,
    > {
        Ok(self
            .key_value_view
            .iter_range(lower_bound_incl, upper_bound_excl)?)
    }
}
