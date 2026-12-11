use std::borrow::Cow;

use crate::{
    backends::{
        serde::{Decode, Encode, EncodeSubKey, FixedLengthEncoded},
        TableNameTrait, TableReader, TableSchema, WriteSchemaTrait,
    },
    errors::{DecResult, Result},
    traits::KeyValueStoreBulksTrait,
};

#[cfg(any(test, fuzzing))]
use crate::backends::TableIter;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
pub struct ChangeKey<C: Copy, K: Clone>(C, K);

impl<C: Copy, K: Clone> ChangeKey<C, K> {
    pub fn new(commit: C, key: K) -> Self {
        Self(commit, key)
    }

    pub fn commit(&self) -> C {
        self.0
    }

    pub fn key(&self) -> &K {
        &self.1
    }
}

pub struct KeyValueStoreBulks<'db, T: TableSchema>(TableReader<'db, T>);

impl<'db, T: TableSchema> KeyValueStoreBulks<'db, T> {
    pub(crate) fn new(db: TableReader<'db, T>) -> Self {
        Self(db)
    }

    #[cfg(any(test, fuzzing))]
    pub fn iter_from_start(&self) -> Result<TableIter<T>> {
        self.0.iter_from_start()
    }
}

impl<C, K, V, T> KeyValueStoreBulks<'_, T>
where
    T: TableSchema<Key = ChangeKey<C, K>, Value = V>,
    C: Copy + PartialEq,
    K: Clone,
    V: Clone,
{
    /// All `(key, value)` rows written under `commit`, in table order, starting
    /// from `from`. Pass a key that encodes no greater than any key of the table
    /// (e.g. an empty one) to get all rows of the commit.
    pub(crate) fn iter_commit(&self, commit: C, from: K) -> Result<Vec<(K, V)>> {
        let mut rows = Vec::new();
        for item in self.0.iter(&ChangeKey(commit, from))? {
            let (key, value) = item?;
            let ChangeKey(row_commit, key) = key.as_ref().clone();
            if row_commit != commit {
                break;
            }
            rows.push((key, value.as_ref().clone()));
        }
        Ok(rows)
    }

    /// The `(commit, key)` of every row written under `commit` (starting from
    /// `from`) or under any later commit in table order.
    pub(crate) fn keys_from_commit(&self, commit: C, from: K) -> Result<Vec<(C, K)>> {
        let mut rows = Vec::new();
        for item in self.0.iter(&ChangeKey(commit, from))? {
            let (key, _) = item?;
            let ChangeKey(row_commit, key) = key.as_ref().clone();
            rows.push((row_commit, key));
        }
        Ok(rows)
    }
}

impl<T: TableSchema> Clone for KeyValueStoreBulks<'_, T> {
    fn clone(&self) -> Self {
        KeyValueStoreBulks(self.0.clone())
    }
}

impl<K, V, C, T, TN> KeyValueStoreBulksTrait<K, V, C, TN> for KeyValueStoreBulks<'_, T>
where
    TN: TableNameTrait,
    T: TableSchema<Key = ChangeKey<C, K>, Value = V, TableName = TN>,
    C: Copy,
    K: Clone,
    V: Clone,
{
    fn commit(
        &self,
        commit: C,
        bulk: impl Iterator<Item = (K, Option<V>)>,
        write_schema: &impl WriteSchemaTrait<TN>,
    ) -> Result<()> {
        let table_op =
            bulk.map(|(k, v)| (Cow::Owned(ChangeKey(commit, k)), v.map(|x| Cow::Owned(x))));
        write_schema.write_batch::<T>(table_op);
        Ok(())
    }

    fn get_versioned_key(&self, commit: &C, key: &K) -> Result<Option<V>> {
        let loaded = self.0.get(&ChangeKey(*commit, key.clone()))?;
        Ok(loaded.map(|x| x.into_owned()))
    }

    fn gc_commit(
        &self,
        changes: impl Iterator<Item = (C, K, Option<V>)>,
        write_schema: &impl WriteSchemaTrait<TN>,
    ) -> Result<()> {
        let table_op = changes
            .map(|(commit, k, v)| (Cow::Owned(ChangeKey(commit, k)), v.map(|x| Cow::Owned(x))));
        write_schema.write_batch::<T>(table_op);
        Ok(())
    }
}

impl<C, K> Encode for ChangeKey<C, K>
where
    C: Copy + FixedLengthEncoded,
    K: Clone + Encode,
{
    fn encode(&self) -> Cow<[u8]> {
        let encoded_commit = self.0.encode();
        let encoded_key = self.1.encode();

        Cow::Owned([encoded_commit.as_ref(), encoded_key.as_ref()].concat())
    }
}

impl<C, K> EncodeSubKey for ChangeKey<C, K>
where
    C: Copy + FixedLengthEncoded + ToOwned<Owned = C>,
    K: Clone + Encode + ToOwned<Owned = K>,
{
    const HAVE_SUBKEY: bool = true;
    fn encode_subkey(&self) -> (Cow<[u8]>, Cow<[u8]>) {
        (self.0.encode(), self.1.encode())
    }

    fn encode_subkey_owned(input: <Self as ToOwned>::Owned) -> (Vec<u8>, Vec<u8>) {
        (C::encode_owned(input.0), K::encode_owned(input.1))
    }
}

impl<C, K> Decode for ChangeKey<C, K>
where
    C: Copy + FixedLengthEncoded + Decode + ToOwned<Owned = C>,
    K: Clone + Decode + ToOwned<Owned = K>,
{
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        let (raw_commit, raw_key) = input.split_at(C::LENGTH);
        let (commit, key) = (C::decode(raw_commit)?, K::decode(raw_key)?);
        Ok(Cow::Owned(ChangeKey(commit.into_owned(), key.into_owned())))
    }
}
