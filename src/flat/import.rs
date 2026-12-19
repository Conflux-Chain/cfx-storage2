//! Importing the whole state of a commit `N` at its height, above the
//! historical tip `L` (or into an empty store).
//!
//! The state comes in chunks, each written into the history at the height of
//! `N` as soon as it comes, and a marker in the historical db names the import
//! while it is written. Finishing writes the commit row of `N`, the readable
//! ranges and drops the marker in one batch: `N` becomes the historical tip
//! and the heights in `(L, N)` are not readable. Until then, opening the store
//! (after a stop) or [`FlatStorage::abort_import`] removes what was written,
//! back to `L`, by truncating the history at the height of `N`.
//!
//! The chunks hold the state of `N`, not the changes since `L`: finishing
//! writes a deletion at `N` for every key with a value at `L` that the chunks
//! did not write. The state of `N` does not depend on `L` being an ancestor
//! of `N`; the history below `N` does: it stays the chain of `L`, read by
//! height (e.g. [`FlatStorage::truncate_history`]). If `L` may not be an
//! ancestor of `N`, finish with [`FlatStorage::finish_import_raising_floor`]:
//! the history below `N` is then not readable from the same batch on.

use std::{borrow::Cow, collections::HashMap, sync::atomic::Ordering};

use super::{
    gc::{confirm_noting_overwrites, HistoryReclaim},
    storage::FlatStorage,
    tables::{FlatHistoricalTable, FlatKeyValues, FlatPendingTable, ReadableRangeTable},
    value::StoredValue,
    FlatError, Result,
};
use crate::{
    backends::{
        serde::{Decode, Encode},
        DatabaseTrait, TableRead, TableSchema, WriteSchemaTrait,
    },
    errors::{DecResult, DecodeError, StorageError},
    middlewares::{
        confirm_ids_to_history, height_to_history_number, historical_tip, scan_history,
        table_schema::{HistoryChangeTable, HistoryIndicesTable},
        CommitID, KeyValueStoreBulks,
    },
};

/// The import being written: its base (the historical tip below it, `None`
/// for an empty store) and its commit and height.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct ImportMarker {
    pub base: Option<(CommitID, u64)>,
    pub commit: CommitID,
    pub height: u64,
}

const MARKER_WITH_BASE: usize = 1 + 2 * (32 + 8);
const MARKER_WITHOUT_BASE: usize = 1 + 32 + 8;

impl Encode for ImportMarker {
    fn encode(&self) -> Cow<[u8]> {
        let mut out = Vec::with_capacity(MARKER_WITH_BASE);
        match self.base {
            Some((commit, height)) => {
                out.push(1);
                out.extend_from_slice(commit.as_bytes());
                out.extend_from_slice(&height.to_be_bytes());
            }
            None => out.push(0),
        }
        out.extend_from_slice(self.commit.as_bytes());
        out.extend_from_slice(&self.height.to_be_bytes());
        Cow::Owned(out)
    }
}

impl Decode for ImportMarker {
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        let commit_and_height = |bytes: &[u8]| {
            (
                CommitID::from_slice(&bytes[..32]),
                u64::from_be_bytes(bytes[32..40].try_into().expect("8 bytes")),
            )
        };
        let (base, rest) = match (input.first(), input.len()) {
            (Some(1), MARKER_WITH_BASE) => (Some(commit_and_height(&input[1..])), &input[41..]),
            (Some(0), MARKER_WITHOUT_BASE) => (None, &input[1..]),
            _ => return Err(DecodeError::IncorrectLength),
        };
        let (commit, height) = commit_and_height(rest);
        Ok(Cow::Owned(ImportMarker {
            base,
            commit,
            height,
        }))
    }
}

/// The marker of the import being written, under key 0.
#[derive(Clone, Copy)]
pub(super) struct ImportInProgressTable;

impl TableSchema for ImportInProgressTable {
    type TableName = FlatHistoricalTable;
    const NAME: FlatHistoricalTable = FlatHistoricalTable::ImportInProgress;
    type Key = u64;
    type Value = ImportMarker;
}

/// An import being written, see [`FlatStorage::begin_import`].
#[derive(Debug)]
pub struct FlatImport {
    marker: ImportMarker,
    /// Which import of the store's life this is.
    session: u64,
}

impl FlatImport {
    pub fn commit(&self) -> CommitID {
        self.marker.commit
    }

    pub fn height(&self) -> u64 {
        self.marker.height
    }
}

/// How many deletions finishing an import writes per batch.
const DELETIONS_PER_BATCH: usize = 100_000;

impl<D: DatabaseTrait<FlatHistoricalTable>, P: DatabaseTrait<FlatPendingTable>> FlatStorage<D, P> {
    /// The marker of the import being written, if any.
    pub(super) fn import_marker(&self) -> Result<Option<ImportMarker>> {
        Ok(self
            .historical_db
            .view::<ImportInProgressTable>()?
            .get(&0)?
            .map(|marker| marker.into_owned()))
    }

    /// Begins the import of the state of `commit` at `height`, above the
    /// historical tip (or into an empty store); an import being written is
    /// removed first. The pending part stays until the import is finished.
    ///
    /// If the historical tip may not be an ancestor of `commit`, finish with
    /// [`Self::finish_import_raising_floor`] (see the module docs).
    ///
    /// Fails with [`FlatError::ConfirmInProgress`] while a confirmation is
    /// alive, or while the history of one is written and not finished (see
    /// [`super::FlatConfirm`]): finish it first.
    pub fn begin_import(&mut self, commit: CommitID, height: u64) -> Result<FlatImport> {
        if self.history.confirming.load(Ordering::Acquire)
            || historical_tip(&self.historical_db)? != self.historical_tip()?
        {
            return Err(FlatError::ConfirmInProgress);
        }
        self.abort_import()?;
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        history.count_rewrite();
        let base = self.historical_tip()?;
        if base.is_some_and(|(_, tip)| tip >= height) {
            return Err(FlatError::ImportNotAboveTip { height, tip: base });
        }
        let marker = ImportMarker {
            base,
            commit,
            height,
        };
        let write_schema = D::write_schema();
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), Some(Cow::Owned(marker))));
        self.historical_db.commit(write_schema)?;
        self.import_sessions += 1;
        self.importing = Some(self.import_sessions);
        Ok(FlatImport {
            marker,
            session: self.import_sessions,
        })
    }

    fn check_session(&self, import: &FlatImport) -> Result<()> {
        if self.importing != Some(import.session) {
            return Err(FlatError::ImportNotInProgress);
        }
        Ok(())
    }

    /// Writes a chunk of the state of the import: keys and their values. A key
    /// must not be in two chunks.
    pub fn import_chunk(
        &mut self,
        import: &FlatImport,
        items: impl IntoIterator<Item = (Box<[u8]>, Box<[u8]>)>,
    ) -> Result<()> {
        self.check_session(import)?;
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        history.count_rewrite();
        let map: HashMap<Box<[u8]>, StoredValue> = items
            .into_iter()
            .map(|(key, value)| (key, StoredValue::value(&value)))
            .collect();
        let write_schema = D::write_schema();
        let _writes = history.writes.lock();
        confirm_noting_overwrites(
            self.historical_db.clone(),
            [(import.height(), map)],
            &write_schema,
        )?;
        self.historical_db.commit(write_schema)?;
        Ok(())
    }

    /// Finishes the import: its commit becomes the historical tip, with the
    /// state of the chunks written; the heights between the previous tip and
    /// it are not readable. The pending part starts again on it.
    pub fn finish_import(&mut self, import: FlatImport) -> Result<()> {
        self.finish(import, false).map(|_| ())
    }

    /// Like [`Self::finish_import`], but in the same batch also raises the
    /// floor ([`Self::gc_history_deferring_reclaim`]) to the height of the
    /// import, lowered to the lowest pinned height
    /// ([`super::HistoryPin`]): the history below it is not readable once
    /// this returns, nor after a stop. For an import whose base (the previous
    /// historical tip) may not be an ancestor of its commit.
    ///
    /// Returns the floor applied, and the reclamation of the history below it,
    /// to run after releasing the lock around the store.
    pub fn finish_import_raising_floor(
        &mut self,
        import: FlatImport,
    ) -> Result<(u64, HistoryReclaim<D>)> {
        let floor = self.finish(import, true)?.expect("raised");
        Ok((floor, self.history_reclaim()))
    }

    /// Finishes `import`; with `raise_floor`, raises the floor to its height
    /// (lowered to the lowest pin) and returns it.
    fn finish(&mut self, import: FlatImport, raise_floor: bool) -> Result<Option<u64>> {
        self.check_session(&import)?;
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        history.count_rewrite();
        let marker = import.marker;
        let number = height_to_history_number(marker.height);
        let db = self.historical_db.clone();

        // The keys with a value at the base that the chunks did not write:
        // their last version below the import is below its height. Found in
        // batches, each written before the next is looked for.
        if marker.base.is_some() {
            let index = db.view::<HistoryIndicesTable<FlatKeyValues>>()?;
            let changes = KeyValueStoreBulks::new(db.view::<HistoryChangeTable<FlatKeyValues>>()?);
            let mut from = Some(Box::<[u8]>::from(&[][..]));
            while let Some(start) = from.take() {
                let mut deletions = HashMap::new();
                scan_history::<FlatKeyValues>(
                    &index,
                    &changes,
                    number,
                    start,
                    |key, version, value| {
                        if deletions.len() >= DELETIONS_PER_BATCH {
                            from = Some(key);
                            return Ok(false);
                        }
                        if version < number && !value.is_tombstone() {
                            deletions.insert(key, StoredValue::tombstone());
                        }
                        Ok(true)
                    },
                )?;
                if !deletions.is_empty() {
                    let write_schema = D::write_schema();
                    let _writes = history.writes.lock();
                    confirm_noting_overwrites(
                        db.clone(),
                        [(marker.height, deletions)],
                        &write_schema,
                    )?;
                    db.commit(write_schema)?;
                }
            }
        }

        let write_schema = D::write_schema();
        confirm_ids_to_history::<_, D>(
            db.clone(),
            marker.height,
            &nonempty::NonEmpty::new(marker.commit),
            &write_schema,
        )?;
        // The readable ranges `(end, start)`: the open one ends at the base,
        // and a new open one starts at the import.
        let ranges = db.view::<ReadableRangeTable>()?;
        let mut rows = vec![];
        for item in ranges.iter_from_start()? {
            let (end, start) = item?;
            rows.push((*end, *start));
        }
        if let Some((_, base_height)) = marker.base {
            let start = match rows.last() {
                Some(&(u64::MAX, start)) => start,
                // No range written: every height is readable.
                None => 0,
                Some(_) => return Err(StorageError::ConsistencyCheckFailure.into()),
            };
            rows.pop();
            rows.push((base_height, start));
        }
        rows.retain(|&(end, _)| end != u64::MAX);
        rows.push((u64::MAX, marker.height));
        // Cut at the floor, if raised.
        let floor = raise_floor.then(|| {
            history
                .lowest_pin()
                .map_or(marker.height, |pin| pin.min(marker.height))
        });
        for (end, start) in rows {
            let row = match floor {
                Some(floor) if end < floor => None,
                Some(floor) => Some(Cow::Owned(start.max(floor))),
                None => Some(Cow::Owned(start)),
            };
            write_schema.write::<ReadableRangeTable>((Cow::Owned(end), row));
        }
        write_schema.write::<ImportInProgressTable>((Cow::Owned(0), None));
        db.commit(write_schema)?;
        self.importing = None;
        self.reopen()?;
        Ok(floor)
    }

    /// Removes the import being written, if any: the store goes back to its
    /// base. Returns whether there was one. Also done when the store is
    /// opened.
    pub fn abort_import(&mut self) -> Result<bool> {
        let Some(marker) = self.import_marker()? else {
            self.importing = None;
            return Ok(false);
        };
        let history = self.history.clone();
        let _rewrite = history.lock.write();
        history.count_rewrite();
        self.importing = None;
        self.remove_history_from(marker.base.map(|(_, height)| height), D::write_schema())?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_marker_round_trip() {
        for base in [None, Some((CommitID::repeat_byte(3), 7))] {
            let marker = ImportMarker {
                base,
                commit: CommitID::repeat_byte(9),
                height: 1 << 40,
            };
            let decoded = ImportMarker::decode(&marker.encode()).unwrap().into_owned();
            assert_eq!(decoded, marker);
        }
        assert!(ImportMarker::decode(&[1, 2, 3]).is_err());
    }
}
