//! A scan of the state at one history number, in key order, with one forward
//! iterator over the history indices.
//!
//! The index records of a key are next to each other, sorted by their end
//! version (the latest record last), and the keys are in the order of the
//! schema's keys. So a forward iterator meets each key once: the first of its
//! records ending at or above the version holds the last version at or below
//! it (see `get_versioned_key_previous`). Its value is in the latest record if
//! that version is the latest one, else one point read in the change table.

use super::{
    history_indices::HistoryIndices,
    table_schema::{HistoryChangeTable, HistoryIndicesTable, VersionedKeyValueSchema},
    HistoryIndexKey,
};
use crate::{
    backends::TableReader,
    errors::Result,
    middlewares::{HistoryNumber, KeyValueStoreBulks},
    traits::KeyValueStoreBulksTrait,
};

/// Visits, in key order, the keys from `from` (inclusive) that have a version
/// at or below `version`, with the last such version and their value there (a
/// tombstone included), until `visit` returns `false`.
///
/// Costs a read of every index record from `from` to the last key visited,
/// and a point read in the change table for each key whose value at `version`
/// is not its latest one.
pub fn scan_history<T: VersionedKeyValueSchema>(
    history_index_table: &TableReader<'_, HistoryIndicesTable<T>>,
    change_history_table: &KeyValueStoreBulks<'_, HistoryChangeTable<T>>,
    version: HistoryNumber,
    from: T::Key,
    mut visit: impl FnMut(T::Key, HistoryNumber, T::Value) -> Result<bool>,
) -> Result<()> {
    // The key whose records are being skipped: its record holding `version`
    // was met already, or it has none.
    let mut done: Option<T::Key> = None;
    for item in history_index_table.iter(&HistoryIndexKey(from, 0))? {
        let (index_key, record) = item?;
        let HistoryIndexKey(key, end) = index_key.as_ref();
        if done.as_ref() == Some(key) {
            continue;
        }
        if *end < version {
            continue;
        }
        // The first record of `key` ending at or above `version`.
        done = Some(key.clone());
        let found = match record.as_ref() {
            HistoryIndices::Latest {
                start_version_number,
                range_encoding,
                latest_value,
            } if start_version_number + range_encoding.max_offset() <= version => latest_value
                .clone()
                .map(|value| (start_version_number + range_encoding.max_offset(), value)),
            record => match record.last_le(version, *end)? {
                Some(found) => change_history_table
                    .get_versioned_key(&found, key)?
                    .map(|value| (found, value)),
                None => None,
            },
        };
        if let Some((found, value)) = found {
            if !visit(key.clone(), found, value)? {
                return Ok(());
            }
        }
    }
    Ok(())
}
