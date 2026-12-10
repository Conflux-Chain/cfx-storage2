use std::marker::PhantomData;

use ethereum_types::H256;

use crate::backends::{TableNameTrait, TableRead, TableSchema};
use crate::errors::Result;

pub type CommitID = H256;
pub type HistoryNumber = u64;

/// The tables of a historical database, as named by its user.
///
/// The tables below are shared by every versioned key-value schema stored in
/// the database; each schema names its own change and index tables (see
/// [`super::table_schema::VersionedKeyValueSchema`]).
pub trait HistoricalTables: TableNameTrait {
    /// See [`CommitIDSchema`].
    const COMMIT_ID: Self;
    /// See [`HistoryNumberSchema`].
    const HISTORY_NUMBER: Self;
    /// See [`ReadableRangeSchema`].
    const READABLE_RANGE: Self;
}

/// `commit id → history number` of the historical commits.
pub struct CommitIDSchema<H>(PhantomData<H>);

impl<H> Clone for CommitIDSchema<H> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<H> Copy for CommitIDSchema<H> {}

impl<H: HistoricalTables> TableSchema for CommitIDSchema<H> {
    type TableName = H;
    const NAME: H = H::COMMIT_ID;
    type Key = CommitID;
    type Value = HistoryNumber;
}

/// `history number → commit id` of the historical commits.
pub struct HistoryNumberSchema<H>(PhantomData<H>);

impl<H> Clone for HistoryNumberSchema<H> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<H> Copy for HistoryNumberSchema<H> {}

impl<H: HistoricalTables> TableSchema for HistoryNumberSchema<H> {
    type TableName = H;
    const NAME: H = H::HISTORY_NUMBER;
    type Key = HistoryNumber;
    type Value = CommitID;
}

/// The ranges of heights whose state is readable: `end → start`, the range
/// `[start, end]` (`end` inclusive, `u64::MAX` for the open range at the top).
///
/// An imported commit is written with only the items its state needs, at the
/// heights of the commits that last wrote them; the heights below it, down to
/// the previous tip, have only these items and are not readable. With no row,
/// every height is readable. Otherwise the last range is open: the historical
/// tip is always readable.
pub struct ReadableRangeSchema<H>(PhantomData<H>);

impl<H> Clone for ReadableRangeSchema<H> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<H> Copy for ReadableRangeSchema<H> {}

impl<H: HistoricalTables> TableSchema for ReadableRangeSchema<H> {
    type TableName = H;
    const NAME: H = H::READABLE_RANGE;
    type Key = u64;
    type Value = u64;
}

/// The readable range `[start, end]` containing `height`, if any (one seek).
pub fn readable_range_containing<H: HistoricalTables>(
    table: &dyn TableRead<ReadableRangeSchema<H>>,
    height: u64,
) -> Result<Option<(u64, u64)>> {
    match table.iter(&height)?.next().transpose()? {
        None => {
            if table.iter_from_start()?.next().is_none() {
                Ok(Some((0, u64::MAX)))
            } else {
                Ok(None)
            }
        }
        Some((end, start)) => {
            let (start, end) = (*start, *end);
            Ok((start <= height).then_some((start, end)))
        }
    }
}

/// Converts a `height` to a `history_number`.
#[inline]
pub fn height_to_history_number(height: u64) -> HistoryNumber {
    height
}

/// Converts a `history_number` back to a `height`.
pub fn history_number_to_height(history_number: HistoryNumber) -> u64 {
    history_number
}
