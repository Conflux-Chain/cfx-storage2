use ethereum_types::H256;

use crate::backends::{HistoricalTableName, TableRead, TableSchema};
use crate::errors::Result;

pub type CommitID = H256;
pub type HistoryNumber = u64;

#[derive(Clone, Copy)]
pub struct CommitIDSchema;

impl TableSchema for CommitIDSchema {
    type TableName = HistoricalTableName;
    const NAME: HistoricalTableName = HistoricalTableName::CommitID;
    type Key = CommitID;
    type Value = HistoryNumber;
}

#[derive(Clone, Copy)]
pub struct HistoryNumberSchema;

impl TableSchema for HistoryNumberSchema {
    type TableName = HistoricalTableName;
    const NAME: HistoricalTableName = HistoricalTableName::HistoryNumber;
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
#[derive(Clone, Copy)]
pub struct ReadableRangeSchema;

impl TableSchema for ReadableRangeSchema {
    type TableName = HistoricalTableName;
    const NAME: HistoricalTableName = HistoricalTableName::ReadableRange;
    type Key = u64;
    type Value = u64;
}

/// The readable range `[start, end]` containing `height`, if any (one seek).
pub fn readable_range_containing(
    table: &dyn TableRead<ReadableRangeSchema>,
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
