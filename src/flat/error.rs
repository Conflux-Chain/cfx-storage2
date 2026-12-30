use thiserror::Error;

use crate::{
    errors::{DatabaseError, DecodeError, StorageError},
    middlewares::{CommitID, PendingError},
};

/// The errors of the flat store: those of the storage below it, and its own.
#[derive(Error, Debug)]
pub enum FlatError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// A confirmation or a garbage collection was refused: an import is
    /// being written.
    #[error("an import is being written")]
    ImportInProgress,
    /// The import does not go on top of the historical tip: its height is not
    /// above the tip.
    #[error("the import at height {height} is not above the historical tip {tip:?}")]
    ImportNotAboveTip {
        height: u64,
        tip: Option<(CommitID, u64)>,
    },
    /// The store is not writing this import (another one began since, or it
    /// was aborted, or the store was reopened).
    #[error("the store is not writing this import")]
    ImportNotInProgress,
    /// A truncation or an import step rewrote the history between two batches
    /// of an iteration: iterate again.
    #[error("the history was rewritten during the iteration")]
    HistoryRewritten,
    /// Another confirmation of the store is alive (prepared and not dropped),
    /// or, for an import, the history of a confirmation is written but not
    /// finished.
    #[error("a confirmation is in progress")]
    ConfirmInProgress,
    /// A truncation or an import rewrote the history since the confirmation
    /// was prepared, or it was prepared by another store: it ends, prepare
    /// again.
    #[error("the confirmation was cancelled by a rewrite of the history")]
    ConfirmCancelled,
    /// The confirmation was finished before its history was all written.
    #[error("the history of the confirmation is not all written")]
    ConfirmNotWritten,
    /// The confirmation does not reach the history written by an earlier one
    /// that was not finished: confirm at least up to it.
    #[error("the confirmation to height {height} is below the history written up to {written_to}")]
    ConfirmBelowHistory { height: u64, written_to: u64 },
    /// A truncation, or the end of an import, failed after it was decided but
    /// before it was done: open the store again, which does the rest.
    #[error("a truncation or an import failed midway: the store must be opened again")]
    ResetNotFinished,
}

pub type Result<T> = ::std::result::Result<T, FlatError>;

impl From<DatabaseError> for FlatError {
    fn from(value: DatabaseError) -> Self {
        Self::Storage(value.into())
    }
}

impl From<DecodeError> for FlatError {
    fn from(value: DecodeError) -> Self {
        Self::Storage(value.into())
    }
}

impl From<PendingError> for FlatError {
    fn from(value: PendingError) -> Self {
        Self::Storage(value.into())
    }
}

impl From<std::io::Error> for FlatError {
    fn from(value: std::io::Error) -> Self {
        Self::Storage(value.into())
    }
}

#[cfg(test)]
impl PartialEq for FlatError {
    fn eq(&self, other: &Self) -> bool {
        use FlatError::*;
        match (self, other) {
            (Storage(e1), Storage(e2)) => e1 == e2,
            (ImportInProgress, ImportInProgress) => true,
            (
                ImportNotAboveTip {
                    height: h1,
                    tip: t1,
                },
                ImportNotAboveTip {
                    height: h2,
                    tip: t2,
                },
            ) => h1 == h2 && t1 == t2,
            (ImportNotInProgress, ImportNotInProgress) => true,
            (HistoryRewritten, HistoryRewritten) => true,
            (ResetNotFinished, ResetNotFinished) => true,
            _ => false,
        }
    }
}
