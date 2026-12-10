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
            _ => false,
        }
    }
}
