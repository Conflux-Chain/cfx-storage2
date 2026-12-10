//! The errors of LVMT: the errors of the storage below it, and those of the
//! LVMT proofs, the MMR and the snapshot sync.

use thiserror::Error;

use crate::{
    errors::{DatabaseError, DecodeError, StorageError},
    middlewares::{CommitID, PendingError},
};

#[derive(Error, Debug)]
pub enum LvmtError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("MMR entry not found for commit {0:?}")]
    MmrEntryNotFound(CommitID),
    #[error("proof unavailable: {0}")]
    ProofUnavailable(String),
    #[error("snapshot sync: {0}")]
    SnapshotSync(#[from] SnapshotSyncError),
}

pub type Result<T> = ::std::result::Result<T, LvmtError>;

impl From<DatabaseError> for LvmtError {
    fn from(value: DatabaseError) -> Self {
        Self::Storage(value.into())
    }
}

impl From<DecodeError> for LvmtError {
    fn from(value: DecodeError) -> Self {
        Self::Storage(value.into())
    }
}

impl From<PendingError> for LvmtError {
    fn from(value: PendingError) -> Self {
        Self::Storage(value.into())
    }
}

impl From<std::io::Error> for LvmtError {
    fn from(value: std::io::Error) -> Self {
        Self::Storage(value.into())
    }
}

/// Errors of the LVMT chain-level snapshot sync (`lvmt::snapshot_sync`).
#[derive(Error, Debug, PartialEq, Eq)]
pub enum SnapshotSyncError {
    #[error("unsupported snapshot format version {0}")]
    UnsupportedFormatVersion(u8),
    #[error("malformed snapshot bytes: {0}")]
    Malformed(&'static str),
    #[error("commit {0:?} is not in the store")]
    CommitNotFound(CommitID),
    #[error("manifest is {size} bytes, over the limit of {max}")]
    ManifestTooLarge { size: usize, max: usize },
    #[error("chunk is {size} bytes, over the limit of {max}")]
    ChunkTooLarge { size: usize, max: usize },
    #[error("chunk is not listed in the manifest")]
    UnknownChunk,
    #[error("{0} chunks of the manifest have not been applied")]
    Incomplete(usize),
    #[error("snapshot fails verification: {0}")]
    Invalid(&'static str),
    /// The import goes on top of the store's historical tip, named as the base
    /// of the manifest (`None`: an empty store); they differ. Truncate the store
    /// or ask for a snapshot with the right base.
    #[error("the base of the snapshot is {base:?}, the historical tip of the store is {tip:?}")]
    BaseIsNotTheTip {
        base: Option<(CommitID, u64)>,
        tip: Option<(CommitID, u64)>,
    },
    /// The base's state root is not proven in the `hroot` of `N`: the local
    /// history is on another fork than `N` (or the manifest is forged).
    /// Truncate to the common ancestor and ask again.
    #[error("the base of the snapshot is not an ancestor of the snapshot's commit")]
    BaseNotAncestor,
    /// The store is not writing this import (another one began since, or it
    /// was aborted, or the store was reopened).
    #[error("the store is not writing this import")]
    ImportNotInProgress,
    /// A truncation or an import step was refused: a snapshot export is being
    /// prepared through a [`crate::HistoricalReader`]. Retry once it is
    /// done.
    #[error("a snapshot export is being prepared")]
    ExportBeingPrepared,
}

#[cfg(any(test, fuzzing))]
impl PartialEq for LvmtError {
    fn eq(&self, other: &Self) -> bool {
        use LvmtError::*;
        match (self, other) {
            (Storage(e1), Storage(e2)) => e1 == e2,
            (MmrEntryNotFound(e1), MmrEntryNotFound(e2)) => e1 == e2,
            (ProofUnavailable(e1), ProofUnavailable(e2)) => e1 == e2,
            (SnapshotSync(e1), SnapshotSync(e2)) => e1 == e2,
            _ => false,
        }
    }
}
