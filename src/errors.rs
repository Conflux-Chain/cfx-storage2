use std::fmt::Debug;

use ark_serialize::SerializationError;
use thiserror::Error;

use crate::middlewares::{
    BitmapValidationError, BootstrapError, PendingError, PushError, RecoveryError,
    SnapshotReadError,
};

#[derive(Error, Debug)]
pub enum StorageError {
    #[error("unknown version")]
    VersionNotFound,

    #[error("commit id not found in the historical part")]
    CommitIDNotFound,

    #[error("commit id already in the historical part but try to add to pending")]
    CommitIdAlreadyExistsInHistory,

    #[error("backend db fails consistency check")]
    ConsistencyCheckFailure,

    #[error("database error {0:?}")]
    DatabaseError(#[from] DatabaseError),

    #[error("pending error {0:?}")]
    PendingError(#[from] PendingError),

    #[error("corrupted history indices: {0}")]
    CorruptedHistoryIndices(String),

    #[error("push error {0:?}")]
    PushError(#[from] PushError),

    #[error("recovery error {0:?}")]
    RecoveryError(#[from] RecoveryError),
    #[error("bootstrap error {0:?}")]
    BootstrapError(#[from] BootstrapError),
    #[error("snapshot read error {0:?}")]
    SnapshotReadError(#[from] SnapshotReadError),
    #[error("inconsistent pending part from recovery")]
    InconsistentPendingFromRecovery,

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("Database initialization failed: {0}")]
    DbInitError(String),

    #[error("MMR entry not found for commit {0:?}")]
    MmrEntryNotFound(crate::middlewares::CommitID),
    #[error("the state at {0:?} is not readable: it is outside the readable ranges")]
    StateUnavailable(crate::middlewares::CommitID),
    #[error("proof unavailable: {0}")]
    ProofUnavailable(String),
    #[error("historical GC refused: {0}")]
    HistoryGc(&'static str),
    #[error("snapshot sync: {0}")]
    SnapshotSync(#[from] SnapshotSyncError),
}

/// Errors of the LVMT chain-level snapshot sync (`lvmt::snapshot_sync`).
#[derive(Error, Debug, PartialEq, Eq)]
pub enum SnapshotSyncError {
    #[error("unsupported snapshot format version {0}")]
    UnsupportedFormatVersion(u8),
    #[error("malformed snapshot bytes: {0}")]
    Malformed(&'static str),
    #[error("commit {0:?} is not in the store")]
    CommitNotFound(crate::middlewares::CommitID),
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
        base: Option<(crate::middlewares::CommitID, u64)>,
        tip: Option<(crate::middlewares::CommitID, u64)>,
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

impl From<DecodeError> for StorageError {
    fn from(value: DecodeError) -> Self {
        Self::DatabaseError(DatabaseError::DecodeError(value))
    }
}

impl From<std::io::Error> for StorageError {
    fn from(value: std::io::Error) -> Self {
        Self::DatabaseError(DatabaseError::IoError(value))
    }
}

pub type Result<T> = ::std::result::Result<T, StorageError>;

#[derive(Error, Debug)]
pub enum DatabaseError {
    #[error("decode error {0:?}")]
    DecodeError(#[from] DecodeError),

    #[error("io error {0:?}")]
    IoError(std::io::Error),

    #[error("shared access error: {0}")]
    SharedAccessError(String),
}

pub type DbResult<T> = ::std::result::Result<T, DatabaseError>;

#[derive(Error, Debug, PartialEq)]
pub enum DecodeError {
    #[error("incorrect input length")]
    IncorrectLength,
    #[error("too short header")]
    TooShortHeader,
    #[error("Cannot parse crypto element")]
    CryptoError,
    #[error("Custom error: {0}")]
    Custom(&'static str),
    #[error("invalid bitmap data in decoded payload")]
    InvalidBitmap {
        #[from]
        source: BitmapValidationError,
    },
}

impl From<SerializationError> for DecodeError {
    fn from(value: SerializationError) -> Self {
        Self::CryptoError
    }
}

pub type DecResult<T> = ::std::result::Result<T, DecodeError>;

#[cfg(any(test, fuzzing))]
impl PartialEq for StorageError {
    fn eq(&self, other: &Self) -> bool {
        use StorageError::*;
        match (self, other) {
            (VersionNotFound, VersionNotFound) => true,
            (CommitIDNotFound, CommitIDNotFound) => true,
            (CommitIdAlreadyExistsInHistory, CommitIdAlreadyExistsInHistory) => true,
            (ConsistencyCheckFailure, ConsistencyCheckFailure) => true,
            (DatabaseError(e1), DatabaseError(e2)) => e1 == e2,
            (PendingError(e1), PendingError(e2)) => e1 == e2,
            (CorruptedHistoryIndices(e1), CorruptedHistoryIndices(e2)) => true,
            (PushError(e1), PushError(e2)) => e1 == e2,
            (BootstrapError(e1), BootstrapError(e2)) => e1 == e2,
            (RecoveryError(e1), RecoveryError(e2)) => e1 == e2,
            (SnapshotReadError(e1), SnapshotReadError(e2)) => e1 == e2,
            (InconsistentPendingFromRecovery, InconsistentPendingFromRecovery) => true,
            (InvalidConfig(e1), InvalidConfig(e2)) => e1 == e2,
            (DbInitError(e1), DbInitError(e2)) => e1 == e2,
            (MmrEntryNotFound(e1), MmrEntryNotFound(e2)) => e1 == e2,
            (StateUnavailable(e1), StateUnavailable(e2)) => e1 == e2,
            (ProofUnavailable(e1), ProofUnavailable(e2)) => e1 == e2,
            (HistoryGc(e1), HistoryGc(e2)) => e1 == e2,
            (SnapshotSync(e1), SnapshotSync(e2)) => e1 == e2,

            (VersionNotFound, _) => false,
            (CommitIDNotFound, _) => false,
            (CommitIdAlreadyExistsInHistory, _) => false,
            (ConsistencyCheckFailure, _) => false,
            (DatabaseError(_), _) => false,
            (PendingError(_), _) => false,
            (CorruptedHistoryIndices(_), _) => false,
            (PushError(_), _) => false,
            (BootstrapError(_), _) => false,
            (RecoveryError(_), _) => false,
            (SnapshotReadError(_), _) => false,
            (InconsistentPendingFromRecovery, _) => false,
            (InvalidConfig(_), _) => false,
            (DbInitError(_), _) => false,
            (MmrEntryNotFound(_), _) => false,
            (StateUnavailable(_), _) => false,
            (ProofUnavailable(_), _) => false,
            (HistoryGc(_), _) => false,
            (SnapshotSync(_), _) => false,
        }
    }
}

#[cfg(any(test, fuzzing))]
impl PartialEq for DatabaseError {
    fn eq(&self, other: &Self) -> bool {
        use DatabaseError::*;
        match (self, other) {
            (DecodeError(e1), DecodeError(e2)) => e1 == e2,
            (IoError(_), IoError(_)) => true,
            _ => false,
        }
    }
}
