#![allow(dead_code, unused_variables)]

pub mod backends;
pub mod errors;
mod example;

#[cfg(fuzzing)]
pub mod lvmt;

#[cfg(not(fuzzing))]
mod lvmt;

mod macros;

#[cfg(fuzzing)]
pub mod middlewares;

#[cfg(not(fuzzing))]
mod middlewares;

pub mod traits;
pub mod types;
mod utils;

pub use errors::{Result, SnapshotSyncError, StorageError};
/// See the `test-hooks` feature.
#[cfg(feature = "test-hooks")]
pub use lvmt::export_pauses;
pub use lvmt::{
    compute_state_root,
    types::{AuthChangeKey, AuthChangeNode, CurvePointWithVersion},
    verify_lvmt_proof, Anchor, AnchoredAmt, AnchoredKey, Applied, AuthChangeProof, ChunkId,
    ExportPin, HistoricalReader, ImportSession, LayerProof, LvmtProof, LvmtProofError,
    LvmtSnapshot, LvmtStorage, LvmtStore, LvmtStoreReader, LvmtValue, Manifest, ManifestHeader,
    MmrProof, PendingCleanup, PendingSnapshot, PreparedCommit, ProofConfig, SnapshotChunk,
    SnapshotExport, StateRoot, StateRootParts, EMPTY_AUTH_CHANGE_ROOT, EMPTY_HROOT,
    SNAPSHOT_FORMAT_VERSION,
};
/// The errors carried by the variants of [`StorageError`], so that callers can
/// match on them (e.g. `PendingError::MultipleRootsNotAllowed`).
pub use middlewares::{
    BitmapValidationError, BootstrapError, PendingError, PushError, RecoveryError,
    SnapshotReadError,
};
