#![allow(dead_code, unused_variables)]

pub mod backends;
pub mod errors;
pub mod flat;

#[cfg(all(feature = "lvmt", fuzzing))]
pub mod lvmt;

#[cfg(all(feature = "lvmt", not(fuzzing)))]
mod lvmt;

#[cfg(fuzzing)]
pub mod middlewares;

#[cfg(not(fuzzing))]
mod middlewares;

pub mod traits;
pub mod types;
mod utils;

pub use errors::{Result, StorageError};
/// See the `test-hooks` feature.
#[cfg(feature = "test-hooks")]
pub use lvmt::export_pauses;
#[cfg(feature = "lvmt")]
pub use lvmt::{
    compute_state_root,
    types::{AuthChangeKey, AuthChangeNode, CurvePointWithVersion},
    verify_lvmt_proof, Anchor, AnchoredAmt, AnchoredKey, Applied, AuthChangeProof, ChunkId,
    ExportPin, HistoricalReader, ImportSession, LayerProof, LvmtError, LvmtProof, LvmtProofError,
    LvmtSnapshot, LvmtStorage, LvmtStore, LvmtStoreReader, LvmtValue, Manifest, ManifestHeader,
    MmrProof, PendingCleanup, PendingSnapshot, PreparedCommit, ProofConfig, SnapshotChunk,
    SnapshotExport, SnapshotSyncError, StateRoot, StateRootParts, EMPTY_AUTH_CHANGE_ROOT,
    EMPTY_HROOT, SNAPSHOT_FORMAT_VERSION,
};
/// The errors carried by the variants of [`StorageError`], so that callers can
/// match on them (e.g. `PendingError::MultipleRootsNotAllowed`).
pub use middlewares::{
    BitmapValidationError, BootstrapError, PendingError, PushError, RecoveryError,
    SnapshotReadError,
};
