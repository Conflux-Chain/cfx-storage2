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

/// The tests allocate with jemalloc, as the node does (the `test-jemalloc`
/// feature).
#[cfg(all(test, feature = "test-jemalloc"))]
mod test_allocator {
    use std::alloc::{GlobalAlloc, Layout};

    /// The alignment `malloc` guarantees on x86_64.
    const MIN_ALIGN: usize = 16;

    struct Jemalloc;

    unsafe impl GlobalAlloc for Jemalloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            if layout.align() <= MIN_ALIGN && layout.align() <= layout.size() {
                tikv_jemalloc_sys::malloc(layout.size()) as *mut u8
            } else {
                tikv_jemalloc_sys::aligned_alloc(layout.align(), layout.size()) as *mut u8
            }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, _layout: Layout) {
            tikv_jemalloc_sys::free(ptr as *mut _)
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            if layout.align() <= MIN_ALIGN && layout.align() <= new_size {
                return tikv_jemalloc_sys::realloc(ptr as *mut _, new_size) as *mut u8;
            }
            let new = self.alloc(Layout::from_size_align_unchecked(new_size, layout.align()));
            if !new.is_null() {
                std::ptr::copy_nonoverlapping(ptr, new, layout.size().min(new_size));
                self.dealloc(ptr, layout);
            }
            new
        }
    }

    #[global_allocator]
    static ALLOCATOR: Jemalloc = Jemalloc;
}
