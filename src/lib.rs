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
pub(crate) mod test_allocator {
    use std::{
        alloc::{GlobalAlloc, Layout},
        sync::atomic::{AtomicIsize, Ordering},
    };

    /// The alignment `malloc` guarantees on x86_64.
    const MIN_ALIGN: usize = 16;

    static CURRENT: AtomicIsize = AtomicIsize::new(0);
    static PEAK: AtomicIsize = AtomicIsize::new(0);

    fn counted(delta: isize) {
        let current = CURRENT.fetch_add(delta, Ordering::Relaxed) + delta;
        PEAK.fetch_max(current, Ordering::Relaxed);
    }

    /// The bytes allocated from Rust now, and the most since the last reset:
    /// RocksDB's allocations, from C++, are not counted.
    pub fn rust_heap() -> (isize, isize) {
        (CURRENT.load(Ordering::Relaxed), PEAK.load(Ordering::Relaxed))
    }

    /// Restarts the peak of [`rust_heap`] from the bytes allocated now.
    pub fn reset_rust_heap_peak() {
        PEAK.store(CURRENT.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    struct Jemalloc;

    unsafe impl GlobalAlloc for Jemalloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = if layout.align() <= MIN_ALIGN && layout.align() <= layout.size() {
                tikv_jemalloc_sys::malloc(layout.size()) as *mut u8
            } else {
                tikv_jemalloc_sys::aligned_alloc(layout.align(), layout.size()) as *mut u8
            };
            if !ptr.is_null() {
                counted(layout.size() as isize);
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            counted(-(layout.size() as isize));
            tikv_jemalloc_sys::free(ptr as *mut _)
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            if layout.align() <= MIN_ALIGN && layout.align() <= new_size {
                let new = tikv_jemalloc_sys::realloc(ptr as *mut _, new_size) as *mut u8;
                if !new.is_null() {
                    counted(new_size as isize - layout.size() as isize);
                }
                return new;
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
