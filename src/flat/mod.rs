//! A multi-version flat key-value store.
//!
//! Each commit is a version of a key-value state: keys and values are byte
//! strings, and a commit changes some keys of its parent's state (writes a
//! value or deletes the key). The commits form a tree; its root part is
//! confirmed to a history, a chain of commits indexed by height, and the forks
//! off it are dropped. The history can be truncated back to a height, and
//! garbage-collected below a floor.
//!
//! It is built on the versioned key-value middleware: the pending part (the
//! commits not confirmed yet, in memory, persisted in the pending database)
//! and the history (in the historical database).

#[cfg(test)]
mod bench;
mod confirm;
mod error;
mod gc;
#[cfg(test)]
mod gc_tests;
mod history;
mod import;
#[cfg(test)]
mod import_tests;
#[cfg(test)]
mod iter_tests;
#[cfg(test)]
mod memory_tests;
#[cfg(test)]
mod pending_cleanup_tests;
mod removal;
#[cfg(test)]
mod removal_tests;
mod storage;
mod tables;
#[cfg(test)]
mod tests;
mod value;

pub use confirm::{AfterConfirm, ConfirmLimits, FlatConfirm};
pub use error::{FlatError, Result};
pub use gc::{HistoryReclaim, ReclaimBatch, ReclaimLimits};
pub use history::{Batch, FlatHistory, HistoryPin, PrefixIter};
pub use import::FlatImport;
pub use storage::{
    FlatMemory, FlatReader, FlatStorage, PendingCleanup, PendingCleanupLimits, PendingSnapshot,
};
pub use tables::{FlatHistoricalTable, FlatPendingTable};

pub use crate::{
    backends::{RocksDbMemory, RocksDbMemoryUsage},
    middlewares::{CommitID, CHANGE_ROOTS_PER_SNAPSHOT},
};
