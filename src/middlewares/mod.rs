#[cfg(fuzzing)]
pub mod commit_id_schema;

#[cfg(not(fuzzing))]
mod commit_id_schema;
mod key_value_store_bulks;
#[cfg(any(test, fuzzing))]
pub mod test_tables;

#[cfg(fuzzing)]
pub mod versioned_flat_key_value;

#[cfg(not(fuzzing))]
mod versioned_flat_key_value;

pub use commit_id_schema::{
    height_to_history_number, history_number_to_height, readable_range_containing, CommitID,
    CommitIDSchema, HistoricalTables, HistoryNumber, HistoryNumberSchema, ReadableRangeSchema,
};
pub use key_value_store_bulks::{ChangeKey, KeyValueStoreBulks};
// Not every store built on the middleware uses all of it.
#[allow(unused_imports)]
pub use versioned_flat_key_value::{
    confirm_ids_to_history, confirm_maps_at_heights_to_history,
    confirm_maps_at_heights_to_history_noting, confirm_maps_to_history, gc_history_below,
    gc_key_below, historical_tip, primitives_clear_pending_in_batches,
    primitives_clear_pending_schema, primitives_gc_until_height,
    PENDING_CLEANUP_RECORDS_PER_BATCH,
    primitives_initialize_empty_schema, primitives_recover_schema,
    primitives_verify_no_newer_records, primitives_verify_schema_is_empty, scan_history,
    table_schema, truncate_history_batch, truncate_history_from, truncate_ids_batch,
    truncate_ids_from, BitmapValidationError, BootstrapError,
    CurrentPrune, DeferredSnapshot, Garbage, HistoryIndexKey, PendingError, PendingKeyValueConfig,
    PushError, RecoverMap, RecoveryError, RootChanged, SnapshotReadError, SnapshotView,
    TreeWithTracker, TruncateLimits, VersionedStore, VersionedStoreCache, VersionedStoreReader,
    CHANGE_ROOTS_PER_SNAPSHOT,
};

#[cfg(test)]
#[allow(unused_imports)]
pub use versioned_flat_key_value::{pending_cleanup_test_hooks, snapshot_heights};
#[cfg(any(test, fuzzing))]
#[allow(unused_imports)]
pub use versioned_flat_key_value::{
    clear_dir, clear_dir_then_create, gen_random_commit_id, gen_updates, get_rng_for_test,
};
