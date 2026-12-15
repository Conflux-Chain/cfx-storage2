//! The errors inside `StorageError` can be named from outside the crate.

use cfx_storage2::{PendingError, StorageError};

fn is_multiple_roots(e: &StorageError) -> bool {
    matches!(
        e,
        StorageError::PendingError(PendingError::MultipleRootsNotAllowed)
    )
}

#[test]
fn pending_error_can_be_matched() {
    assert!(is_multiple_roots(
        &PendingError::MultipleRootsNotAllowed.into()
    ));
    assert!(!is_multiple_roots(
        &PendingError::InvalidAncestorHeight.into()
    ));
}
