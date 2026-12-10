use blake2::{Blake2s, Digest};
use ethereum_types::H256;

use std::borrow::Cow;

use crate::lvmt::table_name::{HistoricalTableName, PendingTableName};
use crate::{
    backends::{
        serde::{Decode, Encode},
        TableSchema,
    },
    errors::{DecResult, DecodeError},
    middlewares::CommitID,
};

use super::{proof::StateRootParts, types::CurvePointWithVersion};

pub type StateRoot = H256;

/// Domain tag of the state root hash. Disjoint from the leaf tags of the
/// auth-change tree (`0` for key-value changes, `1` for AMT changes) and the
/// MMR tags (`3`–`5`).
const STATE_ROOT_FLAG: u8 = 2;

/// The auth-change root of a commit without any change (empty tree).
pub const EMPTY_AUTH_CHANGE_ROOT: H256 = H256::zero();

/// `state_root = blake2s(STATE_ROOT_FLAG ‖ encode(root AMT commitment) ‖ auth-change root ‖ hroot)`.
///
/// The root AMT commitment is excluded from the auth-change tree, so it enters
/// the state root here directly. The auth-change root is the hash of the root
/// node of this commit's auth-change tree, or [`EMPTY_AUTH_CHANGE_ROOT`] if the
/// commit has no change. `hroot` accumulates the state roots of the commit's
/// ancestors (see [`super::mmr`]), [`super::mmr::EMPTY_HROOT`] for the first
/// commit.
pub fn compute_state_root(
    root_commitment: &CurvePointWithVersion,
    auth_change_root: &H256,
    hroot: &H256,
) -> StateRoot {
    let mut hasher = Blake2s::new();
    hasher.update([STATE_ROOT_FLAG]);
    hasher.update(root_commitment.encode().as_ref());
    hasher.update(auth_change_root.as_bytes());
    hasher.update(hroot.as_bytes());
    H256(hasher.finalize().into())
}
#[derive(Clone, Copy)]
pub struct StateRootTable;
impl TableSchema for StateRootTable {
    type TableName = PendingTableName;
    const NAME: PendingTableName = PendingTableName::StateRoot;

    type Key = CommitID;
    type Value = StateRoot;
}

/// `commit id → state root parts` of the anchor commits whose state is not
/// readable: the commits that last wrote an item of an imported commit, below
/// it. Their items are in the store, at their heights, and their auth-change
/// trees in the pending db; their state roots, parents' MMR entries and root
/// commitments are not. In the historical db.
#[derive(Clone, Copy)]
pub struct AnchorCommitTable;

impl TableSchema for AnchorCommitTable {
    type TableName = HistoricalTableName;
    const NAME: HistoricalTableName = HistoricalTableName::AnchorCommit;

    type Key = CommitID;
    type Value = StateRootParts;
}

impl Encode for StateRootParts {
    fn encode(&self) -> Cow<[u8]> {
        let mut out = self.root_commitment.encode().into_owned();
        out.extend_from_slice(self.auth_change_root.as_bytes());
        out.extend_from_slice(self.hroot.as_bytes());
        Cow::Owned(out)
    }
}

impl Decode for StateRootParts {
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        let split = input
            .len()
            .checked_sub(64)
            .ok_or(DecodeError::IncorrectLength)?;
        let (commitment, hashes) = input.split_at(split);
        Ok(Cow::Owned(StateRootParts {
            root_commitment: CurvePointWithVersion::decode(commitment)?.into_owned(),
            auth_change_root: H256::from_slice(&hashes[..32]),
            hroot: H256::from_slice(&hashes[32..]),
        }))
    }
}
