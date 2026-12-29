// The HTTP proof contains a single contract, its entire store, and the
// corresponding account. Avoid materializing a Vec for each branch field.
use super::*;
use crate::contracts::Error as ContractError;
use std::ops::Range;

#[derive(Default)]
pub(super) struct Packed {
    pub(super) bytes: Vec<u8>,
    pub(super) index: Vec<(Hash256, Range<u32>)>,
}

fn reserve<T>(v: &mut Vec<T>, n: usize, limit: usize) -> Result<(), ContractError> {
    let size = v.len().checked_add(n).ok_or(ContractError::ResourceLimit)?;
    if size > limit {
        return Err(ContractError::ResourceLimit);
    }
    if size > v.capacity() {
        let target = size.max(v.capacity().saturating_mul(2)).min(limit);
        v.try_reserve_exact(target - v.len())
            .map_err(|_| ContractError::ResourceLimit)?;
    }
    Ok(())
}
impl Packed {
    fn collect<S: NodeReader>(
        tree: &Contracts<S>,
        key: [u8; 32],
        b: &Budget,
    ) -> Result<Self, Error> {
        let mut packed = Self::default();
        let source = ReadBudget {
            store: tree.tree().store(),
            budget: b,
        };
        let check = !source.verify_node_hashes();
        let tree = Contracts::from_root(tree.root_hash(), source)?;
        tree.visit_proof(key, |hash, bytes| {
            // MemoryStore::put_node normally authenticates even a backend
            // that disables hash checks for historical proof lookups.
            if check && ae_crypto::blake2b_256(&bytes) != hash {
                return Err(ae_trie::Error::HashMismatch(hash).into());
            }
            reserve(&mut packed.index, 1, b.limits.max_entries)?;
            reserve(
                &mut packed.bytes,
                bytes.len(),
                b.limits.max_input_bytes.min(u32::MAX as usize),
            )?;
            let start = packed.bytes.len() as u32;
            packed.bytes.extend_from_slice(&bytes);
            packed.index.push((hash, start..packed.bytes.len() as u32));
            Ok(())
        })
        .map_err(|e| match e {
            ContractError::NotPresent => Error::NotPresent,
            e => Error::from(e),
        })?;
        // Repeated paths and shared subtrees appear just once in aec_poi.
        packed.index.sort_unstable_by_key(|(hash, _)| *hash);
        packed.index.dedup_by_key(|(hash, _)| *hash);
        for (hash, range) in &packed.index {
            b.entry(&hash.0)?;
            b.charge(range.len())?;
        }
        Ok(packed)
    }
}

impl Proofs {
    /// Serialize one contract and account from the same immutable snapshot.
    /// The input size also bounds the packed node arena and the final result.
    pub fn encode_contract<S: NodeReader + Clone>(
        roots: &StateRoots,
        key: [u8; 32],
        tree: &Contracts<S>,
        limits: Limits,
    ) -> Result<Vec<u8>, Error> {
        let mut proof = Self::new(roots);
        let root = proof.contracts.as_ref().ok_or(Error::NotPresent)?.root;
        if tree.root_hash() != Some(root) {
            return Err(Error::WrongRootHash);
        }
        // A complete proof can have millions of fields. An individual
        // database node remains subject to the backend's point-read bounds.
        let store = tree.tree().store();
        let node = store.decode_limits();
        let point = Limits {
            max_items: limits.max_items.min(node.max_items),
            max_depth: limits.max_depth.min(node.max_depth),
            ..limits
        };
        let packed = Packed::collect(tree, key, &Budget::new(point))?;
        let accounts = Accounts::from_root(roots.accounts, store.clone())?;
        proof
            .add_account(AccountPublicKey(key), &accounts, point)
            .map_err(|e| match e {
                Error::NotPresent => Error::EmptyAccountsProof,
                e => e,
            })?;
        proof.encode_parts(point, Some(&packed))
    }
}
