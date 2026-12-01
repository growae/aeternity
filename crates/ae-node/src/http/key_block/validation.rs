// aec_conductor:add_block, aec_validation and native consensus callbacks,
// aeternity fa2a6d7. Copyright Aeternity developers. ISC: LICENSE.
use super::{Decoded, number};
use ae_consensus::{cuckoo::EdgeBits, target::Target};
use ae_protocol::ConsensusAlgorithm;
use ae_types::{AccountPublicKey, Hash256, Signature};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::collections::BTreeMap;

pub struct Prevalidation<'a> {
    // Selected from the captured chain's actual schedule at the original
    // height. A wide integer uses the final schedule entry, never low bits.
    pub protocol: u32,
    pub algorithm: ConsensusAlgorithm,
    pub now_ms: u64,
    pub edge_bits: EdgeBits,
    pub checkpoints: &'a BTreeMap<u64, Hash256>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrevalidationError {
    Rejected,
    Internal,
}
impl Decoded {
    // This is the caller-side native check, before the conductor mailbox.
    // Success is NOT permission to persist serialized bytes. The original
    // record (including wide height) still requires contextual admission.
    pub fn validate_before_conductor(
        &self,
        context: &Prevalidation<'_>,
    ) -> Result<(), PrevalidationError> {
        use PrevalidationError::{Internal, Rejected};
        // aec_hard_forks asserts height before aec_validation is invoked.
        let height = number(&self.height).map_err(|_| Internal)?;
        if height < BigInt::from(0) {
            return Err(Internal);
        }
        // Cuckoo's dirty pre-conductor whitelist precedes protocol and seal.
        if context.algorithm == ConsensusAlgorithm::Cuckoo
            && let Some(expected) = height.to_u64().and_then(|h| context.checkpoints.get(&h))
        {
            let bytes = self.serialize_native().map_err(|_| Internal)?;
            if ae_crypto::blake2b_256(&bytes) != *expected {
                return Err(Rejected);
            }
        }
        if self.version != serde_json::json!(context.protocol) {
            return Err(Rejected);
        }
        let nonce = self.nonce.as_u64().ok_or(Internal)?;
        match context.algorithm {
            ConsensusAlgorithm::OnDemand => {}
            ConsensusAlgorithm::Cuckoo => {
                let mut blank = self.clone();
                blank.nonce = serde_json::json!(0);
                blank.seal = None;
                let bytes = blank.serialize_native().map_err(|_| Internal)?;
                let target = self.target.as_u64().ok_or(Internal)?;
                // aeminer_pow_cuckoo's list guard raises for no_value.
                let proof: Vec<u64> = self
                    .seal
                    .as_ref()
                    .ok_or(Internal)?
                    .iter()
                    .copied()
                    .map(u64::from)
                    .collect();
                if !ae_consensus::cuckoo::verify(
                    &bytes,
                    nonce,
                    &proof,
                    Target(target as u32),
                    context.edge_bits.get(),
                ) {
                    return Err(Rejected);
                }
            }
            ConsensusAlgorithm::Hyperchain => {
                // Native lists:split raises on no_value. Preserve this
                // distinction from a present seal with invalid padding.
                let seal = self.seal.as_ref().ok_or(Internal)?;
                if seal[16] > 1 || seal[17..].iter().any(|n| *n != 0) {
                    return Err(Rejected);
                }
                let mut blank = self.clone();
                blank.seal = None;
                let bytes = blank.serialize_native().map_err(|_| Internal)?;
                let mut signature = [0; 64];
                for (bytes, word) in signature.chunks_exact_mut(4).zip(&seal[..16]) {
                    bytes.copy_from_slice(&word.to_be_bytes());
                }
                if !ae_crypto::verify_ed25519(
                    &AccountPublicKey(self.miner),
                    &bytes,
                    &Signature(signature),
                ) && self.target != serde_json::json!(0)
                {
                    return Err(Rejected);
                }
            }
        }
        // Native term ordering rejects a string time. Compare the untruncated
        // integer, including the OAS schema's values just above u64::MAX.
        if number(&self.time).map_or(true, |time| {
            time >= BigInt::from(context.now_ms) + 540_000u32
        }) {
            return Err(Rejected);
        }
        Ok(())
    }
}
