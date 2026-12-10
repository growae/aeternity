// aec_consensus_hc:create_consensus_call_contract_transaction and
// aec_eoe_gen_vote:convert_to_finalize_transaction, aeternity fa2a6d7.
use ae_crypto::{Ed25519SecretKey, blake2b_256};
use ae_protocol::NetworkProfile;
use ae_state::Trees;
use ae_trie::NodeReader;
use ae_tx::{CanonicalTransaction, SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Unsigned};

pub use crate::consensus_contract::transaction::Error;
use crate::consensus_contract::transaction::{self, Calldata, Request};
// Entropy availability is checked by the caller before this function. Its
// value is not substituted into calldata here. The FSM already selected the
// finalize seed when it obtained the voting quorum.
pub fn transaction<A: NodeReader, C: NodeReader>(
    trees: &Trees<A, C>,
    owner: AccountPublicKey,
    election_contract: [u8; 32],
    calldata: Vec<u8>,
    nonce_offset: &Unsigned,
) -> Result<Transaction, Error> {
    transaction::create(
        trees,
        Request {
            owner,
            contract: election_contract,
            calldata: Calldata::Decoded(calldata),
            amount: 0.into(),
            nonce_offset,
        },
    )
}
pub fn sign(
    tx: Transaction,
    key: &Ed25519SecretKey,
    network: &NetworkProfile,
) -> SignedTransaction<Transaction> {
    let mut payload = network.network_id().to_vec();
    payload.extend_from_slice(&blake2b_256(&tx.encode()).0);
    SignedTransaction::new(tx, vec![key.sign(&payload)])
}
// The supervisor reserves a second nonce only when fork finalization succeeded.
pub fn length_nonce_offset(fork_succeeded: bool) -> Unsigned {
    if fork_succeeded { 2.into() } else { 1.into() }
}
