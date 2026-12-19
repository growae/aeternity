use super::*;
use ae_execution::{Context, transactions::batch};
use ae_types::AccountPublicKey;

const ORACLE: &str = "58bf358a319ad7dfaa2701d15208671989259496c7c986e39252c64553be7526";
const OBJECT: &str =
    "ea14018e74686520717565727920737065639174686520726573706f6e73652073706563824e20821ce700";
const EXPIRY_KEY: &str = "10000000020a000039ce10000000020cb7dcac363b65940812ac6fe6b8a98e6bafdfd549e03d1a9422cf19c4c972996e3f270de3c954b8d45a9efaeb260008";

// Check the expiry index separately. The state commitment omits that trie.
pub(super) fn oracle(view: &repo::View<Snapshot<'_>>, id: Hash256, live: bool) {
    let trees = view.trees(id, Default::default()).unwrap();
    let objects = continuation::entries(trees.oracles.tree());
    let expiry = continuation::entries(trees.oracles.cache());
    let key: [u8; 32] = hex::decode(ORACLE).unwrap().try_into().unwrap();
    let actual = trees.oracles.oracle(key).unwrap();
    if live {
        let value = hex::decode(OBJECT).unwrap();
        let oracle = actual.unwrap();
        assert_eq!(oracle.expires_by, 7399u64.into());
        assert_eq!(oracle.query_fee, 20_000u64.into());
        assert_eq!(oracle.serialize().unwrap(), value);
        assert_eq!(objects, [(key.to_vec(), value)]);
        assert_eq!(expiry, [(hex::decode(EXPIRY_KEY).unwrap(), vec![0])]);
    } else {
        assert!(actual.is_none() && objects.is_empty() && expiry.is_empty());
        assert_eq!(trees.oracles.tree().root_hash(), None);
        assert_eq!(trees.oracles.cache().root_hash(), None);
    }
}

pub(super) fn boundary(view: &repo::View<Snapshot<'_>>) {
    let before = view.canonical_key(7399).unwrap().unwrap();
    let after = view.canonical_key(7400).unwrap().unwrap();
    assert_eq!(
        view.require_header(after).unwrap().common().previous_hash,
        before.0
    );
    oracle(view, before, true);
    oracle(view, after, false);
}

// The zero transfer is followed by three more payments to the same account.
// Its recipient is unchanged at prefix three, but not at the end of the block.
pub(super) fn payment_prefixes(
    view: &repo::View<Snapshot<'_>>,
    micro: &ae_chain::block::MicroBlock,
    window: &J,
) {
    let parent = Hash256(micro.header.common.previous_hash);
    assert_eq!(view.canonical_key(7400).unwrap(), Some(parent));
    let transactions = &micro.transactions;
    assert_eq!(transactions.len(), 7);
    let ae_tx::TransactionLeaf::Spend(payment) = transactions[2].transaction().view().leaf() else {
        panic!("expected zero payment")
    };
    assert_eq!(payment.amount(), &0u64.into());
    let sender = payment.sender();
    let recipient = AccountPublicKey(payment.recipient().value);
    let expected = window["prefix_states"].as_array().unwrap();
    assert_eq!(expected.len(), transactions.len() + 1);
    let original = view.trees(parent, Default::default()).unwrap();
    let opening = original.accounts.lookup(recipient).unwrap().unwrap();
    let source = original.accounts.lookup(sender).unwrap().unwrap();
    assert_eq!(source.nonce(), &7u64.into());
    let unit = Unsigned::from_decimal("100000000000000000000").unwrap();
    assert_eq!(opening.balance(), &unit.mul_u64(2));
    let context = Context::transaction(7400, ae_protocol::Protocol::Roma);
    execution::configured(|config| {
        let mut fees = Unsigned::from(0u64);
        for (len, commitment) in expected.iter().enumerate() {
            let mut current = original.clone();
            if len > 0 {
                fees = fees.add(transactions[len - 1].transaction().view().fee());
                let receipt = batch::apply_micro(
                    &transactions[..len],
                    &mut current,
                    &context,
                    config,
                    execution::rules().admission.configured_gas_limit,
                    0.into(),
                )
                .unwrap();
                assert_eq!(
                    receipt.fees,
                    num_bigint::BigInt::from(fees.to_u64().unwrap())
                );
            }
            assert_eq!(current.roots().hash(), hash(commitment));
            let received = current.accounts.lookup(recipient).unwrap().unwrap();
            let paid = u64::try_from(len.saturating_sub(3).min(3)).unwrap();
            assert_eq!(received.balance(), &unit.mul_u64(2 + paid));
            assert_eq!(received.nonce(), opening.nonce());
            if len <= 3 {
                assert_eq!(received, opening);
            }
            let sent = current.accounts.lookup(sender).unwrap().unwrap();
            let count = u64::try_from(len.saturating_sub(2).min(4)).unwrap();
            assert_eq!(sent.nonce(), &(7 + count).into());
            let debit = unit.mul_u64(paid).add(&Unsigned::from(17_870 * count));
            assert_eq!(
                sent.balance(),
                &source.balance().checked_sub(&debit).unwrap()
            );
        }
    });
    assert_eq!(hash(&expected[7]).0, micro.header.common.state_hash);
}
