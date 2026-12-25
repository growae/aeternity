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

// Start every prefix from the same pre-microblock state. Following spends
// can pay the zero transfer's recipient before the block commits.
pub(super) fn payment_prefixes(
    view: &repo::View<Snapshot<'_>>,
    micro: &ae_chain::block::MicroBlock,
    window: &J,
    tx_index: usize,
) {
    let parent = Hash256(micro.header.common.previous_hash);
    let height = micro.header.common.height;
    let transactions = &micro.transactions;
    let ae_tx::TransactionLeaf::Spend(payment) = transactions[tx_index].transaction().view().leaf()
    else {
        panic!("expected zero payment")
    };
    assert_eq!(payment.amount(), &0u64.into());
    let sender = payment.sender();
    let recipient = AccountPublicKey(payment.recipient().value);
    // Later windows contain several zero payments. Select the original
    // before/after account images by microblock parent and transaction index.
    let prefixes = match window.get("zero_prefixes") {
        Some(all) => all
            .as_array()
            .unwrap()
            .iter()
            .find(|row| hash(&row["parent"]) == parent && row["index"] == tx_index)
            .unwrap(),
        None => window,
    };
    let same_account = prefixes
        .get("same_account")
        .is_some_and(|v| v.as_bool().unwrap());
    assert_eq!(sender == recipient, same_account);
    let states = prefixes["prefix_states"].as_array().unwrap();
    let accounts = prefixes["prefix_accounts"].as_array().unwrap();
    assert_eq!(states.len(), transactions.len() + 1);
    assert_eq!(accounts.len(), states.len());
    let original = view.trees(parent, Default::default()).unwrap();
    let context = Context::transaction(height, ae_protocol::Protocol::Roma);
    execution::configured(|config| {
        let mut fees = Unsigned::from(0u64);
        let mut prior_sender: Option<(Unsigned, Unsigned)> = None;
        for (len, row) in accounts.iter().enumerate() {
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
                    num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, fees.as_bytes())
                );
            }
            assert_eq!(fees, number(&row["fees"]));
            assert_eq!(current.roots().hash(), hash(&states[len]));
            let sent = current.accounts.lookup(sender).unwrap().unwrap();
            let received = current.accounts.lookup(recipient).unwrap();
            assert_eq!(sent.serialize().unwrap(), bytes(&row["sender"]));
            if same_account {
                assert_eq!(received.as_ref(), Some(&sent));
                if len == tx_index {
                    prior_sender = Some((sent.balance().clone(), sent.nonce().clone()));
                }
            } else if row["recipient"].is_null() {
                assert!(window.get("zero_prefixes").is_some() && len <= tx_index);
                assert!(received.is_none());
            } else {
                assert_eq!(
                    received.as_ref().unwrap().serialize().unwrap(),
                    bytes(&row["recipient"])
                );
            }
            if len == tx_index + 1 {
                let prior = &accounts[tx_index];
                if same_account {
                    // The zero self-payment at 17590 debits exactly one
                    // fee and increments the nonce on the same leaf.
                    let (balance, nonce) = prior_sender.take().unwrap();
                    assert_eq!(balance, sent.balance().add(payment.fee()));
                    assert_eq!(sent.nonce(), &nonce.add(&1u64.into()));
                } else if prior["recipient"].is_null() {
                    let account = received.unwrap();
                    assert_eq!(account.balance(), &0u64.into());
                    assert_eq!(account.nonce(), &0u64.into());
                } else {
                    assert_eq!(row["recipient"], prior["recipient"]);
                }
                assert_eq!(sent.nonce(), payment.nonce());
                assert_eq!(fees, number(&prior["fees"]).add(payment.fee()));
            }
        }
    });
    assert_eq!(
        hash(states.last().unwrap()).0,
        micro.header.common.state_hash
    );
}
