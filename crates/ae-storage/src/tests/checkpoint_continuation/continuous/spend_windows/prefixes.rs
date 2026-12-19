use super::*;
use ae_execution::{Context, transactions::batch};
use ae_trie::NodeReader;
use ae_types::AccountPublicKey;

fn field(bytes: &mut Vec<u8>, value: &[u8]) {
    bytes.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(value);
}

fn account<S: NodeReader>(
    bytes: &mut Vec<u8>,
    trees: &ae_state::Trees<S, S>,
    key: AccountPublicKey,
) {
    match trees.accounts.lookup(key).unwrap() {
        Some(account) => field(bytes, &account.serialize().unwrap()),
        None => field(bytes, &[]),
    }
}

fn roots_and_state<S: NodeReader>(bytes: &mut Vec<u8>, trees: &ae_state::Trees<S, S>) {
    let roots = trees.roots();
    for root in [
        roots.accounts,
        roots.calls,
        roots.channels,
        roots.contracts,
        roots.names,
        roots.oracles,
        trees.names.cache().root_hash(),
        trees.oracles.cache().root_hash(),
    ] {
        match root {
            Some(id) => field(bytes, id.as_ref()),
            None => field(bytes, &[]),
        }
    }
    bytes.extend_from_slice(roots.hash().as_ref());
}

// One digest per prefix of each microblock. The reference input binds both
// account images and all eight roots before and after the last payment.
// Replay each prefix from its real parent, including those starting mid-generation.
pub(super) fn check(view: &repo::View<Snapshot<'_>>, blocks: &[Block]) {
    let expected = checked_json(
        "tests/fixtures/mainnet_payment_prefixes_7534.json",
        "f6f250bd7a7e8b8bd9554255cf53458acc1fa4a39d82ca30d697f0fb5f9aea0f",
    );
    check_window(view, blocks, &expected, (233, 332, 1154));
}

pub(super) fn check_window(
    view: &repo::View<Snapshot<'_>>,
    blocks: &[Block],
    expected: &J,
    expected_counts: (usize, usize, usize),
) {
    let mut rows = expected.as_array().unwrap().iter();
    let mut counts = (0, 0, 0);
    execution::configured(|config| {
        let mut carried = Unsigned::from(0u64);
        for block in blocks {
            let Block::Micro(micro) = block else {
                carried = 0u64.into();
                continue;
            };
            let parent = Hash256(micro.header.common.previous_hash);
            let id = block.hash().unwrap();
            let height = micro.header.common.height;
            let context = Context::transaction(height, ae_protocol::Protocol::Roma);
            let expected = rows.next().unwrap().as_array().unwrap();
            let txs = &micro.transactions;
            assert_eq!(expected.len(), txs.len());
            let base = view.trees(parent, Default::default()).unwrap();
            let mut before = base.clone();
            let mut fees = Unsigned::from(0u64);
            counts.0 += 1;
            for (i, tx) in txs.iter().enumerate() {
                let ae_tx::TransactionLeaf::Spend(payment) = tx.transaction().view().leaf() else {
                    panic!("expected a Roma spend")
                };
                let mut after = base.clone();
                let receipt = batch::apply_micro(
                    &txs[..=i],
                    &mut after,
                    &context,
                    config,
                    execution::rules().admission.configured_gas_limit,
                    0.into(),
                )
                .unwrap();
                fees = fees.add(payment.fee());
                assert_eq!(
                    receipt.fees,
                    num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, fees.as_bytes())
                );
                let mut bytes = Vec::new();
                bytes.extend_from_slice(parent.as_ref());
                bytes.extend_from_slice(id.as_ref());
                bytes.extend_from_slice(&u32::try_from(i + 1).unwrap().to_be_bytes());
                bytes.extend_from_slice(tx.hash().as_ref());
                field(&mut bytes, carried.add(&fees).as_bytes());
                for key in [
                    payment.sender(),
                    AccountPublicKey(payment.recipient().value),
                ] {
                    bytes.extend_from_slice(key.as_bytes());
                    account(&mut bytes, &before, key);
                    account(&mut bytes, &after, key);
                }
                roots_and_state(&mut bytes, &before);
                roots_and_state(&mut bytes, &after);
                assert_eq!(
                    ae_crypto::blake2b_256(&bytes),
                    hash(&expected[i]),
                    "height {height}, block {id:?}, transaction {i}"
                );
                before = after;
                counts.1 += 1;
                counts.2 += i + 1;
            }
            carried = carried.add(&fees);
            assert_eq!(view.require_record(id).unwrap().fees, carried);
            assert_eq!(before.roots().hash().0, micro.header.common.state_hash);
        }
    });
    assert!(rows.next().is_none());
    assert_eq!(counts, expected_counts);
}
