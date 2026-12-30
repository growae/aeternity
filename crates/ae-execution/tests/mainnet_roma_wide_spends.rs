use ae_codec::headers::{Header, HeaderMode};
use ae_execution::{
    Context, Event,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::Trees;
use ae_tx::{SignedTransaction, Transaction, TransactionKind};
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::Value as J;

#[path = "support/historical_state.rs"]
mod historical_state;

type Signed = SignedTransaction<Transaction>;

fn bytes(value: &J) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}

fn key(value: &J) -> [u8; 32] {
    bytes(value).try_into().unwrap()
}

fn check_accounts(trees: &Trees, block: &J, stage: usize) {
    for (address, pair) in block["accounts"].as_object().unwrap() {
        let address = AccountPublicKey(hex::decode(address).unwrap().try_into().unwrap());
        let account = trees.accounts.lookup(address).unwrap().unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&pair[stage]));
    }
}

// These two Roma microblocks share a sender and recipient. Unrelated transactions
// between them change the state root, so each block starts at its own parent.
#[test]
fn roma_spends_preserve_amounts_and_combined_debits_beyond_u64() {
    let blocks: [J; 2] =
        serde_json::from_str(include_str!("fixtures/mainnet_roma_wide_spends.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let height = 23_217;
    let protocol = network.scheduled_protocol_at(height);
    assert_eq!(protocol, Protocol::Roma);
    let context = Context::transaction(height, protocol);
    let config = transactions::Config::primitives(&network);
    let mut amounts = Vec::new();
    for block in &blocks {
        let decode =
            |field: &str| Header::decode(&bytes(&block[field]), HeaderMode::ProofOfWork).unwrap();
        let parent = decode("parent");
        let Header::Micro(header) = decode("micro") else {
            panic!("expected a microblock")
        };
        assert_eq!(header.common.height, height);
        assert_eq!(header.common.version, protocol as u32);
        assert_eq!(header.common.previous_hash, parent.hash().unwrap().0);
        let mut trees = historical_state::open(block, parent.common().state_hash);
        check_accounts(&trees, block, 0);
        let txs = block["transactions"].as_array().unwrap();
        let raw: Vec<_> = txs.iter().map(|tx| bytes(&tx["signed"])).collect();
        assert_eq!(
            ae_trie::transaction_root(raw.iter().map(Vec::as_slice))
                .unwrap()
                .0,
            header.transactions_hash
        );
        let signed: Vec<_> = raw
            .iter()
            .map(|wire| Signed::decode(wire).unwrap())
            .collect();
        let apply = |trees: &mut Trees, input: &[Signed]| {
            batch::apply_micro(
                input,
                trees,
                &context,
                &config,
                network.fixed_block_gas_limit().unwrap().into(),
                block["prior_fees"].as_u64().unwrap().into(),
            )
        };

        // A repeated final spend rejects the entire batch, even after its
        // predecessors have moved balances wider than a machine word.
        let before = historical_state::roots(&trees);
        let mut repeated = signed.clone();
        repeated.push(signed.last().unwrap().clone());
        let failure = apply(&mut trees, &repeated).unwrap_err();
        assert_eq!(failure.index, signed.len());
        assert!(matches!(
            failure.failure,
            batch::Failure::Transaction(error) if matches!(*error, transactions::Error::Primitive(ae_execution::Error::NonceAlreadyUsed))
        ));
        assert_eq!(historical_state::roots(&trees), before);
        check_accounts(&trees, block, 0);

        let receipt = apply(&mut trees, &signed).unwrap();
        assert_eq!(receipt.fees, block["fees"].as_u64().unwrap().into());
        assert_eq!(trees.roots().hash().0, header.common.state_hash);
        let after = historical_state::roots(&trees);
        assert_eq!((after.1, after.2), (before.1, before.2));
        check_accounts(&trees, block, 1);
        let events = receipt.transactions.events;
        assert_eq!(events.len(), txs.len() * 2);
        for ((pair, expected), tx) in events.chunks_exact(2).zip(txs).zip(&signed) {
            let sender = AccountPublicKey(key(&expected["sender"]));
            let recipient = AccountPublicKey(key(&expected["recipient"]));
            let amount = Unsigned::from_decimal(expected["amount"].as_str().unwrap()).unwrap();
            let fee = Unsigned::from(expected["fee"].as_u64().unwrap());
            for event in pair {
                assert_eq!(event.transaction_hash, tx.hash());
                assert_eq!(event.transaction_type, TransactionKind::Spend);
            }
            assert_eq!(
                pair[0].value,
                transactions::Event::Primitive(Event::FeeDebit {
                    account: sender,
                    amount: fee.clone()
                })
            );
            assert_eq!(
                pair[1].value,
                transactions::Event::Primitive(Event::Spend {
                    from: sender,
                    to: recipient,
                    amount: amount.clone()
                })
            );
            amounts.push((amount.clone(), amount.add(&fee)));
        }
    }
    assert_eq!(amounts.len(), 3);
    assert_eq!(amounts[0].0, Unsigned::from(u64::MAX));
    assert_eq!(
        amounts[0].1,
        Unsigned::from_decimal("18451744073709551615").unwrap()
    );
    assert_eq!(
        amounts[2].0,
        Unsigned::from_decimal("159548760000000000000").unwrap()
    );
}

// Exercise the inclusive TTL boundary under the same Roma rules as the
// archived transactions. Only the original height is a historical replay.
#[test]
fn roma_expiry_preserves_full_height_and_charges_the_signed_fee_once() {
    let rows: [J; 4] =
        serde_json::from_str(include_str!("fixtures/mainnet_roma_expiry_heights.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let large = (1u64 << 53) - 1;
    let high_fee = 5_000_000_000_000_000u64;
    for (row, (height, ttl, fee)) in rows.iter().zip([
        (32_373u64, 32_473, high_fee),
        (32_435, large, 17_000),
        (32_448, 32_548, high_fee),
        (32_464, large, 17_000),
    ]) {
        let decode =
            |name: &str| Header::decode(&bytes(&row[name]), HeaderMode::ProofOfWork).unwrap();
        let parent = decode("parent");
        let Header::Micro(micro) = decode("micro") else {
            panic!("expected a microblock")
        };
        assert_eq!(micro.common.height, height);
        assert_eq!(network.scheduled_protocol_at(height), Protocol::Roma);
        assert_eq!(micro.common.previous_hash, parent.hash().unwrap().0);
        let raw = bytes(&row["signed"]);
        assert_eq!(
            ae_trie::transaction_root([raw.as_slice()]).unwrap().0,
            micro.transactions_hash
        );
        let tx = Signed::decode(&raw).unwrap();
        assert_eq!(tx.transaction().view().ttl(), Some(&Unsigned::from(ttl)));
        assert_eq!(row["ttl"], ttl);
        assert_eq!(row["fee"], fee);
        let mut trees = historical_state::open(row, parent.common().state_hash);
        let sender = AccountPublicKey(key(&row["sender"]));
        let recipient = AccountPublicKey(key(&row["recipient"]));
        let verify = |t: &Trees, index: usize| {
            for account in [sender, recipient] {
                let expected = &row["accounts"][hex::encode(account.0)][index];
                let actual = t
                    .accounts
                    .lookup(account)
                    .unwrap()
                    .map(|a| a.serialize().unwrap());
                assert_eq!(actual, (!expected.is_null()).then(|| bytes(expected)));
            }
        };
        let apply = |t: &mut Trees, h| {
            batch::apply_micro(
                std::slice::from_ref(&tx),
                t,
                &Context::transaction(h, Protocol::Roma),
                &config,
                network.fixed_block_gas_limit().unwrap().into(),
                0.into(),
            )
        };
        let before = historical_state::roots(&trees);
        verify(&trees, 0);
        let failure = apply(&mut trees, ttl + 1).unwrap_err();
        assert_eq!(failure.index, 0);
        assert!(
            matches!(failure.failure,batch::Failure::Transaction(error) if matches!(*error,transactions::Error::Primitive(ae_execution::Error::TtlExpired)))
        );
        assert_eq!(historical_state::roots(&trees), before);
        verify(&trees, 0);
        for h in [ttl, height] {
            let mut state = historical_state::open(row, parent.common().state_hash);
            let result = apply(&mut state, h).unwrap();
            assert_eq!(result.fees, fee.into());
            assert_eq!(state.roots().hash().0, micro.common.state_hash);
            verify(&state, 1);
            let events = result.transactions.events;
            assert_eq!(events.len(), 2);
            assert_eq!(
                events[0].value,
                transactions::Event::Primitive(Event::FeeDebit {
                    account: sender,
                    amount: fee.into()
                })
            );
            assert_eq!(
                events[1].value,
                transactions::Event::Primitive(Event::Spend {
                    from: sender,
                    to: recipient,
                    amount: Unsigned::from_decimal(row["amount"].as_str().unwrap()).unwrap()
                })
            );
        }
    }
}
