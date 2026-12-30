use ae_codec::headers::{Header, HeaderMode};
use ae_execution::{
    Context, Event,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{Trees, accounts::Account};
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
        let owner = AccountPublicKey(hex::decode(address).unwrap().try_into().unwrap());
        let actual = trees.accounts.lookup(owner).unwrap();
        let expected = pair[stage].as_str().map(|hex| hex::decode(hex).unwrap());
        assert_eq!(actual.map(|a| a.serialize().unwrap()), expected);
    }
}

fn replay(index: usize, height: u64) -> (Trees, J) {
    let blocks: [J; 3] =
        serde_json::from_str(include_str!("fixtures/mainnet_roma_zero_and_self.json")).unwrap();
    let block = &blocks[index];
    let decode =
        |field: &str| Header::decode(&bytes(&block[field]), HeaderMode::ProofOfWork).unwrap();
    let parent = decode("parent");
    let Header::Micro(micro) = decode("micro") else {
        panic!("expected microblock")
    };
    let network = NetworkProfile::mainnet();
    let protocol = network.scheduled_protocol_at(height);
    assert_eq!(protocol, Protocol::Roma);
    assert_eq!(micro.common.version, protocol as u32);
    assert_eq!(micro.common.height, height);
    assert_eq!(micro.common.previous_hash, parent.hash().unwrap().0);
    let mut trees = historical_state::open(block, parent.common().state_hash);
    check_accounts(&trees, block, 0);

    let txs = block["transactions"].as_array().unwrap();
    let raw: Vec<_> = txs.iter().map(|tx| bytes(&tx["signed"])).collect();
    assert_eq!(
        ae_trie::transaction_root(raw.iter().map(Vec::as_slice))
            .unwrap()
            .0,
        micro.transactions_hash
    );
    let signed: Vec<_> = raw
        .iter()
        .map(|body| Signed::decode(body).unwrap())
        .collect();
    let config = transactions::Config::primitives(&network);
    let context = Context::transaction(height, protocol);
    let apply = |trees: &mut Trees, batch: &[Signed]| {
        batch::apply_micro(
            batch,
            trees,
            &context,
            &config,
            network.fixed_block_gas_limit().unwrap().into(),
            block["prior_fees"].as_u64().unwrap().into(),
        )
    };

    // A later duplicate must roll back both the fee and any recipient creation.
    let before = historical_state::roots(&trees);
    let mut duplicate = signed.clone();
    duplicate.push(signed.last().unwrap().clone());
    let error = apply(&mut trees, &duplicate).unwrap_err();
    assert_eq!(error.index, signed.len());
    assert!(matches!(error.failure, batch::Failure::Transaction(err)
        if matches!(*err, transactions::Error::Primitive(ae_execution::Error::NonceAlreadyUsed))));
    assert_eq!(historical_state::roots(&trees), before);
    check_accounts(&trees, block, 0);

    let result = apply(&mut trees, &signed).unwrap();
    assert_eq!(result.fees, block["fees"].as_u64().unwrap().into());
    assert_eq!(trees.roots().hash().0, micro.common.state_hash);
    let after = historical_state::roots(&trees);
    assert_eq!((before.1, before.2), (after.1, after.2));
    check_accounts(&trees, block, 1);

    let events = result.transactions.events;
    assert_eq!(events.len(), txs.len() * 2);
    for ((pair, tx), envelope) in events.chunks_exact(2).zip(txs).zip(signed) {
        let from = AccountPublicKey(key(&tx["sender"]));
        let to = AccountPublicKey(key(&tx["recipient"]));
        for event in pair {
            assert_eq!(event.transaction_type, TransactionKind::Spend);
            assert_eq!(event.transaction_hash, envelope.hash());
        }
        assert_eq!(
            pair[0].value,
            transactions::Event::Primitive(Event::FeeDebit {
                account: from,
                amount: tx["fee"].as_u64().unwrap().into(),
            })
        );
        assert_eq!(
            pair[1].value,
            transactions::Event::Primitive(Event::Spend {
                from,
                to,
                amount: tx["amount"].as_u64().unwrap().into(),
            })
        );
    }
    (trees, block["transactions"].clone())
}

#[test]
fn roma_zero_spend_inserts_an_empty_basic_account() {
    let (trees, txs) = replay(0, 30_973);
    let recipient = AccountPublicKey(key(&txs[0]["recipient"]));
    assert_eq!(txs[0]["amount"], 0);
    assert_eq!(
        trees.accounts.lookup(recipient).unwrap(),
        Some(Account::new(recipient, 0.into()))
    );
}

#[test]
fn roma_two_self_payments_increment_the_nonce_twice_and_only_charge_fees() {
    let (trees, txs) = replay(1, 30_978);
    assert_eq!(txs.as_array().unwrap().len(), 2);
    let address = AccountPublicKey(key(&txs[0]["sender"]));
    for tx in txs.as_array().unwrap() {
        assert_eq!(key(&tx["sender"]), address.0);
        assert_eq!(key(&tx["recipient"]), address.0);
        assert_eq!(tx["amount"], 20_000);
    }
    let account = trees.accounts.lookup(address).unwrap().unwrap();
    assert_eq!(account.nonce(), &Unsigned::from(49_286_u64));
    assert_eq!(
        account.balance().add(&38_820u64.into()),
        Unsigned::from_decimal("33299999999046246200").unwrap()
    );
}

#[test]
fn roma_third_nonce_byte_increases_the_minimum_spend_fee() {
    let (trees, txs) = replay(2, 31_143);
    let owner = AccountPublicKey(key(&txs[0]["sender"]));
    let context = Context::transaction(31_143, Protocol::Roma);
    let txs = txs.as_array().unwrap();
    assert_eq!(txs.len(), 3);
    let expected = [
        (&[0xff, 0xfe][..], 220, 19_400_u64),
        (&[0xff, 0xff][..], 220, 19_400_u64),
        (&[0x01, 0x00, 0x00][..], 221, 19_420_u64),
    ];
    for (raw, (nonce, size, fee)) in txs.iter().zip(expected) {
        let envelope = SignedTransaction::<ae_tx::Spend>::decode(&bytes(&raw["signed"])).unwrap();
        let tx = envelope.transaction();
        assert_eq!(tx.sender(), owner);
        assert_eq!(key(&raw["recipient"]), owner.0);
        assert_eq!(tx.amount(), &Unsigned::from(20_000_u64));
        assert_eq!(tx.payload().len(), 134);
        assert_eq!(tx.nonce().as_bytes(), nonce);
        assert_eq!(tx.wire_size(), size);
        let minimum = ae_execution::spend_minimum_fee(tx, &context);
        assert_eq!(minimum, Unsigned::from(fee));
        assert_eq!(tx.fee(), &minimum);
    }
    // Keep the third spend's payload and fee while changing only the nonce width.
    let last = SignedTransaction::<ae_tx::Spend>::decode(&bytes(&txs[2]["signed"])).unwrap();
    let mut shorter = last.transaction().clone();
    shorter.set_nonce(65_535_u64.into());
    assert_eq!(shorter.wire_size(), 220);
    assert_eq!(
        ae_execution::spend_minimum_fee(&shorter, &context),
        Unsigned::from(19_400_u64)
    );
    let account = trees.accounts.lookup(owner).unwrap().unwrap();
    assert_eq!(account.nonce(), &Unsigned::from(65_536_u64));
}
