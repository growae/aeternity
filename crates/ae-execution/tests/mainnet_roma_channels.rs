use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_execution::{
    Context, Event, channels,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::Trees;
use ae_tx::{SignedTransaction, Transaction, TransactionKind};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use serde_json::Value as J;

#[path = "support/historical_state.rs"]
mod historical_state;

type Signed = SignedTransaction<Transaction>;

fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn key(v: &J) -> [u8; 32] {
    bytes(v).try_into().unwrap()
}

fn id(kind: ApiType, v: &J) -> [u8; 32] {
    api::decode_as(kind, v.as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap()
}

struct Lifecycle {
    fixture: J,
    channel: [u8; 32],
    accounts: [AccountPublicKey; 3],
}

impl Lifecycle {
    fn load() -> Self {
        let fixture: J =
            serde_json::from_str(include_str!("fixtures/mainnet_roma_channels.json")).unwrap();
        let account = |i: usize| AccountPublicKey(id(ApiType::AccountPubkey, &fixture["peers"][i]));
        Self {
            channel: id(ApiType::Channel, &fixture["channel"]),
            accounts: [account(0), account(1), AccountPublicKey::ZERO],
            fixture,
        }
    }

    fn balances(&self, trees: &Trees) -> [(u64, u64); 3] {
        self.accounts.map(|key| {
            let a = trees.accounts.lookup(key).unwrap().unwrap();
            (a.balance().to_u64().unwrap(), a.nonce().to_u64().unwrap())
        })
    }

    fn block(&self, i: usize) -> Block {
        let row = &self.fixture["blocks"][i];
        let header =
            |name: &str| Header::decode(&bytes(&row[name]), HeaderMode::ProofOfWork).unwrap();
        let parent = header("parent");
        let micro = header("micro");
        assert_eq!(
            api::encode(ApiType::MicroBlockHash, &micro.hash().unwrap().0),
            row["block_hash"]
        );
        let Header::Micro(micro) = micro else {
            panic!("expected a microblock")
        };
        assert_eq!(micro.common.previous_hash, parent.hash().unwrap().0);
        assert_eq!(micro.common.version, Protocol::Roma as u32);
        let raw: Vec<_> = row["signed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| api::decode_as(ApiType::Transaction, v.as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(
            ae_trie::transaction_root(raw.iter().map(Vec::as_slice))
                .unwrap()
                .0,
            micro.transactions_hash
        );
        let signed: Vec<_> = raw
            .iter()
            .map(|v| {
                let tx = Signed::decode(v).unwrap();
                assert_eq!(&tx.encode(), v);
                tx
            })
            .collect();
        let last = signed.last().unwrap();
        assert_eq!(api::encode(ApiType::TxHash, &last.hash().0), row["tx_hash"]);
        Block {
            trees: historical_state::open(row, parent.common().state_hash),
            signed,
            height: micro.common.height,
            state_hash: micro.common.state_hash,
            expiry: Hash256(key(&row["name_expiry"])),
        }
    }
}

struct Block {
    trees: Trees,
    signed: Vec<Signed>,
    height: u64,
    state_hash: [u8; 32],
    expiry: Hash256,
}

fn apply(
    trees: &mut Trees,
    signed: &[Signed],
    height: u64,
    previous: u64,
) -> Result<batch::MicroReceipt, batch::Error> {
    let network = NetworkProfile::mainnet();
    let protocol = network.scheduled_protocol_at(height);
    assert_eq!(protocol, Protocol::Roma);
    batch::apply_micro(
        signed,
        trees,
        &Context::transaction(height, protocol),
        &transactions::Config::primitives(&network),
        network.fixed_block_gas_limit().unwrap().into(),
        previous.into(),
    )
}

impl Block {
    fn execute(&mut self, previous: u64) -> batch::MicroReceipt {
        let receipt = apply(&mut self.trees, &self.signed, self.height, previous).unwrap();
        assert_eq!(self.trees.roots().hash().0, self.state_hash);
        assert_eq!(self.trees.names.cache_root_hash(), Some(self.expiry));
        assert!(receipt.transactions.rejected.is_empty());
        assert_eq!(receipt.transactions.accepted.len(), self.signed.len());
        for ((index, result), tx) in receipt.transactions.accepted.iter().zip(&self.signed) {
            assert_eq!(result.transaction_hash, Some(tx.hash()));
            assert_eq!(self.signed[*index].hash(), tx.hash());
        }
        receipt
    }
}

// Compare in the original node's chronological order, including the
// preceding name updates and both parties' individual balance changes.
fn check_events(events: &[batch::Event], expected: &J) {
    let expected = expected.as_array().unwrap();
    assert_eq!(events.len(), expected.len());
    for (event, row) in events.iter().zip(expected) {
        assert_eq!(event.transaction_hash.0, key(&row[0]));
        assert_eq!(event.transaction_type.native_name(), row[1]);
        let (account, amount, debit, info) = match &event.value {
            transactions::Event::Primitive(Event::FeeDebit { account, amount }) => {
                (*account, amount, true, "Chain.fee")
            }
            transactions::Event::Primitive(Event::ContractDelta {
                account,
                amount,
                debit,
                info,
            }) => (*account, amount, *debit, *info),
            transactions::Event::Channel {
                channel,
                transaction_hash,
                transaction_type,
            } => {
                assert_eq!(row[2], "channel");
                assert_eq!(*channel, key(&row[3]));
                assert_eq!(*transaction_hash, event.transaction_hash);
                assert_eq!(*transaction_type, event.transaction_type);
                continue;
            }
            other => panic!("unexpected Roma event {other:?}"),
        };
        assert_eq!(info, row[2]);
        assert_eq!(account.0, key(&row[3]));
        let delta: i64 = row[4].as_str().unwrap().parse().unwrap();
        assert_eq!(debit, delta < 0);
        assert_eq!(amount.to_u64().unwrap(), delta.unsigned_abs());
    }
}

// Each channel transaction is last in its microblock. Include the one and eight
// preceding name updates to check the exact commitments in both later headers.
#[test]
fn roma_channel_round_five_proof_and_settlement_match_three_mainnet_microblocks() {
    use TransactionKind::{ChannelCloseSolo, ChannelCreate, ChannelSettle, NameUpdate};
    let case = Lifecycle::load();
    let accounts = [
        [(386_960, 17), (335_960, 2), (303_581, 0)],
        [(266_960, 18), (235_960, 2), (303_581, 0)],
        [(166_960, 19), (235_960, 2), (303_581, 0)],
        [(166_960, 20), (285_960, 2), (403_581, 0)],
    ];
    let stages = [
        (23_110, ChannelCreate, 0, 20_000, 680_000, 700_000),
        (23_115, ChannelCloseSolo, 1, 100_000, 100_000, 220_000),
        (23_117, ChannelSettle, 8, 50_000, 0, 210_000),
    ];
    let mut prior = None;
    for (i, (height, kind, names, fee, previous, total)) in stages.into_iter().enumerate() {
        let mut block = case.block(i);
        assert_eq!(block.height, height);
        assert_eq!(case.balances(&block.trees), accounts[i]);
        assert_eq!(block.trees.channels.lookup(case.channel).unwrap(), prior);
        assert_eq!(block.signed.len(), names + 1);
        assert!(
            block.signed[..names]
                .iter()
                .all(|t| t.transaction().view().kind() == NameUpdate)
        );
        let tx = &block.signed[names];
        assert_eq!(tx.transaction().view().kind(), kind);
        assert_eq!(
            tx.signatures().len(),
            if kind == ChannelCreate { 2 } else { 1 }
        );
        assert_eq!(tx.transaction().view().fee(), &Unsigned::from(fee));
        let receipt = block.execute(previous);
        assert_eq!(receipt.fees, total.into());
        assert_eq!(case.balances(&block.trees), accounts[i + 1]);
        check_events(
            &receipt.transactions.events,
            &case.fixture["blocks"][i]["events"],
        );
        prior = block.trees.channels.lookup(case.channel).unwrap();
        if kind == ChannelSettle {
            assert!(prior.is_none());
            continue;
        }
        let channel = prior.as_ref().unwrap();
        let active = kind == ChannelCreate;
        assert_eq!(channel.object_version, 1);
        assert_eq!(channel.peers(), [case.accounts[0], case.accounts[1]]);
        assert_eq!(channel.channel_amount, 200_000.into());
        assert_eq!(channel.channel_reserve, 0.into());
        let balance = if active { 100_000 } else { 50_000 };
        assert_eq!(channel.initiator_amount, Unsigned::from(balance));
        assert_eq!(channel.responder_amount, Unsigned::from(balance));
        assert_eq!(channel.round, Unsigned::from(if active { 1 } else { 5 }));
        assert_eq!(channel.is_active(), active);
        assert_eq!(channel.lock_period, 1.into());
        assert_eq!(
            channel.locked_until,
            Unsigned::from(if active { 0 } else { 23_116 })
        );
    }
}

#[test]
fn roma_channel_settlement_becomes_eligible_at_the_exact_lock_height() {
    let case = Lifecycle::load();
    let mut close = case.block(1);
    close.execute(100_000);
    let settle = case.block(2);
    let tx = std::slice::from_ref(settle.signed.last().unwrap());
    let before = historical_state::roots(&close.trees);
    let early = apply(&mut close.trees, tx, 23_115, 0).unwrap_err();
    assert_eq!(early.index, 0);
    let batch::Failure::Transaction(error) = early.failure else {
        panic!("expected transaction failure")
    };
    let transactions::Error::Channel(reason) = *error else {
        panic!("expected channel rejection")
    };
    assert_eq!(*reason, channels::Error::Rejected("channel_not_closed"));
    assert_eq!(historical_state::roots(&close.trees), before);

    let settled = apply(&mut close.trees, tx, 23_116, 0).unwrap();
    assert_eq!(settled.fees, 50_000.into());
    assert_eq!(
        close.trees.roots().hash().0,
        key(&case.fixture["settlement_at_deadline"])
    );
    assert!(close.trees.channels.lookup(case.channel).unwrap().is_none());
    assert_eq!(
        case.balances(&close.trees),
        [(166_960, 20), (285_960, 2), (403_581, 0)]
    );
}
