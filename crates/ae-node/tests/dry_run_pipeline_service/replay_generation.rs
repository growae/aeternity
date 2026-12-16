use super::*;
use ae_chain::block::Block;
use ae_codec::api::{self, ApiType};
use ae_state::accounts::Account;
use ae_types::AccountPublicKey;
use ae_vm_fate::machine::program::remote::context::{Consensus, Environment};
use num_bigint::{BigInt, Sign};
use serde_json::json;

fn generation() -> (Sources, Vec<Plan>) {
    let checkpoint: J = serde_json::from_str(include_str!(
        "../../../ae-storage/tests/fixtures/mainnet_checkpoint_7029.json"
    ))
    .unwrap();
    let rows = checkpoint["rows"].as_array().unwrap();
    let decode = |row: &J| {
        let block = Block::decode(&bytes(&row["block"]), Default::default()).unwrap();
        assert_eq!(block.hash().unwrap(), hash(&row["hash"]));
        block
    };
    let Block::Key(key) = decode(&rows[6]) else {
        panic!()
    };
    let key_hash = hash(&rows[6]["hash"]);
    assert_eq!(key.common.height, 7019);
    let difficulty = ae_consensus::target::Target(key.target)
        .difficulty()
        .unwrap();
    let mut previous = key_hash;
    let mut source = sources(&[]);
    let mut plans = Vec::new();
    for (row, count) in rows[7..14].iter().zip([349, 349, 349, 349, 349, 260, 1]) {
        let Block::Micro(micro) = decode(row) else {
            panic!()
        };
        assert_eq!(micro.header.common.previous_hash, previous.0);
        assert_eq!(micro.header.common.previous_key_hash, key_hash.0);
        assert_eq!(micro.transactions.len(), count);
        previous = hash(&row["hash"]);
        // These spends read only the accounts touched in the checkpoint.
        // Each micro starts from its own recorded predecessor projection.
        let mut trees = State::from_roots_lazy(
            &Default::default(),
            None,
            None,
            ae_trie::Overlay::new(Default::default(), Default::default()),
        );
        for row in row["accounts"].as_array().unwrap() {
            let account = Account::deserialize(
                AccountPublicKey(hash(&row["key"]).0),
                &bytes(&row["before"]["bytes"]),
            )
            .unwrap();
            trees.accounts.enter(&account).unwrap();
        }
        source.micros.push_back((
            previous,
            Arc::new(View {
                trees: Arc::new(trees),
                context: ae_execution::Context::transaction(
                    key.common.height,
                    ae_protocol::Protocol::try_from(key.common.version).unwrap(),
                ),
                environment: Environment {
                    auth_tx_hash: None,
                    origin: [0; 32],
                    gas_price: 0.into(),
                    fee: 0.into(),
                    beneficiary: key.beneficiary,
                    timestamp: micro.header.time.into(),
                    difficulty: BigInt::from_bytes_be(Sign::Plus, difficulty.as_bytes()),
                    block_gas_limit: 6_000_000.into(),
                    network_id: b"ae_mainnet".to_vec(),
                    consensus: Consensus::Pow,
                    key_hash: key_hash.0,
                },
                history: Arc::default(),
                aevm: None,
            }),
        ));
        plans.push(Plan {
            point: Point::InMicro(previous),
            transactions: micro.transactions.into_iter().map(Arc::new).collect(),
        });
    }
    assert_eq!(
        decode(&rows[14]).header().common().previous_hash,
        previous.0
    );
    (source, plans)
}

fn check_spend(tx: &Signed, actual: &J) {
    let ae_tx::TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
        panic!()
    };
    let sender = spend.sender().0;
    let recipient = spend.recipient().value;
    let operation = |index: usize, kind: &str, key: &[u8], sign, amount: &Unsigned| {
        let value = BigInt::from_bytes_be(sign, amount.as_bytes()).to_string();
        json!({
            "operation_identifier":{"index":index},"type":kind,"status":"SUCCESS",
            "account":{"address":api::encode(ApiType::AccountPubkey,key)},
            "amount":{"value":value,"currency":{"symbol":"AE","decimals":18}}
        })
    };
    assert_eq!(
        *actual,
        json!({
            "transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())},
            "operations":[
                operation(0,"Chain.fee",&sender,Sign::Minus,spend.fee()),
                operation(1,"Spend.amount",&sender,Sign::Minus,spend.amount()),
                operation(2,"Spend.amount",&recipient,Sign::Plus,spend.amount())
            ]
        })
    );
}

#[tokio::test]
async fn roma_7019_replays_all_seven_micros_in_order_with_shared_response_limits() {
    let c = config();
    let (client, owner) = pool(&c);
    let (source, plans) = generation();
    let expected: Vec<_> = plans
        .iter()
        .flat_map(|p| p.transactions.iter().cloned())
        .collect();
    let held = c
        .reserve(&client, Timeout::After(Duration::from_secs(60)))
        .unwrap()
        .submit_replay_batch(move |_| Ok((captured(source).with_generation_replay(), plans)))
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    let response = held.value.response.as_ref().unwrap();
    assert_eq!(response.status, 200);
    // Original aeapi replay over the same seven predecessor account projections.
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&response.body).0),
        "88ea144b02ac5880b50c95b3dd0286ced312907047105a29322db295b69340cc"
    );
    let body: Vec<J> = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(held.value.selected.len(), 7);
    assert_eq!(expected.len(), 2006);
    assert_eq!(body.len(), expected.len());
    assert_eq!(held.value.usage.unwrap().rendering.operations, 6018);
    for (tx, actual) in expected.iter().zip(&body) {
        check_spend(tx, actual);
    }
    drop(held);
    owner.shutdown().await;
}

#[tokio::test]
async fn generation_keeps_microblock_limits_and_rejects_an_over_budget_suffix() {
    let c = config();
    let (client, owner) = pool(&c);
    for mode in ["batch", "micro", "aggregate"] {
        let (source, plans) = generation();
        let (row, profile) = spend();
        let mut prep = ae_execution::dry_run::prepare::Limits::default();
        let mut render = dry_run::response::Limits::default();
        match mode {
            "batch" => (),
            "micro" => prep.requests = 348,
            "aggregate" => render.events = 6017,
            _ => unreachable!(),
        }
        let mut cap = captured_source(source, row, profile, prep, render);
        if mode != "batch" {
            cap = cap.with_generation_replay();
        }
        let held = c
            .reserve(&client, Timeout::After(Duration::from_secs(60)))
            .unwrap()
            .submit_replay_batch(move |_| Ok((cap, plans)))
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        if mode == "aggregate" {
            assert_eq!(held.value.selected.len(), 7);
            assert!(held.value.response.is_err());
        } else {
            assert!(held.value.selected.is_empty());
            assert!(matches!(
                held.value.response,
                Err(pipeline::Error::Capacity)
            ));
        }
        assert!(held.value.usage.is_none());
    }
    owner.shutdown().await;
}
