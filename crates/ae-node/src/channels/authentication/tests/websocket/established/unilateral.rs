use super::*;
use ae_state::{
    accounts::{Account, Accounts},
    calls::{Call, ReturnType, ga_call_id},
};
use ae_tx::CanonicalTransaction;
use ae_types::Unsigned;

pub(super) fn socket(world: &mut Established, owner: u64) -> &mut Socket {
    if owner == 1 {
        &mut world.world.a
    } else {
        &mut world.world.b
    }
}
pub(super) fn accounts(world: &Established) -> [Account; 2] {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let trees = view
        .trees(world.world.fixture.top(), Default::default())
        .unwrap();
    [world.initiator, world.responder].map(|key| trees.accounts.lookup(key).unwrap().unwrap())
}
pub(super) fn native_accounts(snapshot: &J, keys: [AccountPublicKey; 2]) -> [Account; 2] {
    let raw = tree(field(snapshot, "accounts"));
    let accounts = Accounts::from_root(raw.root_hash(), raw.store().clone()).unwrap();
    keys.map(|key| accounts.lookup(key).unwrap().unwrap())
}
fn candidate(row: &J, field: &str) -> Signed {
    Signed::new(
        Transaction::decode(&hex::decode(row[field].as_str().unwrap()).unwrap()).unwrap(),
        vec![],
    )
}
pub(super) async fn pooled(world: &Established, signed: &Signed) -> bool {
    world
        .world
        .fixture
        .node
        .handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
        .peek(20, None, None)
        .unwrap()
        .await
        .unwrap()
        .iter()
        .any(|tx| tx.hash() == signed.hash())
}
pub(super) async fn key(world: &Established) {
    world
        .world
        .fixture
        .clock
        .0
        .fetch_add(10_000, Ordering::Release);
    world.world.fixture.mine(Kind::Key).await;
}
pub(super) async fn info(world: &mut Established, owner: u64, expected: &str) {
    let value = event(socket(world, owner), "channels.info").await;
    assert_eq!(value["params"]["data"]["event"], expected, "{value}");
}
pub(super) async fn reports(world: &mut Established, expected: &str, signed: &Signed) {
    for owner in [1, 2] {
        loop {
            let value = next(socket(world, owner)).await;
            assert_ne!(value["method"], "channels.error", "{value}");
            if value["method"] == "channels.on_chain_tx" {
                assert_eq!(value["params"]["data"]["info"], expected, "{value}");
                assert_eq!(
                    value["params"]["data"]["tx"],
                    api::encode(ApiType::Transaction, &signed.encode())
                );
                break;
            }
        }
    }
}
pub(super) fn ledger(
    world: &Established,
    before: &[Account; 2],
    signed: &Signed,
    row: &J,
    payouts: &J,
) {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let top = world.world.fixture.top();
    assert_eq!(view.location(signed.hash()).unwrap(), Some(top));
    let Header::Micro(header) = view.require_header(top).unwrap() else {
        panic!()
    };
    assert_eq!(header.common.height, row["height"].as_u64().unwrap());
    let trees = view.trees(top, Default::default()).unwrap();
    let keys = [world.initiator, world.responder];
    let after = keys.map(|account| trees.accounts.lookup(account).unwrap().unwrap());
    assert_eq!(before, &native_accounts(&row["before"], keys));
    assert_eq!(after, native_accounts(&row["result"]["value"][1][1], keys));
    let Wrapper::GaMeta(meta) = signed.transaction().layers()[0].wrapper() else {
        panic!()
    };
    let owner = row["owner"].as_u64().unwrap() as usize - 1;
    assert_eq!(meta.account, keys[owner]);
    let call_id = hex::decode(row["auth_call_id"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(
        call_id,
        ga_call_id(
            meta.auth_id().0,
            before[owner].authorization().unwrap().contract.value
        )
        .0
    );
    let call = trees
        .calls
        .lookup(&meta.account.0, call_id)
        .unwrap()
        .unwrap();
    let expected = Call::deserialize(
        call_id,
        &hex::decode(row["auth_call"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(call, expected);
    assert_eq!(call.return_type, ReturnType::Ok);
    let charged = signed
        .transaction()
        .leaf()
        .fee()
        .add(&meta.fee)
        .add(&call.gas_used.mul_u64(call.gas_price.to_u64().unwrap()));
    for i in 0..2 {
        let payout: Unsigned = if row["name"] == "settle" {
            payouts[i].as_u64().unwrap().into()
        } else {
            0.into()
        };
        let balance = before[i].balance().add(&payout);
        let balance = if i == owner {
            balance.checked_sub(&charged).unwrap()
        } else {
            balance
        };
        assert_eq!(after[i].balance(), &balance);
    }
    let channel: [u8; 32] = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let actual = trees.channels.lookup(channel).unwrap();
    if row["channel"].is_null() {
        assert!(actual.is_none());
    } else {
        let expected = ae_state::channels::Channel::deserialize(
            channel,
            &hex::decode(row["channel"]["bytes"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(actual, Some(expected));
    }
}
pub(super) async fn sign(world: &mut Established, row: &J) -> Signed {
    let owner = row["owner"].as_u64().unwrap();
    let name = row["name"].as_str().unwrap();
    let (method, report, response) = match name {
        "snapshot" => (
            "channels.snapshot_solo",
            "channels.sign.snapshot_solo_tx",
            "channels.snapshot_solo_sign",
        ),
        "close" => (
            "channels.close_solo",
            "channels.sign.close_solo_sign",
            "channels.close_solo_sign",
        ),
        "slash" => (
            "channels.slash",
            "channels.sign.slash_tx",
            "channels.slash_sign",
        ),
        "settle" => (
            "channels.settle",
            "channels.sign.settle_sign",
            "channels.settle_sign",
        ),
        _ => panic!(),
    };
    eprintln!(
        "GA unilateral {name}: owner {owner}, inclusion height {}",
        row["height"]
    );
    assert_eq!(
        request(socket(world, owner), method, json!({})).await["result"],
        "ok"
    );
    let report = event(socket(world, owner), report).await;
    let prepared = signed_report(&report);
    assert_eq!(
        hex::encode(prepared.transaction().leaf().encode()),
        row["prepared_candidate"]
    );
    assert_eq!(prepared.transaction().leaf().nonce(), &0.into());
    assert_eq!(report["params"]["data"]["updates"], json!([]));
    let actual = candidate(row, "candidate");
    if name != "close" {
        assert_eq!(prepared, actual);
    }
    let actor = if owner == 1 {
        world.initiator
    } else {
        world.responder
    };
    let signed = dual::signed(&world.world, &actual, actor, false);
    assert_eq!(signed.encode(), bytes(&row["signed"]));
    assert_eq!(signed.transaction().layers().len(), 1);
    signature(socket(world, owner), response, &signed).await;
    signed
}
async fn sequence(row: &J) {
    let mut world = Established::with_row(
        Established::row_for_pair(
            row["initiator_abi"].as_u64().unwrap(),
            row["responder_abi"].as_u64().unwrap(),
            true,
        ),
        Duration::from_secs(10),
        false,
    )
    .await;
    let steps = row["steps"].as_array().unwrap();
    let transfers = row["transfers"].as_array().unwrap();
    contracts::state_matches(&mut world, &row["initial"]).await;
    force_progress::cooperate(&mut world, &transfers[0]).await;
    let close = candidate(&steps[1], "candidate");
    let TransactionLeaf::Channel(tx) = close.transaction().leaf() else {
        panic!()
    };
    let Operation::CloseSolo { proof, payload, .. } = tx.operation() else {
        panic!()
    };
    assert!(payload.is_empty());
    let params = json!({"accounts":[api::encode(ApiType::AccountPubkey,&world.initiator.0),api::encode(ApiType::AccountPubkey,&world.responder.0)]});
    let poi = request(&mut world.world.a, "channels.get.poi", params).await;
    assert_eq!(
        api::decode_as(ApiType::Poi, poi["result"]["poi"].as_str().unwrap()).unwrap(),
        proof.serialize(Default::default()).unwrap()
    );
    let before = accounts(&world);
    let snapshot = sign(&mut world, &steps[0]).await;
    force_progress::included(&world, &snapshot).await;
    ledger(&world, &before, &snapshot, &steps[0], &row["payouts"]);
    reports(&mut world, "channel_changed", &snapshot).await;
    contracts::state_matches(&mut world, &transfers[0]["state"]).await;
    key(&world).await;
    // The outer signed GA transaction supplies the snapshot confirmation hash.
    let owner = steps[0]["owner"].as_u64().unwrap();
    let depth = event(socket(&mut world, owner), "channels.info").await;
    assert_eq!(
        depth["params"]["data"],
        json!({
            "event":"min_depth_achieved",
            "type":"channel_snapshot_solo_tx",
            "tx_hash":ae_codec::jsx::clean_string(&snapshot.hash().0),
        })
    );
    let history = request(
        socket(&mut world, owner),
        "channels.history.fetch",
        json!({"type":["rpt"],"tag":["info"],"n":1}),
    )
    .await;
    assert_eq!(
        history["result"][0]["info"],
        json!({
            "event":"min_depth_achieved",
            "type":"channel_snapshot_solo_tx",
            "tx_hash":api::encode(ApiType::TxHash,&snapshot.hash().0),
        }),
        "{history}"
    );
    force_progress::cooperate(&mut world, &transfers[1]).await;
    let before = accounts(&world);
    let close = sign(&mut world, &steps[1]).await;
    force_progress::included(&world, &close).await;
    ledger(&world, &before, &close, &steps[1], &row["payouts"]);
    let latest =
        Signed::decode(&hex::decode(transfers[1]["signed"].as_str().unwrap()).unwrap()).unwrap();
    reports(&mut world, "can_slash", &latest).await;
    for owner in [1, 2] {
        info(&mut world, owner, "closing").await;
    }
    contracts::state_matches(&mut world, &transfers[1]["state"]).await;
    let before = accounts(&world);
    let slash = sign(&mut world, &steps[2]).await;
    force_progress::included(&world, &slash).await;
    ledger(&world, &before, &slash, &steps[2], &row["payouts"]);
    reports(&mut world, "solo_closing", &slash).await;
    contracts::state_matches(&mut world, &transfers[1]["state"]).await;
    let before = accounts(&world);
    let settle = sign(&mut world, &steps[3]).await;
    assert!(!pooled(&world, &settle).await);
    for _ in 0..4 {
        key(&world).await;
    }
    assert!(!pooled(&world, &settle).await);
    for _ in 0..2 {
        key(&world).await;
    }
    force_progress::included(&world, &settle).await;
    ledger(&world, &before, &settle, &steps[3], &row["payouts"]);
    reports(&mut world, "channel_closed", &settle).await;
    key(&world).await;
    for owner in [1, 2] {
        info(&mut world, owner, "closed_confirmed").await;
        closed(socket(&mut world, owner)).await;
    }
    world.stop().await;
}
async fn sequences(mixed: bool) {
    let native: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_ga_unilateral.json"
    )))
    .unwrap();
    assert_eq!(native["cases"].as_array().unwrap().len(), 8);
    let mut count = 0;
    for row in native["cases"].as_array().unwrap() {
        if (row["initiator_abi"] != row["responder_abi"]) == mixed {
            eprintln!(
                "GA unilateral case: ABI {}/{}, first owner {}",
                row["initiator_abi"], row["responder_abi"], row["first_owner"]
            );
            sequence(row).await;
            count += 1;
        }
    }
    assert_eq!(count, 4);
}
#[tokio::test]
async fn dual_ga_snapshot_close_slash_and_queued_settle_match_native_ledger_and_payouts() {
    sequences(false).await;
}
#[tokio::test]
async fn mixed_ga_snapshot_close_slash_and_queued_settle_match_native_ledger_and_payouts() {
    sequences(true).await;
}
