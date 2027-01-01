use super::*;
use ae_state::calls::{ReturnType, ga_call_id};
use ae_tx::{TransactionLeaf, channels::Operation};
use ae_types::Unsigned;

mod retry;

const AMOUNTS: [u64; 2] = [1_000_000_000_000_000, 2_000_000_000_000_000];
const FEE: u64 = 100_000_000_000_000;

fn socket(world: &mut Established, initiator: bool) -> &mut Socket {
    if initiator {
        &mut world.world.a
    } else {
        &mut world.world.b
    }
}

fn amount(value: &Unsigned) -> u128 {
    let bytes = value.as_bytes();
    assert!(bytes.len() <= 16);
    let mut word = [0; 16];
    word[16 - bytes.len()..].copy_from_slice(bytes);
    u128::from_be_bytes(word)
}

struct Ledger {
    balances: [u128; 2],
    nonces: [Unsigned; 2],
    charges: [u128; 2],
    channel: Option<ae_state::channels::Channel>,
    root: Hash256,
}

fn ledger(world: &Established, signed: Option<&Signed>) -> Ledger {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let top = world.world.fixture.top();
    let trees = view.trees(top, Default::default()).unwrap();
    let peers = [world.initiator, world.responder];
    let accounts = peers.map(|account| trees.accounts.lookup(account).unwrap().unwrap());
    let mut charges = [0; 2];
    if let Some(signed) = signed {
        assert_eq!(view.location(signed.hash()).unwrap(), Some(top));
        assert_eq!(signed.transaction().layers().len(), 2);
        assert!(signed.signatures().is_empty());
        for layer in signed.transaction().layers() {
            let Wrapper::GaMeta(meta) = layer.wrapper() else {
                panic!("GA wrapper")
            };
            let index = peers
                .iter()
                .position(|account| *account == meta.account)
                .unwrap();
            assert_eq!(charges[index], 0);
            assert!(layer.inner_signatures().is_empty());
            let auth = accounts[index].authorization().unwrap();
            let id = ga_call_id(meta.auth_id().0, auth.contract.value).0;
            let call = trees.calls.lookup(&meta.account.0, id).unwrap().unwrap();
            assert_eq!(call.return_type, ReturnType::Ok);
            assert_eq!(call.caller.value, meta.account.0);
            assert_eq!(call.contract, auth.contract.value);
            assert_eq!(call.gas_price, meta.gas_price);
            assert!(amount(&call.gas_used) > 0);
            charges[index] = amount(&meta.fee) + amount(&call.gas_used) * amount(&call.gas_price);
        }
        assert!(charges.into_iter().all(|charge| charge > 0));
    }
    Ledger {
        balances: accounts.each_ref().map(|a| amount(a.balance())),
        nonces: accounts.each_ref().map(|a| a.nonce().clone()),
        charges,
        channel: trees
            .channels
            .lookup(
                api::decode_as(ApiType::Channel, &world.channel)
                    .unwrap()
                    .try_into()
                    .unwrap(),
            )
            .unwrap(),
        root: trees.roots().hash(),
    }
}

async fn notice(socket: &mut Socket, name: &str) {
    loop {
        let report = event(socket, "channels.info").await;
        if report["params"]["data"]["event"] == name {
            return;
        }
    }
}

async fn mine(world: &Established, kind: Kind) {
    world
        .world
        .fixture
        .clock
        .0
        .fetch_add(10_000, Ordering::Release);
    world.world.fixture.mine(kind).await;
}

async fn sign(world: &mut Established, initiator: bool, kind: &str) -> Signed {
    let (tag, ack) = match kind {
        "deposit" => ("deposit_tx", "deposit_ack"),
        "withdraw" => ("withdraw_tx", "withdraw_ack"),
        "shutdown" => ("shutdown_sign", "shutdown_sign_ack"),
        _ => unreachable!(),
    };
    let first_account = if initiator {
        world.initiator
    } else {
        world.responder
    };
    let report = event(socket(world, initiator), &format!("channels.sign.{tag}")).await;
    let first = dual::signed(&world.world, &signed_report(&report), first_account, false);
    assert_eq!(first.transaction().leaf().nonce(), &0.into());
    assert_eq!(first.transaction().leaf().fee(), &FEE.into());
    signature(socket(world, initiator), &format!("channels.{tag}"), &first).await;
    let report = event(socket(world, !initiator), &format!("channels.sign.{ack}")).await;
    let complete = dual::signed(&world.world, &signed_report(&report), first_account, true);
    signature(
        socket(world, !initiator),
        &format!("channels.{ack}"),
        &complete,
    )
    .await;
    complete
}

async fn operation_reports(
    world: &mut Established,
    initiator: bool,
    kind: &str,
    signed: &Signed,
    mined: bool,
) {
    let (leaf, sender, ack, final_info) = match kind {
        "deposit" => (
            "channel_deposit_tx",
            "deposit_signed",
            "deposit_created",
            "channel_changed",
        ),
        "withdraw" => (
            "channel_withdraw_tx",
            "withdraw_signed",
            "withdraw_created",
            "channel_changed",
        ),
        "shutdown" => (
            "channel_close_mutual_tx",
            "close_mutual",
            "close_mutual",
            "channel_closed",
        ),
        _ => unreachable!(),
    };
    let channel = world.channel.clone();
    let outer_first = if initiator {
        [world.responder, world.initiator]
    } else {
        [world.initiator, world.responder]
    };
    for (role, initial) in [(initiator, sender), (!initiator, ack)] {
        let client = socket(world, role);
        let report = event(client, "channels.on_chain_tx").await;
        assert_eq!(report["params"]["channel_id"], channel);
        let data = &report["params"]["data"];
        assert_eq!(data["info"], if mined { final_info } else { initial });
        assert_eq!(data["type"], leaf);
        let wire = data["tx"].as_str().unwrap();
        let raw = api::decode_as(ApiType::Transaction, wire).unwrap();
        assert_eq!(raw, signed.encode());
        assert_eq!(wire, api::encode(ApiType::Transaction, &raw));
        let decoded = Signed::decode(&raw).unwrap();
        let mut view = decoded.transaction().view();
        for account in outer_first {
            assert_eq!(view.kind(), ae_tx::TransactionKind::GaMeta);
            assert_eq!(view.origin().unwrap(), account);
            view = view.inner().unwrap();
        }
        assert!(view.layer().is_none());
        assert_eq!(view.kind().native_name(), leaf);
        if mined {
            let history = request(
                client,
                "channels.history.fetch",
                json!({"type":["rpt"], "tag":["on_chain_tx"], "n":2}),
            )
            .await;
            let rows = history["result"].as_array().unwrap();
            assert_eq!(rows.len(), 2);
            // Native fold_history encodes the live tx_ text a second time.
            for (row, info) in rows.iter().zip([final_info, initial]) {
                assert_eq!(row["type"], "report");
                assert_eq!(row["tag"], "on_chain_tx");
                assert_eq!(
                    row["info"],
                    json!({
                        "type":leaf, "info":info, "tx":api::encode(ApiType::Transaction, wire.as_bytes()),
                    })
                );
            }
        }
    }
}

async fn balances(world: &mut Established, expected: [u64; 2]) {
    let accounts =
        [world.initiator, world.responder].map(|a| api::encode(ApiType::AccountPubkey, &a.0));
    for socket in [&mut world.world.a, &mut world.world.b] {
        let reply = request(
            socket,
            "channels.get.balances",
            json!({"accounts":accounts}),
        )
        .await;
        for (index, balance) in expected.into_iter().enumerate() {
            assert_eq!(reply["result"][index]["balance"], balance);
        }
    }
}

async fn adjust(
    world: &mut Established,
    initiator: bool,
    kind: &str,
    delta: u64,
    round: u64,
    expected: [u64; 2],
) {
    let before = ledger(world, None);
    assert_eq!(
        request(
            socket(world, initiator),
            &format!("channels.{kind}"),
            json!({"amount":delta,"fee":FEE})
        )
        .await["result"],
        "ok"
    );
    let signed = sign(world, initiator, kind).await;
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!("channel transaction")
    };
    let (owner, state_hash) = match tx.operation() {
        Operation::Deposit {
            from,
            amount,
            round: actual,
            state_hash,
            ..
        } if kind == "deposit" => {
            assert_eq!(amount, &delta.into());
            assert_eq!(actual, &round.into());
            (*from, state_hash)
        }
        Operation::Withdraw {
            to,
            amount,
            round: actual,
            state_hash,
            ..
        } if kind == "withdraw" => {
            assert_eq!(amount, &delta.into());
            assert_eq!(actual, &round.into());
            (*to, state_hash)
        }
        other => panic!("unexpected adjustment {other:?}"),
    };
    assert_eq!(
        owner,
        if initiator {
            world.initiator
        } else {
            world.responder
        }
    );
    operation_reports(world, initiator, kind, &signed, false).await;
    mine(world, Kind::Micro).await;
    operation_reports(world, initiator, kind, &signed, true).await;
    let after = ledger(world, Some(&signed));
    assert_ne!(after.root, before.root);
    assert_eq!(after.nonces, before.nonces);
    let channel = after.channel.as_ref().unwrap();
    assert_eq!(channel.round, round.into());
    assert_eq!(channel.channel_amount, (expected[0] + expected[1]).into());
    assert_eq!(&channel.state_hash, state_hash);
    for index in 0..2 {
        let mut balance = before.balances[index] - after.charges[index];
        if (index == 0) == initiator {
            balance -= u128::from(FEE);
            if kind == "deposit" {
                balance -= u128::from(delta);
            } else {
                balance += u128::from(delta);
            }
        }
        assert_eq!(after.balances[index], balance);
    }
    mine(world, Kind::Key).await;
    for socket in [&mut world.world.a, &mut world.world.b] {
        notice(socket, &format!("own_{kind}_locked")).await;
        notice(socket, &format!("{kind}_locked")).await;
    }
    world.settled(&signed).await;
    balances(world, expected).await;
}

async fn run(abi: u64, responder_abi: u64) {
    let row = Established::row_for_pair(abi, responder_abi, true);
    let mut world = Established::with_amounts(row, Duration::from_secs(10), false, AMOUNTS).await;
    balances(&mut world, AMOUNTS).await;
    let mut expected = AMOUNTS;
    for (initiator, kind, delta, round) in [
        (true, "deposit", 17, 2),
        (false, "deposit", 19, 3),
        (true, "withdraw", 5, 4),
        (false, "withdraw", 7, 5),
    ] {
        let index = usize::from(!initiator);
        if kind == "deposit" {
            expected[index] += delta;
        } else {
            expected[index] -= delta;
        }
        adjust(&mut world, initiator, kind, delta, round, expected).await;
    }
    let before = ledger(&world, None);
    assert_eq!(
        request(&mut world.world.a, "channels.shutdown", json!({"fee":FEE})).await["result"],
        "ok"
    );
    let signed = sign(&mut world, true, "shutdown").await;
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!("channel transaction")
    };
    let Operation::CloseMutual {
        initiator_amount,
        responder_amount,
        ..
    } = tx.operation()
    else {
        panic!("mutual close")
    };
    let payouts = [amount(initiator_amount), amount(responder_amount)];
    assert_eq!(
        payouts,
        expected.map(|balance| u128::from(balance - FEE / 2))
    );
    operation_reports(&mut world, true, "shutdown", &signed, false).await;
    for socket in [&mut world.world.a, &mut world.world.b] {
        notice(socket, "closing").await;
    }
    mine(&world, Kind::Micro).await;
    operation_reports(&mut world, true, "shutdown", &signed, true).await;
    let after = ledger(&world, Some(&signed));
    assert!(after.channel.is_none());
    assert_eq!(after.nonces, before.nonces);
    for (index, payout) in payouts.into_iter().enumerate() {
        assert_eq!(
            after.balances[index],
            before.balances[index] + payout - after.charges[index]
        );
    }
    recovery::replace_closing_clients(&mut world).await;
    mine(&world, Kind::Key).await;
    for socket in [&mut world.world.a, &mut world.world.b] {
        notice(socket, "closed_confirmed").await;
        closed(socket).await;
    }
    recovery::refused_after_removal(&world).await;
    world.stop().await;
}

#[tokio::test]
async fn solo_close_interrupts_ga_signing_before_a_peer_mutual_close() {
    for (method, tag, peer_ack) in [
        ("deposit", "deposit_tx", None),
        ("withdraw", "withdraw_tx", None),
        ("shutdown", "shutdown_sign", None),
        ("update.new", "update", None),
        ("deposit", "deposit_tx", Some("deposit_ack")),
        ("withdraw", "withdraw_tx", Some("withdraw_ack")),
        ("shutdown", "shutdown_sign", Some("shutdown_sign_ack")),
    ] {
        let row = Established::row_for_pair(3, 3, true);
        let mut world =
            Established::with_amounts(row, Duration::from_secs(10), false, AMOUNTS).await;
        // The closing path checks the protocol four key blocks behind
        // the tip. The isolated chain switches from Roma at height one.
        for _ in 0..3 {
            mine(&world, Kind::Key).await;
        }
        let parameters = match method {
            "shutdown" => json!({"fee":FEE}),
            "update.new" => json!({
                "from":api::encode(ApiType::AccountPubkey, &world.responder.0),
                "to":api::encode(ApiType::AccountPubkey, &world.initiator.0),
                "amount":17,
            }),
            _ => json!({"amount":17,"fee":FEE}),
        };
        assert_eq!(
            request(
                socket(&mut world, peer_ack.is_some()),
                &format!("channels.{method}"),
                parameters
            )
            .await["result"],
            "ok"
        );
        // Interrupt either a local signing request or the second signature
        // on an actual peer offer. Neither operation reaches the pool.
        let old = if let Some(ack) = peer_ack {
            let offer = event(&mut world.world.a, &format!("channels.sign.{tag}")).await;
            let first = dual::signed(&world.world, &signed_report(&offer), world.initiator, false);
            signature(&mut world.world.a, &format!("channels.{tag}"), &first).await;
            let pending = event(&mut world.world.b, &format!("channels.sign.{ack}")).await;
            assert_eq!(signed_report(&pending), first);
            pending
        } else {
            event(&mut world.world.b, &format!("channels.sign.{tag}")).await
        };
        assert_eq!(old["params"]["channel_id"], world.channel);
        assert_eq!(
            request(&mut world.world.a, "channels.close_solo", json!({})).await["result"],
            "ok"
        );
        let report = event(&mut world.world.a, "channels.sign.close_solo_sign").await;
        let solo = dual::signed(
            &world.world,
            &signed_report(&report),
            world.initiator,
            false,
        );
        signature(&mut world.world.a, "channels.close_solo_sign", &solo).await;
        force_progress::included(&world, &solo).await;
        unilateral::reports(&mut world, "solo_closing", &solo).await;
        for client in [&mut world.world.a, &mut world.world.b] {
            notice(client, "closing").await;
        }
        let closing = ledger(&world, None).channel.unwrap();
        assert!(closing.is_solo_closing());
        assert_eq!(closing.round, 1.into());
        mine(&world, Kind::Key).await;

        assert_eq!(
            request(&mut world.world.a, "channels.shutdown", json!({"fee":FEE})).await["result"],
            "ok"
        );
        let signed = sign(&mut world, true, "shutdown").await;
        let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
            panic!("channel close")
        };
        let Operation::CloseMutual {
            initiator_amount,
            responder_amount,
            ..
        } = tx.operation()
        else {
            panic!("mutual close")
        };
        assert_eq!(
            [amount(initiator_amount), amount(responder_amount)],
            AMOUNTS.map(|balance| u128::from(balance - FEE / 2))
        );
        operation_reports(&mut world, true, "shutdown", &signed, false).await;
        mine(&world, Kind::Micro).await;
        operation_reports(&mut world, true, "shutdown", &signed, true).await;
        assert!(ledger(&world, Some(&signed)).channel.is_none());
        mine(&world, Kind::Key).await;
        for client in [&mut world.world.a, &mut world.world.b] {
            notice(client, "closed_confirmed").await;
            closed(client).await;
        }
        world.stop().await;
    }
}

#[tokio::test]
async fn dual_ga_channels_deposit_withdraw_from_both_roles_and_close_with_exact_payouts() {
    for abi in [1, 3] {
        run(abi, abi).await;
    }
}

#[tokio::test]
async fn mixed_ga_channels_deposit_withdraw_from_both_roles_and_close_with_exact_payouts() {
    for (abi, responder) in [(1, 3), (3, 1)] {
        run(abi, responder).await;
    }
}
