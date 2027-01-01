use super::*;
use crate::channels::update_session::Phase;

async fn notification(socket: &mut Socket, method: &str) -> J {
    let msg = next(socket).await;
    assert_eq!(msg["method"], method, "{msg}");
    msg
}

async fn info(socket: &mut Socket, name: &str) {
    let msg = notification(socket, "channels.info").await;
    assert_eq!(msg["params"]["data"]["event"], name, "{msg}");
}

async fn reopen(world: &mut Established, state: &J) {
    recovery::leave(world).await;
    return_both(world, state).await;
}

async fn return_both(world: &mut Established, state: &J) {
    world.world.b = recovery::returning(world, true).await;
    let b = token(&next(&mut world.world.b).await);
    assert_ne!(b, world.world.b_token);
    world.world.b_token = b;
    world.world.a = recovery::returning(world, false).await;
    let a = token(&next(&mut world.world.a).await);
    assert_ne!(a, world.world.a_token);
    world.world.a_token = a;
    for socket in [&mut world.world.a, &mut world.world.b] {
        info(socket, "channel_reestablished").await;
        info(socket, "open").await;
        let report = notification(socket, "channels.update").await;
        assert_eq!(report["params"]["data"]["state"], state["signed_tx"]);
        assert_eq!(
            request(socket, "channels.get.offchain_state", json!({})).await["result"],
            *state
        );
    }
}

async fn cached(world: &Established, state: &J, phase: Phase) -> Vec<Option<Vec<u8>>> {
    let mut markers = Vec::new();
    let until = deadline();
    let tip = world.world.fixture.database().view().unwrap().status();
    for role in [Role::Initiator, Role::Responder] {
        let owner = world.owner(role);
        let updates = owner.handle().updates().unwrap();
        let snapshot = timeout_at(until, async {
            loop {
                let s = updates.inspect_pending(until).await.unwrap();
                if s.phase == phase && s.observed == tip && (phase != Phase::Open || s.drained()) {
                    break s;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(snapshot.solo.is_none());
        assert_eq!(json!(snapshot.cached_state), *state);
        assert_eq!(state["half_signed_tx"], "");
        markers.push(snapshot.cached_options.get("last_channel_change").cloned());
    }
    markers
}

async fn propose(world: &mut Established, initiator: bool, kind: &str) -> Signed {
    let account = if initiator {
        world.initiator
    } else {
        world.responder
    };
    let key = api::encode(ApiType::AccountPubkey, &account.0);
    let update = match kind {
        "deposit" => json!({"op":"OffChainDeposit","from":key,"amount":17}),
        "withdraw" => json!({"op":"OffChainWithdrawal","to":key,"amount":17}),
        _ => unreachable!(),
    };
    let client = socket(world, initiator);
    assert_eq!(
        request(
            client,
            &format!("channels.{kind}"),
            json!({"amount":17,"fee":FEE})
        )
        .await["result"],
        "ok"
    );
    let msg = notification(client, &format!("channels.sign.{kind}_tx")).await;
    assert_eq!(msg["params"]["data"]["updates"], json!([update]));
    let half = dual::signed(&world.world, &signed_report(&msg), account, false);
    assert_eq!(half.transaction().layers().len(), 1);
    assert_eq!(half.transaction().leaf().nonce(), &0.into());
    assert_eq!(half.transaction().leaf().fee(), &FEE.into());
    signature(
        socket(world, initiator),
        &format!("channels.{kind}_tx"),
        &half,
    )
    .await;
    let peer = socket(world, !initiator);
    info(peer, &format!("{kind}_created")).await;
    let request = notification(peer, &format!("channels.sign.{kind}_ack")).await;
    assert_eq!(request["params"]["data"]["updates"], json!([update]));
    assert_eq!(signed_report(&request), half);
    half
}

// The original node builds both GA layers for funding and round two.
// The shutdown proposals contain only the proposing participant's layer.
fn shutdown_vectors(abi: u64, other: u64) -> J {
    let rows: Vec<J> = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/erlang_mixed_ga_shutdown.json"
    ))
    .unwrap();
    rows.into_iter()
        .find(|row| row["initiator_abi"] == abi && row["responder_abi"] == other)
        .unwrap()
}

async fn restored(abi: u64, responder_abi: u64) -> (Established, J) {
    let row = Established::row_for_pair(abi, responder_abi, true);
    let mut world = Box::pin(Established::with_amounts_depth(
        row,
        Duration::from_secs(10),
        false,
        AMOUNTS,
        // Reestablishment retains the factor. A zero txfee factor confirms after one key.
        ("txfee", 0),
    ))
    .await;
    let reference = shutdown_vectors(abi, responder_abi);
    assert_eq!(
        world.state().await["signed_tx"],
        api::encode(ApiType::Transaction, &bytes(&reference["funding"]))
    );
    let half = world.begin().await;
    signature(&mut world.world.a, "channels.update", &half).await;
    let transfer = world.complete().await;
    assert_eq!(transfer.transaction().leaf().nonce(), &2.into());
    assert_eq!(transfer.encode(), bytes(&reference["transfer"]));
    let state = world.state().await;
    assert_eq!(
        state["signed_tx"],
        api::encode(ApiType::Transaction, &transfer.encode())
    );
    reopen(&mut world, &state).await;
    (world, state)
}

async fn retry(abi: u64, responder_abi: u64, initiator: bool, kind: &str) {
    let (mut world, state) = Box::pin(restored(abi, responder_abi)).await;
    let previous = cached(&world, &state, Phase::Open).await;
    let before = ledger(&world, None);
    let ack = format!("channels.{kind}_ack");
    let first = propose(&mut world, initiator, kind).await;
    let peer = socket(&mut world, !initiator);
    assert_eq!(
        request(peer, &ack, json!({"error":42})).await["result"],
        "ok"
    );
    info(peer, "aborted_update").await;
    let conflict = notification(socket(&mut world, initiator), "channels.conflict").await;
    assert_eq!(conflict["params"]["channel_id"], world.channel);
    assert_eq!(conflict["params"]["data"]["round"], 2);
    assert_eq!(conflict["params"]["data"]["error_code"], 42);
    // A request on each socket also detects extra queued conflict reports.
    assert_eq!(world.state().await, state);
    assert_eq!(
        request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
        state
    );
    assert_eq!(cached(&world, &state, Phase::Open).await, previous);
    assert_eq!(ledger(&world, None).root, before.root);

    let half = propose(&mut world, initiator, kind).await;
    assert_eq!(half, first);
    let actor = if initiator {
        world.initiator
    } else {
        world.responder
    };
    let signed = dual::signed(&world.world, &half, actor, true);
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!("channel adjustment")
    };
    let (owner, delta, round, hash) = match tx.operation() {
        Operation::Deposit {
            from,
            amount,
            round,
            state_hash,
            ..
        } if kind == "deposit" => (from, amount, round, state_hash),
        Operation::Withdraw {
            to,
            amount,
            round,
            state_hash,
            ..
        } if kind == "withdraw" => (to, amount, round, state_hash),
        other => panic!("unexpected adjustment {other:?}"),
    };
    assert_eq!(*owner, actor);
    assert_eq!(*delta, 17.into());
    assert_eq!(*round, 3.into());
    signature(socket(&mut world, !initiator), &ack, &signed).await;
    operation_reports(&mut world, initiator, kind, &signed, false).await;
    mine(&world, Kind::Micro).await;
    operation_reports(&mut world, initiator, kind, &signed, true).await;
    let after = ledger(&world, Some(&signed));
    assert_eq!(after.nonces, before.nonces);
    let channel = after.channel.unwrap();
    assert_eq!(channel.round, *round);
    assert_eq!(channel.state_hash, *hash);
    let mut expected = [AMOUNTS[0] - 1, AMOUNTS[1] + 1];
    let index = usize::from(!initiator);
    let mut wallet = before.balances;
    wallet[index] -= u128::from(FEE);
    if kind == "deposit" {
        wallet[index] -= 17;
        expected[index] += 17;
    } else {
        wallet[index] += 17;
        expected[index] -= 17;
    }
    assert_eq!(channel.channel_amount, (expected[0] + expected[1]).into());
    for (i, balance) in wallet.into_iter().enumerate() {
        assert_eq!(after.balances[i], balance - after.charges[i]);
    }
    // Inclusion alone must not publish an adjustment as a locked state.
    assert_eq!(
        cached(&world, &state, Phase::AdjustmentDepth).await,
        previous
    );
    mine(&world, Kind::Key).await;
    for client in [&mut world.world.a, &mut world.world.b] {
        info(client, &format!("own_{kind}_locked")).await;
        info(client, &format!("{kind}_locked")).await;
        let report = notification(client, "channels.update").await;
        assert_eq!(
            report["params"]["data"]["state"],
            api::encode(ApiType::Transaction, &signed.encode())
        );
    }
    let locked = world.state().await;
    assert_eq!(
        locked["signed_tx"],
        api::encode(ApiType::Transaction, &signed.encode())
    );
    let mut marker = vec![1];
    marker.extend_from_slice(&signed.hash().0);
    let expected_markers = vec![Some(marker); 2];
    // Check before leave, since leaving writes the cache again.
    assert_eq!(cached(&world, &locked, Phase::Open).await, expected_markers);
    balances(&mut world, expected).await;
    reopen(&mut world, &locked).await;
    assert_eq!(cached(&world, &locked, Phase::Open).await, expected_markers);
    balances(&mut world, expected).await;
    world.stop().await;
}

#[tokio::test]
async fn restored_mixed_ga_channels_retry_aborted_adjustments_and_recover_the_locked_state() {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            for kind in ["deposit", "withdraw"] {
                Box::pin(retry(abi, other, initiator, kind)).await;
            }
        }
    }
}

async fn close_offer(world: &mut Established, initiator: bool) -> Signed {
    let actor = if initiator {
        world.initiator
    } else {
        world.responder
    };
    let client = socket(world, initiator);
    assert_eq!(
        request(client, "channels.shutdown", json!({"fee":FEE})).await["result"],
        "ok"
    );
    let offer = notification(client, "channels.sign.shutdown_sign").await;
    assert_eq!(offer["params"]["channel_id"], world.channel);
    let half = dual::signed(&world.world, &signed_report(&offer), actor, false);
    assert_eq!(half.transaction().layers().len(), 1);
    assert_eq!(half.transaction().leaf().nonce(), &0.into());
    assert_eq!(half.transaction().leaf().fee(), &FEE.into());
    signature(socket(world, initiator), "channels.shutdown_sign", &half).await;
    let peer = socket(world, !initiator);
    info(peer, "shutdown").await;
    let ack = notification(peer, "channels.sign.shutdown_sign_ack").await;
    assert_eq!(ack["params"]["channel_id"], world.channel);
    assert_eq!(signed_report(&ack), half);
    half
}

async fn last_send(client: &mut Socket) -> J {
    let history = request(
        client,
        "channels.history.fetch",
        json!({"type":["snd"],"n":1}),
    )
    .await;
    let rows = history["result"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["type"], "send");
    rows[0].clone()
}

async fn close_after_rejections(abi: u64, other: u64, initiator: bool) {
    let (mut world, state) = Box::pin(restored(abi, other)).await;
    let previous = cached(&world, &state, Phase::Open).await;
    let before = ledger(&world, None);
    let mut prior = None;
    let ack = "channels.shutdown_sign_ack";
    for code in [42, 5] {
        let half = close_offer(&mut world, initiator).await;
        if let Some(first) = prior.as_ref() {
            assert_eq!(&half, first);
        }
        prior = Some(half);
        let peer = socket(&mut world, !initiator);
        assert_eq!(
            request(peer, ack, json!({"error":code})).await["result"],
            "ok"
        );
        info(peer, "aborted_update").await;
        let conflict = notification(socket(&mut world, initiator), "channels.conflict").await;
        assert_eq!(conflict["params"]["channel_id"], world.channel);
        assert_eq!(conflict["params"]["data"]["round"], 2);
        assert_eq!(conflict["params"]["data"]["error_code"], code);
        let refusal = last_send(socket(&mut world, !initiator)).await;
        assert_eq!(refusal["tag"], "shutdown_error");
        assert_eq!(refusal["info"]["round"], 2);
        assert_eq!(refusal["info"]["error_code"], code);
        let sent = last_send(socket(&mut world, initiator)).await;
        // The special rejection branch logs a deposit error locally even
        // though it sends no second error frame to the other participant.
        if code == 5 {
            assert_eq!(sent["tag"], "deposit_error");
            assert_eq!(sent["info"], refusal["info"]);
        } else {
            assert_eq!(sent["tag"], "shutdown");
        }
        for client in [&mut world.world.a, &mut world.world.b] {
            assert_eq!(
                request(client, "channels.get.offchain_state", json!({})).await["result"],
                state
            );
        }
        assert_eq!(cached(&world, &state, Phase::Open).await, previous);
        assert_eq!(ledger(&world, None).root, before.root);
    }
    let half = close_offer(&mut world, initiator).await;
    assert_eq!(half, prior.unwrap());
    let actor = if initiator {
        world.initiator
    } else {
        world.responder
    };
    let signed = dual::signed(&world.world, &half, actor, true);
    signature(socket(&mut world, !initiator), ack, &signed).await;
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
        [AMOUNTS[0] - 1, AMOUNTS[1] + 1].map(|n| u128::from(n - FEE / 2))
    );
    operation_reports(&mut world, initiator, "shutdown", &signed, false).await;
    for client in [&mut world.world.a, &mut world.world.b] {
        info(client, "closing").await;
    }
    mine(&world, Kind::Micro).await;
    operation_reports(&mut world, initiator, "shutdown", &signed, true).await;
    let after = ledger(&world, Some(&signed));
    assert!(after.channel.is_none());
    assert_eq!(after.nonces, before.nonces);
    for (i, payout) in payouts.into_iter().enumerate() {
        assert_eq!(
            after.balances[i],
            before.balances[i] + payout - after.charges[i]
        );
    }
    mine(&world, Kind::Key).await;
    for client in [&mut world.world.a, &mut world.world.b] {
        info(client, "closed_confirmed").await;
        closed(client).await;
    }
    recovery::refused_after_removal(&world).await;
    world.stop().await;
}

#[tokio::test]
async fn restored_mixed_ga_mutual_close_retries_two_peer_rejections() {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            Box::pin(close_after_rejections(abi, other, initiator)).await;
        }
    }
}

async fn leave_while_closing(abi: u64, other: u64, initiator: bool, code: u16) {
    use crate::channels::update_service::{CommandError, Reply};
    use ae_channels::query;
    let (mut world, state) = Box::pin(restored(abi, other)).await;
    let markers = cached(&world, &state, Phase::Open).await;
    let before = ledger(&world, None);
    let half = close_offer(&mut world, initiator).await;
    let proposer = if initiator { "initiator" } else { "responder" };
    assert_eq!(
        half.encode(),
        bytes(&shutdown_vectors(abi, other)[proposer])
    );
    let mut pending = Vec::new();
    for (role, account) in [
        (Role::Initiator, world.initiator),
        (Role::Responder, world.responder),
    ] {
        let owner = world.owner(role);
        let commands = owner.handle().updates().unwrap();
        let lookup = commands
            .query(
                query::Request::ContractCall {
                    contract: [8; 32],
                    caller: account,
                    round: 2.into(),
                },
                4096,
                deadline(),
            )
            .unwrap();
        let leave = commands.leave(deadline()).unwrap();
        // The inspection crosses the same mailbox after both calls. Neither
        // can run until the peer's refusal returns this side to open.
        let snapshot = commands.inspect_pending(deadline()).await.unwrap();
        let proposer = (role == Role::Initiator) == initiator;
        assert_eq!(
            snapshot.phase,
            if proposer {
                Phase::MutualClosing
            } else {
                Phase::AwaitingSignature
            }
        );
        assert_eq!(snapshot.driver_events, 2);
        assert_eq!(json!(snapshot.cached_state), state);
        pending.push((lookup, leave));
    }
    let peer = socket(&mut world, !initiator);
    assert_eq!(
        request(peer, "channels.shutdown_sign_ack", json!({"error":code})).await["result"],
        "ok"
    );
    info(peer, "aborted_update").await;
    let conflict = notification(socket(&mut world, initiator), "channels.conflict").await;
    assert_eq!(conflict["params"]["channel_id"], world.channel);
    assert_eq!(conflict["params"]["data"]["round"], 2);
    assert_eq!(conflict["params"]["data"]["error_code"], code);
    for (mut lookup, mut leave) in pending {
        // The lookup would have been postponed again in awaiting_leave_ack.
        assert!(matches!(
            lookup.wait(deadline()).await,
            Err(CommandError::Query(query::Error::CallNotFound))
        ));
        assert!(matches!(leave.wait(deadline()).await, Ok(Reply::Done)));
    }
    for client in [&mut world.world.a, &mut world.world.b] {
        let report = notification(client, "channels.leave").await;
        assert_eq!(report["params"]["channel_id"], world.channel);
        assert_eq!(report["params"]["data"]["state"], state["signed_tx"]);
        closed(client).await;
    }
    recovery::wait_retired(&world).await;
    assert_eq!(ledger(&world, None).root, before.root);
    return_both(&mut world, &state).await;
    assert_eq!(cached(&world, &state, Phase::Open).await, markers);
    assert_eq!(close_offer(&mut world, initiator).await, half);
    world.stop().await;
}

#[tokio::test]
async fn restored_mixed_ga_channels_leave_after_postponed_peer_refusal() {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            for code in [42, 5] {
                Box::pin(leave_while_closing(abi, other, initiator, code)).await;
            }
        }
    }
}
