use super::*;
use crate::channels::update_service::{CommandError, Ticket};

#[derive(Clone, Copy)]
pub(super) enum Setup {
    Restored,
    ProposerFirst,
    PeerFirst,
    RefuseBetweenReplacements,
}

#[derive(Clone, Copy)]
pub(super) enum FollowUp {
    Leave,
    EarlierLookup,
}

async fn queue(
    world: &Established,
    state: &J,
    initiator: bool,
    follow_up: FollowUp,
) -> Vec<[Ticket; 2]> {
    let mut pending = Vec::new();
    for (role, account) in [
        (Role::Initiator, world.initiator),
        (Role::Responder, world.responder),
    ] {
        let owner = world.owner(role);
        let commands = owner.handle().updates().unwrap();
        let lookup = |round: u64| {
            commands
                .query(
                    ae_channels::query::Request::ContractCall {
                        contract: [8; 32],
                        caller: account,
                        round: round.into(),
                    },
                    4096,
                    deadline(),
                )
                .unwrap()
        };
        let first = lookup(2);
        let second = match follow_up {
            FollowUp::Leave => commands.leave(deadline()).unwrap(),
            // Keep both owners alive after the refusal so that the
            // proposer can still replace its client on the open channel.
            FollowUp::EarlierLookup => lookup(1),
        };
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
        assert_eq!(json!(snapshot.cached_state), *state);
        pending.push([first, second]);
    }
    pending
}

// The initiator proposed the transfer at round two. When the responder
// proposes shutdown, the initiator's last send is still that update.
fn last_send(world: &Established, actor: bool, initiator: bool, state: &J, half: &Signed) -> J {
    let channel = api::encode(ApiType::Channel, world.channel.as_bytes());
    let tip = world.world.fixture.top();
    if actor == initiator {
        return refusal::sent_shutdown(&channel, half, tip);
    }
    let transfer =
        api::decode_as(ApiType::Transaction, state["signed_tx"].as_str().unwrap()).unwrap();
    if !actor {
        let tx = refusal::twice(ApiType::Transaction, &transfer);
        return json!({"type":"send","tag":"update_ack","info":{"channel_id":channel,"data":{"tx":tx}}});
    }
    let signed = Signed::decode(&transfer).unwrap();
    let offer = Established::authorize(&world.world, &signed, false);
    let tx = refusal::twice(ApiType::Transaction, &offer.encode());
    let block_hash = refusal::twice(ApiType::MicroBlockHash, &tip.0);
    let update = ae_tx::channels::Update::Transfer {
        from: world.initiator,
        to: world.responder,
        amount: 1u64.into(),
    }
    .encode();
    // JSX groups invalid UTF-8 differently from Rust's lossy conversion.
    // Pin the exact update string returned by both original ABI orders.
    let text = ae_codec::jsx::clean_string(&update);
    assert_eq!(
        hex::encode(ae_crypto::sha256(text.as_bytes()).0),
        "78f3d7739241e541409b65e2a4b7beed936dfe81bbe016e52b5a8d47684a3ec4"
    );
    json!({
        "type":"send",
        "tag":"update",
        "info":{
            "channel_id":channel,
            "block_hash":block_hash,
            "data":{"tx":tx,"updates":[text]}
        }
    })
}

async fn replace_client(world: &mut Established, actor: bool, state: &J, phase: Phase) {
    let role = if actor {
        Role::Initiator
    } else {
        Role::Responder
    };
    let owner = world.owner(role);
    let mut replacement = recovery::returning(world, !actor).await;
    let expected = if actor {
        &world.world.a_token
    } else {
        &world.world.b_token
    };
    assert_eq!(&token(&next(&mut replacement).await), expected);
    let old = socket(world, actor);
    assert!(closed(old).await.is_empty());
    *old = replacement;
    assert_eq!(world.owner(role).id(), owner.id());
    let pending = owner
        .handle()
        .updates()
        .unwrap()
        .inspect_pending(deadline())
        .await
        .unwrap();
    assert_eq!(pending.phase, phase);
    assert_eq!(
        pending.driver_events,
        if phase == Phase::Open { 0 } else { 2 }
    );
    assert_eq!(json!(pending.cached_state), *state);
}

async fn replace_pending(
    world: &mut Established,
    actor: bool,
    initiator: bool,
    state: &J,
    half: &Signed,
) {
    let phase = if actor == initiator {
        Phase::MutualClosing
    } else {
        Phase::AwaitingSignature
    };
    replace_client(world, actor, state, phase).await;
    let sent = last_send(world, actor, initiator, state, half);
    let id = world.channel.clone();
    refusal::replacement_history(socket(world, actor), &id, sent, json!([])).await;
}

pub(super) async fn refuse(
    abi: u64,
    other: u64,
    initiator: bool,
    code: u16,
    removed: bool,
    setup: Setup,
) {
    let (mut world, state) = match setup {
        Setup::Restored => Box::pin(restored(abi, other)).await,
        Setup::ProposerFirst | Setup::PeerFirst | Setup::RefuseBetweenReplacements => {
            Box::pin(funded(abi, other)).await
        }
    };
    let markers = cached(&world, &state, Phase::Open).await;
    let before = ledger(&world, None);
    let half = close_offer(&mut world, initiator).await;
    let proposer = if initiator { "initiator" } else { "responder" };
    assert_eq!(
        half.encode(),
        bytes(&shutdown_vectors(abi, other)[proposer])
    );
    let expected = refusal::prepare_location(&world, &half, removed).await;
    let follow_up = match setup {
        Setup::RefuseBetweenReplacements => FollowUp::EarlierLookup,
        _ => FollowUp::Leave,
    };
    let mut pending = queue(&world, &state, initiator, follow_up).await;
    let order = match setup {
        Setup::Restored => &[][..],
        Setup::ProposerFirst => &[initiator, !initiator][..],
        Setup::PeerFirst => &[!initiator, initiator][..],
        Setup::RefuseBetweenReplacements => &[!initiator][..],
    };
    for &actor in order {
        replace_pending(&mut world, actor, initiator, &state, &half).await;
    }
    let until = deadline();
    let deliveries: Vec<_> = pending
        .iter_mut()
        .map(|tickets| refusal::observe(tickets, until, follow_up))
        .collect();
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
    for delivery in deliveries {
        delivery.await;
    }
    if matches!(setup, Setup::RefuseBetweenReplacements) {
        // The old proposer saw the conflict. Its replacement can read it
        // in history, but must not receive a second live notification.
        assert_eq!(cached(&world, &state, Phase::Open).await, markers);
        replace_client(&mut world, initiator, &state, Phase::Open).await;
        refusal::after_replacement(&mut world, initiator, code, &half).await;
        assert_eq!(
            request(&mut world.world.a, "channels.leave", json!({})).await["result"],
            "ok"
        );
    }
    for client in [&mut world.world.a, &mut world.world.b] {
        let report = notification(client, "channels.leave").await;
        assert_eq!(report["params"]["channel_id"], world.channel);
        assert_eq!(report["params"]["data"]["state"], state["signed_tx"]);
        // Closing the channel must not replay either rejection report.
        for message in closed(client).await {
            assert_ne!(message["method"], "channels.conflict");
            assert_ne!(message["params"]["data"]["event"], "aborted_update");
        }
    }
    recovery::wait_retired(&world).await;
    assert_eq!(ledger(&world, None).root, before.root);
    return_both(&mut world, &state).await;
    assert_eq!(cached(&world, &state, Phase::Open).await, markers);
    assert_eq!(refusal::location(&world, &half), expected);
    assert_eq!(close_offer(&mut world, initiator).await, half);
    world.stop().await;
}

#[tokio::test]
async fn funded_mixed_ga_channels_replace_both_clients_during_a_queued_shutdown() {
    exercise(Setup::ProposerFirst).await;
}

#[tokio::test]
async fn funded_mixed_ga_channels_replace_the_peer_first_during_shutdown() {
    exercise(Setup::PeerFirst).await;
}

#[tokio::test]
async fn funded_mixed_ga_channels_refuse_shutdown_between_client_replacements() {
    exercise(Setup::RefuseBetweenReplacements).await;
}

async fn exercise(setup: Setup) {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            for (code, removed) in refusal::CASES {
                Box::pin(refuse(abi, other, initiator, code, removed, setup)).await;
            }
        }
    }
}

async fn disconnect(abi: u64, other: u64, initiator: bool, proposer: bool) {
    let (mut world, state) = Box::pin(restored(abi, other)).await;
    let before = ledger(&world, None);
    let markers = cached(&world, &state, Phase::Open).await;
    let half = close_offer(&mut world, initiator).await;
    let expected = refusal::prepare_location(&world, &half, true).await;
    let mut pending = queue(&world, &state, initiator, FollowUp::Leave).await;
    // A restored open channel never acquired the original funding permission
    // to stay resident after its client disconnects.
    let actor = initiator == proposer;
    timeout_at(deadline(), socket(&mut world, actor).close(None))
        .await
        .unwrap()
        .unwrap();
    let until = deadline();
    for ticket in pending.iter_mut().flatten() {
        let result = ticket.wait(until).await;
        assert!(matches!(result, Err(CommandError::Closed)), "{result:?}");
    }
    let peer = closed(socket(&mut world, !actor)).await;
    assert_eq!(
        peer,
        [json!({
            "jsonrpc":"2.0", "version":1, "method":"channels.info",
            "params":{"channel_id":world.channel, "data":{"event":"died"}}
        })]
    );
    recovery::wait_retired(&world).await;
    assert_eq!(ledger(&world, None).root, before.root);
    return_both(&mut world, &state).await;
    assert_eq!(cached(&world, &state, Phase::Open).await, markers);
    assert_eq!(refusal::location(&world, &half), expected);
    assert_eq!(close_offer(&mut world, initiator).await, half);
    world.stop().await;
}

#[tokio::test]
async fn restored_mixed_ga_channels_drop_postponed_calls_on_client_loss() {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            for proposer in [true, false] {
                Box::pin(disconnect(abi, other, initiator, proposer)).await;
            }
        }
    }
}
