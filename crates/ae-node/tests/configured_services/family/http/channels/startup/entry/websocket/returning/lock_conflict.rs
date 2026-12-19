use super::onchain::{notice, request, state};
use super::*;
use crate::family::http::channels::watcher::mine;
use ae_channels::{
    codec::{self, Message as Wire},
    funding::exchange::SignTag,
    noise::session::{Received, Sender},
    opening::{self, Preference, Setup, Strategy, Terms},
    routing::Initiator,
};
use ae_node::channels::{
    client::Receiver, funding::Event, funding_service, update_session::Session, updates::Block,
};

#[tokio::test]
async fn deposit_lock_shutdown_races_acknowledge_before_conflict() {
    cases(Role::Initiator, "deposit").await;
}

#[tokio::test]
async fn withdraw_lock_shutdown_races_acknowledge_before_conflict() {
    cases(Role::Initiator, "withdraw").await;
}

#[tokio::test]
async fn responder_deposit_lock_shutdown_races_acknowledge_before_conflict() {
    cases(Role::Responder, "deposit").await;
}

#[tokio::test]
async fn responder_withdraw_lock_shutdown_races_acknowledge_before_conflict() {
    cases(Role::Responder, "withdraw").await;
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Id,
    Zero,
    Notification,
    Batch,
}

async fn cases(role: Role, kind: &str) {
    for command in [
        "channels.update.new",
        "channels.deposit",
        "channels.withdraw",
    ] {
        for mode in [Mode::Id, Mode::Zero, Mode::Notification, Mode::Batch] {
            for report in [true, false] {
                eprintln!("{role:?} {kind} {command} {mode:?} report_conflict={report}");
                Box::pin(check(role, kind, command, mode, report)).await;
            }
        }
    }
}

async fn frame(peer: &mut Session) -> Received {
    loop {
        if let Event::Peer(frame) = peer.next_event(deadline()).await.unwrap() {
            return frame;
        }
    }
}

async fn transmit(sender: &Sender, message: Wire<'_>) {
    sender
        .try_send(&message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
}

// One participant uses the configured WebSocket. Its peer deliberately
// withholds the adjustment lock until the close request has been handled.
async fn connect_pair(
    role: Role,
    address: std::net::SocketAddr,
    handle: &node::Handle,
    setup: Setup,
    settings: &Settings,
    report: bool,
) -> (Client, opening::Accepted) {
    let extra = format!("&keep_running=false&report_conflict={report}");
    let query = |side: &str, port: u16| query_string(side, port, &extra).replace("&ttl=-1", "");
    match role {
        Role::Initiator => {
            let listener = opening::Responder::listen(
                "127.0.0.1:0".parse().unwrap(),
                Initiator::Exact(payer().public_key().0),
                setup,
                &settings.admission,
                &settings.listeners,
                &settings.router,
                Default::default(),
            )
            .unwrap();
            let mut socket =
                connect(address, &query("initiator", listener.local_addr().port())).await;
            let peer = listener
                .wait(|_| async { panic!("exact initiator") }, deadline())
                .await
                .unwrap();
            assert_eq!(peer.role(), Role::Responder);
            let _ = token(&next(&mut socket).await);
            (socket, peer)
        }
        Role::Responder => {
            let mut socket = connect(address, &query("responder", 0)).await;
            let _ = token(&next(&mut socket).await);
            let bindings = handle.channels().unwrap().listeners.bindings;
            assert_eq!(bindings.len(), 1);
            let port = bindings[0].address.port();
            assert_ne!(port, 0);
            let peer = opening::connect(
                ([127, 0, 0, 1], port).into(),
                [9; 32],
                setup,
                &settings.admission,
                settings.budget.clone(),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            assert_eq!(peer.role(), Role::Initiator);
            (socket, peer)
        }
    }
}

async fn approve_create(
    role: Role,
    socket: &mut Client,
    profile: &ae_protocol::NetworkProfile,
    funding: &funding_service::Handle,
    client: &mut Receiver,
) -> Value {
    let (request_tag, response_tag, own_info, peer_info) = match role {
        Role::Initiator => {
            sign(
                socket,
                "channels.sign.initiator_sign",
                "channels.initiator_sign",
                profile,
                false,
            )
            .await;
            (
                Tag::FundingCreated,
                SignTag::FundingCreated,
                "funding_signed",
                "funding_created",
            )
        }
        Role::Responder => (
            Tag::Create,
            SignTag::Create,
            "funding_created",
            "funding_signed",
        ),
    };
    let create = signature(client, request_tag).await;
    let approved = signed(&create, profile, role == Role::Initiator);
    funding
        .submit_signature(response_tag, approved, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    if role == Role::Responder {
        sign(
            socket,
            "channels.sign.responder_sign",
            "channels.responder_sign",
            profile,
            true,
        )
        .await;
    }
    let submitted = event(socket, "channels.on_chain_tx").await;
    assert_eq!(submitted["params"]["data"]["info"], own_info);
    loop {
        let item = client.recv(deadline()).await.unwrap();
        match &item.message.info {
            Payload::OnChain {
                transaction, info, ..
            } => {
                assert_eq!(info, peer_info);
                assert_eq!(
                    submitted["params"]["data"]["tx"],
                    api::encode(ApiType::Transaction, transaction)
                );
                return submitted;
            }
            Payload::Died(reason) => panic!("funding peer stopped {reason:?}"),
            _ => (),
        }
    }
}

fn participants(role: Role) -> (Ed25519SecretKey, Ed25519SecretKey) {
    match role {
        Role::Initiator => (payer(), responder()),
        Role::Responder => (responder(), payer()),
    }
}

async fn check(role: Role, kind: &str, command: &str, mode: Mode, report: bool) {
    let lab = Lab::new();
    let (mut running, profile, genesis) = launch_mode(&lab, true).await;
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let handle = running.handle();
    let (manager, settings) = settings();
    let setup = Setup {
        chain_hash: genesis,
        minimum_depth: Preference {
            strategy: Some(Strategy::Plain),
            value: Some(1.into()),
        },
        terms: Terms {
            initiator: payer().public_key().0,
            responder: responder().public_key().0,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            push_amount: 10.into(),
            channel_reserve: 2.into(),
            lock_period: 5.into(),
        },
    };

    let (mut socket, accepted) =
        connect_pair(role, address, &handle, setup, &settings, report).await;
    let sender = accepted.sender();
    let mut config = funding_service::Config::default();
    config.create.fee = Some(100_000_000_000_000u64.into());
    let (mut funding, mut client) = handle.start_channel_funding(accepted, config).unwrap();
    let submitted = approve_create(role, &mut socket, &profile, &funding.handle, &mut client).await;
    mine(&handle, Kind::Micro).await;
    mine(&handle, Kind::Key).await;
    event(&mut socket, "channels.update").await;
    let established = funding.finish(deadline()).await.unwrap();
    let id = established.channel.id();
    let channel = api::encode(ApiType::Channel, &id);
    assert_eq!(submitted["params"]["channel_id"], channel);
    let actor = handle.channel_by_role(id, role).unwrap().unwrap().id;
    let mut peer = established.updates(&handle, Default::default()).unwrap();
    let before = state(&mut socket).await;
    assert!(before.is_object(), "{before}");

    assert_eq!(
        request(
            &mut socket,
            &format!("channels.{kind}"),
            json!({"amount":17})
        )
        .await["result"],
        "ok"
    );

    let (owner, other) = participants(role);
    let report_tx = event(&mut socket, &format!("channels.sign.{kind}_tx")).await;
    let unsigned = api::decode_as(
        ApiType::Transaction,
        report_tx["params"]["data"]["signed_tx"].as_str().unwrap(),
    )
    .unwrap();
    let tx = ae_execution::channels::state::Signed::decode(&unsigned)
        .unwrap()
        .transaction()
        .clone();
    let mut signing = profile.signing_prefix(false);
    signing.extend(tx.encode());
    let mut adjustment = SignedTransaction::new(tx, vec![owner.sign(&signing)]);
    let half = adjustment.encode();
    assert_eq!(
        request(
            &mut socket,
            &format!("channels.{kind}_tx"),
            json!({"signed_tx":api::encode(ApiType::Transaction,&half)})
        )
        .await["result"],
        "ok"
    );
    let created = frame(&mut peer).await;
    let proposal = match (kind, created.message().unwrap()) {
        ("deposit", Wire::DepositCreated(m)) | ("withdraw", Wire::WithdrawCreated(m)) => m,
        _ => panic!("expected {kind} proposal"),
    };
    assert_eq!(proposal.channel_id, id);
    assert_eq!(proposal.tx, half.as_slice());
    adjustment.add_signatures([other.sign(&signing)]);
    let bytes = adjustment.encode();
    let ack = codec::Signed {
        channel_id: &id,
        block_hash: proposal.block_hash,
        tx: &bytes,
    };
    transmit(
        &sender,
        if kind == "deposit" {
            Wire::DepositSigned(ack)
        } else {
            Wire::WithdrawSigned(ack)
        },
    )
    .await;
    let onchain = event(&mut socket, "channels.on_chain_tx").await;
    assert_eq!(
        onchain["params"]["data"]["tx"],
        api::encode(ApiType::Transaction, &bytes)
    );
    assert_eq!(onchain["params"]["data"]["info"], format!("{kind}_signed"));
    mine(&handle, Kind::Micro).await;
    assert_eq!(
        event(&mut socket, "channels.on_chain_tx").await["params"]["data"]["info"],
        "channel_changed"
    );
    mine(&handle, Kind::Key).await;
    notice(&mut socket, &format!("own_{kind}_locked")).await;
    let locked = frame(&mut peer).await;
    let lock = match (kind, locked.message().unwrap()) {
        ("deposit", Wire::DepositLocked(m)) | ("withdraw", Wire::WithdrawLocked(m)) => m,
        _ => panic!("expected {kind} lock"),
    };
    assert_eq!(lock.channel_id, id);
    assert_eq!(lock.data, adjustment.hash().0);

    let close = peer
        .prepare_mutual_close(
            Default::default(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .await
        .unwrap();
    let tx = close.request.signed().transaction().clone();
    let mut signing = profile.signing_prefix(false);
    signing.extend(tx.encode());
    let bytes = SignedTransaction::new(tx, vec![other.sign(&signing)]).encode();
    transmit(
        &sender,
        Wire::Shutdown(codec::Signed {
            channel_id: &id,
            block_hash: close.request.block_hash(),
            tx: &bytes,
        }),
    )
    .await;
    notice(&mut socket, "shutdown").await;
    let ack = next(&mut socket).await;
    assert_eq!(ack["method"], "channels.sign.shutdown_sign_ack", "{ack}");
    assert_eq!(ack["params"]["channel_id"], channel);
    assert_eq!(
        ack["params"]["data"]["signed_tx"],
        api::encode(ApiType::Transaction, &bytes)
    );

    race(&mut socket, role, command, mode, report, &channel).await;
    assert_eq!(
        frame(&mut peer).await.message().unwrap(),
        Wire::ShutdownError(codec::Rejected {
            channel_id: &id,
            round: 1.into(),
            error_code: 2.into()
        })
    );
    // The query and ping use the very next frames so extra replies, reports
    // or new signing requests cannot disappear behind a filtered event read.
    assert_eq!(state(&mut socket).await, before);
    ping(&mut socket).await;
    assert_eq!(handle.channel_by_role(id, role).unwrap().unwrap().id, actor);
    drop(socket);
    peer.shutdown().await;
    manager.shutdown().await;
    until(|| {
        let s = handle.channels().unwrap();
        s.admitted == 0 && s.websockets == 0 && s.jobs.active == 0
    })
    .await;
    assert!(running.shutdown().await.unwrap().status().joined);
}

async fn race(
    socket: &mut Client,
    role: Role,
    command: &str,
    mode: Mode,
    report: bool,
    channel: &str,
) {
    let mut params = json!({"amount":1});
    if command == "channels.update.new" {
        let (from, to) = participants(role);
        params["from"] = json!(api::encode(
            ApiType::AccountPubkey,
            from.public_key().as_ref()
        ));
        params["to"] = json!(api::encode(
            ApiType::AccountPubkey,
            to.public_key().as_ref()
        ));
    }
    let mut call = json!({"jsonrpc":"2.0","method":command,"params":params});
    let direct = match mode {
        Mode::Id | Mode::Zero => {
            let id = if matches!(mode, Mode::Id) {
                json!("race")
            } else {
                json!(0)
            };
            call["id"] = id.clone();
            Some(json!({"jsonrpc":"2.0","version":1,"channel_id":channel,"id":id,"result":"ok"}))
        }
        Mode::Notification => None,
        Mode::Batch => {
            call["id"] = json!("race");
            call = json!([call, {
                "jsonrpc":"2.0","method":"channels.system","params":{"action":"ping"},"id":91
            }]);
            Some(json!({
                "jsonrpc":"2.0","version":1,"channel_id":channel,"id":91,
                "result":{"action":"system","tag":"pong"}
            }))
        }
    };
    send(socket, call).await;
    if let Some(reply) = direct {
        assert_eq!(next(socket).await, reply);
    }
    if report {
        assert_eq!(
            next(socket).await,
            json!({
                "jsonrpc":"2.0","version":1,"method":"channels.conflict",
                "params":{
                    "channel_id":channel,
                    "data":{"channel_id":channel,"round":1,"error_code":2,"error_msg":"conflict"}
                }
            })
        );
    }
}
