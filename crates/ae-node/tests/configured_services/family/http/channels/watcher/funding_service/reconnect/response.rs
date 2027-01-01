use super::*;
use ae_channels::{
    adjustment::Kind as Change, opening::reconnect::Transport, signing::abort::Code,
};
use ae_node::channels::{
    update_service as service,
    update_session::{Phase, Session},
};

#[tokio::test]
async fn restored_responder_replays_postponed_proposals_after_client_abort() {
    for kind in [
        Queued::Update,
        Queued::Adjustment(Change::Deposit),
        Queued::Adjustment(Change::Withdraw),
    ] {
        for pair in [(Queued::Shutdown, kind), (kind, Queued::Shutdown)] {
            super::super::run(super::super::Case::Reconnect(Case::Response(
                pair.0,
                pair.1,
                Decision::Abort,
            )))
            .await;
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Decision {
    Abort,
    SignFirst(&'static [&'static str]),
    SignSecond,
}

impl Decision {
    pub(super) fn enabled(self, tag: &str) -> bool {
        !matches!(self, Self::SignFirst(muted) if muted.contains(&tag))
    }
}

#[tokio::test]
async fn restored_responder_signs_postponed_proposals_after_aborting_shutdown() {
    for kind in [
        Queued::Update,
        Queued::Adjustment(Change::Deposit),
        Queued::Adjustment(Change::Withdraw),
    ] {
        super::super::run(super::super::Case::Reconnect(Case::Response(
            Queued::Shutdown,
            kind,
            Decision::SignSecond,
        )))
        .await;
    }
}

#[tokio::test]
async fn restored_responder_rejects_stale_shutdown_after_signing_update() {
    sign_first(Queued::Update, &[]).await;
}

#[tokio::test]
async fn restored_responder_stops_on_postponed_shutdown_after_signing_adjustment() {
    for change in [Change::Deposit, Change::Withdraw] {
        sign_first(Queued::Adjustment(change), &[]).await;
    }
}

#[tokio::test]
async fn restored_responder_muting_reports_preserves_signed_replies_cache_and_exit() {
    for muted in [
        &["info"][..],
        &["update"],
        &["conflict"],
        &["on_chain_tx"],
        &["message"],
        &["debug"],
        &["info", "update", "conflict", "on_chain_tx", "message"],
        &[
            "info",
            "update",
            "conflict",
            "on_chain_tx",
            "message",
            "debug",
        ],
    ] {
        for first in [
            Queued::Update,
            Queued::Adjustment(Change::Deposit),
            Queued::Adjustment(Change::Withdraw),
        ] {
            sign_first(first, muted).await;
        }
    }
}

async fn sign_first(first: Queued, muted: &'static [&'static str]) {
    super::super::run(super::super::Case::Reconnect(Case::Response(
        first,
        Queued::Shutdown,
        Decision::SignFirst(muted),
    )))
    .await;
}

async fn finish_first(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    client: &mut Receiver,
    mut peer: Transport,
    first: &PeerProposal,
    saved: service::Handoff,
    decision: Decision,
) -> Vec<u8> {
    use ae_node::channels::client::{self, Event, ExitReason, HistoryValue};
    let before = saved.session.state().serialize(Default::default()).unwrap();
    let signed = sign(saved.session.request().unwrap(), network, true);
    let mut live = handle
        .resume_channel_updates(saved, Default::default())
        .unwrap();
    let channel = peer.binding().channel;
    let (notice, tag) = first.kind.tags();
    acknowledge(&live, &mut peer, first.kind, &signed).await;
    let raw = signed.encode();
    let mut expected = vec![
        ("rpt", "update"),
        ("rcv", notice),
        ("rpt", "info"),
        ("req", "sign"),
        ("rcv", "inband_msg"),
        ("rpt", "message"),
        ("rcv", "signed"),
    ];
    let rejection = codec::Message::ShutdownError(codec::Rejected {
        channel_id: &channel,
        round: 2.into(),
        error_code: 1.into(),
    });
    let conflict = Payload::Conflict {
        channel,
        round: 2.into(),
        code: 1,
    };
    let (reason, stored) = match first.kind {
        Queued::Update => {
            // The close amounts were computed before the acknowledged transfer.
            if decision.enabled("update") {
                assert_eq!(update_service::update(client, 2).await, raw);
            }
            if decision.enabled("conflict") {
                let report = client.recv(deadline()).await.unwrap().message;
                assert_eq!(report.tag, "conflict");
                assert_eq!(report.channel, Some(channel));
                assert_eq!(report.info, conflict);
            }
            assert_eq!(
                peer.receive(deadline()).await.unwrap().message().unwrap(),
                rejection
            );
            update_service::open(&live.handle, 2).await;
            let saved = paused(&mut live).await;
            assert_eq!(saved.session.pending_inputs(), 0);
            assert!(saved.session.request().is_none());
            assert_eq!(
                saved.session.state().latest_signed().unwrap(),
                (2.into(), &signed)
            );
            let state = saved.session.state().serialize(Default::default()).unwrap();
            assert_ne!(state, before);
            assert_eq!(
                saved
                    .session
                    .cache()
                    .fetch(deadline())
                    .await
                    .unwrap()
                    .state
                    .serialize(Default::default())
                    .unwrap(),
                state
            );
            live = handle
                .resume_channel_updates(saved, Default::default())
                .unwrap();
            peer.shutdown().await;
            assert!(matches!(
                live.finish(deadline()).await,
                Err(service::Error::PeerClosed)
            ));
            expected.extend([
                ("snd", "update_ack"),
                ("rpt", "update"),
                ("rpt", "conflict"),
                ("snd", "shutdown_error"),
                ("rcv", "disconnect"),
            ]);
            ("disconnect", state)
        }
        Queued::Adjustment(change) => {
            // Shutdown is replayed while waiting for depth, before either lock.
            if decision.enabled("on_chain_tx") {
                onchain(client, notice, &signed).await;
            }
            assert!(matches!(
                live.finish(deadline()).await,
                Err(service::Error::ProtocolError)
            ));
            assert!(matches!(
                peer.receive(deadline()).await,
                Err(opening::Error::Closed)
            ));
            peer.shutdown().await;
            let sent = match change {
                Change::Deposit => "deposit_signed",
                Change::Withdraw => "withdraw_signed",
            };
            expected.extend([("snd", sent), ("rpt", "on_chain_tx")]);
            ("protocol_error", before)
        }
        Queued::Shutdown => unreachable!(),
    };
    if decision.enabled("info") {
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.tag, "info");
        assert_eq!(died.info, Payload::Died(ExitReason::Atom(reason.into())));
    }
    if !decision.enabled("debug") {
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        return stored;
    }
    let snapshot = client.recv(deadline()).await.unwrap().message;
    assert_eq!(snapshot.channel, Some(channel));
    assert_eq!(snapshot.tag, "debug");
    let Payload::Log(rows) = &snapshot.info else {
        panic!("missing terminal history")
    };
    expected.push(("evt", "close"));
    let actual: Vec<_> = rows
        .iter()
        .rev()
        .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
        .collect();
    let ack = actual
        .iter()
        .position(|row| *row == ("snd", "channel_reest_ack"))
        .expect("missing reestablishment acknowledgement");
    let mut start = ack + 1;
    if decision.enabled("info") {
        assert_eq!(actual[start], ("rpt", "info"));
        start += 1;
    }
    expected.retain(|(op, tag)| *op != "rpt" || decision.enabled(tag));
    assert_eq!(&actual[start..], expected);
    // A muted report changes the offsets of later entries, never the peer traffic.
    let entry = |op: &str, tag: &str| {
        let index = actual[start..]
            .iter()
            .position(|row| *row == (op, tag))
            .unwrap();
        rows[rows.len() - 1 - start - index].entry.value.as_ref()
    };
    let HistoryValue::Peer(proposal) = entry("rcv", notice) else {
        panic!("missing peer proposal")
    };
    assert_eq!(proposal.message().unwrap(), first.frame(&channel));
    let HistoryValue::Signature {
        tag: actual,
        transaction,
    } = entry("rcv", "signed")
    else {
        panic!("missing client reply")
    };
    assert_eq!(*actual, tag);
    assert_eq!(transaction.as_ref(), raw);
    let reply = match first.kind {
        Queued::Update => "update_ack",
        Queued::Adjustment(Change::Deposit) => "deposit_signed",
        Queued::Adjustment(Change::Withdraw) => "withdraw_signed",
        Queued::Shutdown => unreachable!(),
    };
    let HistoryValue::Peer(frame) = entry("snd", reply) else {
        panic!("missing signed peer reply")
    };
    check_ack(frame.message().unwrap(), first.kind, &channel, &raw);
    if matches!(first.kind, Queued::Update) {
        if decision.enabled("conflict") {
            assert_eq!(entry("rpt", "conflict").as_report().unwrap().info, conflict);
        }
        let HistoryValue::Peer(error) = entry("snd", "shutdown_error") else {
            panic!("missing shutdown rejection")
        };
        assert_eq!(error.message().unwrap(), rejection);
    }
    assert_eq!(
        entry("evt", "close"),
        &HistoryValue::Event(Event::CloseAtom(reason.into()))
    );
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    stored
}

async fn onchain(
    client: &mut Receiver,
    expected: &str,
    signed: &ae_execution::channels::state::Signed,
) {
    let message = client.recv(deadline()).await.unwrap().message;
    assert!(
        matches!(&message.info, Payload::OnChain {transaction,info,..} if transaction.as_ref()==signed.encode() && info==expected),
        "{message:?}"
    );
}

async fn acknowledge(
    live: &service::Running,
    peer: &mut Transport,
    kind: Queued,
    signed: &ae_execution::channels::state::Signed,
) {
    let tag = kind.tags().1;
    live.handle
        .submit_signature(tag, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let frame = peer.receive(deadline()).await.unwrap();
    check_ack(
        frame.message().unwrap(),
        kind,
        &peer.binding().channel,
        &signed.encode(),
    );
}

fn check_ack(message: codec::Message<'_>, kind: Queued, channel: &[u8; 32], raw: &[u8]) {
    let ack = codec::Signed {
        channel_id: channel,
        block_hash: &[0; 32],
        tx: raw,
    };
    match kind {
        Queued::Update => assert_eq!(
            message,
            codec::Message::UpdateAck(codec::Data {
                channel_id: channel,
                data: raw
            })
        ),
        Queued::Adjustment(Change::Deposit) => {
            assert_eq!(message, codec::Message::DepositSigned(ack))
        }
        Queued::Adjustment(Change::Withdraw) => {
            assert_eq!(message, codec::Message::WithdrawSigned(ack))
        }
        Queued::Shutdown => unreachable!(),
    }
}

async fn complete(
    handle: &node::Handle,
    live: &mut service::Running,
    client: &mut Receiver,
    peer: &mut Transport,
    kind: Queued,
    signed: ae_execution::channels::state::Signed,
) -> service::Handoff {
    let channel = peer.binding().channel;
    let (notice, _) = kind.tags();
    acknowledge(live, peer, kind, &signed).await;
    let raw = signed.encode();
    if let Queued::Adjustment(change) = kind {
        onchain(client, notice, &signed).await;
        assert_eq!(live.handle.status().round, 1.into());
        // The proposing peer publishes the co-signed transaction.
        admit(handle, Arc::new(signed.clone())).await;
        mine(handle, Kind::Micro).await;
        onchain(client, "channel_changed", &signed).await;
        mine(handle, Kind::Key).await;
        let locked = format!("{}_locked", change.name());
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(format!("own_{locked}"))
        );
        let hash = signed.hash();
        let data = codec::Data {
            channel_id: &channel,
            data: &hash.0,
        };
        let lock = match change {
            Change::Deposit => codec::Message::DepositLocked(data),
            Change::Withdraw => codec::Message::WithdrawLocked(data),
        };
        assert_eq!(
            peer.receive(deadline()).await.unwrap().message().unwrap(),
            lock
        );
        assert_eq!(live.handle.status().round, 1.into());
        initial_funding::send(&peer.sender(), &lock).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(locked)
        );
    }
    assert_eq!(update_service::update(client, 2).await, raw);
    update_service::open(&live.handle, 2).await;
    let saved = paused(live).await;
    assert_eq!(
        saved.session.state().latest_signed().unwrap(),
        (2.into(), &signed)
    );
    saved
}

async fn paused(live: &mut service::Running) -> service::Handoff {
    live.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let saved = live
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(saved.reason, service::Reason::Requested));
    assert!(saved.session.peer_connected());
    saved
}

async fn expect_request(client: &mut Receiver, proposal: &PeerProposal, decision: Decision) {
    let (info, tag) = proposal.kind.tags();
    if decision.enabled("info") {
        let notice = client.recv(deadline()).await.unwrap().message;
        assert_eq!(notice.tag, "info");
        assert_eq!(notice.info, Payload::Info(info.into()));
    }
    let sign = client.recv(deadline()).await.unwrap().message;
    assert_eq!(sign.tag, tag.name());
    let Payload::Sign(req) = &sign.info else {
        panic!("missing signature request")
    };
    assert_eq!(req.tag, tag);
    assert_eq!(req.signed_bytes(), proposal.tx);
    assert_eq!(req.updates(), proposal.updates);
    assert_eq!(req.block_hash(), &[0; 32]);
}

async fn abort(live: &service::Running, client: &mut Receiver, peer: &mut Transport, kind: Queued) {
    let result = live
        .handle
        .abort_signature(Some(kind.tags().1), Code::Integer(42), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(result, service::Reply::Done));
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("aborted_update".into())
    );
    let channel = peer.binding().channel;
    let reason = codec::Rejected {
        channel_id: &channel,
        round: 1.into(),
        error_code: 42.into(),
    };
    let expected = match kind {
        Queued::Shutdown => codec::Message::ShutdownError(reason),
        Queued::Update => codec::Message::UpdateError(reason),
        Queued::Adjustment(Change::Deposit) => codec::Message::DepositError(reason),
        Queued::Adjustment(Change::Withdraw) => codec::Message::WithdrawError(reason),
    };
    let frame = peer.receive(deadline()).await.unwrap();
    assert_eq!(frame.message().unwrap(), expected);
}

pub(super) async fn exercise(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    session: Box<Session>,
    client: &mut Receiver,
    mut peer: Transport,
    [first, second]: [PeerProposal; 2],
    decision: Decision,
) -> Vec<u8> {
    let before = session.state();
    let start = service::Handoff {
        session: *session,
        reason: service::Reason::Requested,
    };
    let mut live = handle
        .resume_channel_updates(start, Default::default())
        .unwrap();
    let channel = peer.binding().channel;
    let sender = peer.sender();
    initial_funding::send(&sender, &first.frame(&channel)).await;
    expect_request(client, &first, decision).await;
    initial_funding::send(&sender, &second.frame(&channel)).await;
    // The later message is a barrier on the same ordered connection.
    let from = payer().public_key().0;
    let to = responder().public_key().0;
    initial_funding::send(
        &sender,
        &codec::Message::Inband {
            channel_id: &channel,
            from: &from,
            to: &to,
            info: b"next",
        },
    )
    .await;
    if decision.enabled("message") {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Message {
                from: from.as_slice().into(),
                to: to.as_slice().into(),
                info: b"next".as_slice().into()
            }
        );
    } else {
        // With delivery disabled, the receive entry is the same ordered barrier.
        within(async {
            loop {
                let query = ae_node::channels::client::HistoryQuery::new(
                    0,
                    Some(vec!["rcv".into()]),
                    Some(vec!["inband_msg".into()]),
                )
                .unwrap();
                let service::Reply::History(rows) = live
                    .handle
                    .history(query, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap()
                else {
                    panic!("missing history")
                };
                if let [row] = rows.entries() {
                    let ae_node::channels::client::HistoryValue::Peer(frame) =
                        row.entry.value.as_ref()
                    else {
                        panic!("expected in-band receipt")
                    };
                    assert!(matches!(
                        frame.message().unwrap(),
                        codec::Message::Inband { info: b"next", .. }
                    ));
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    drop(sender);
    let saved = paused(&mut live).await;
    assert_eq!(saved.session.phase(), Phase::AwaitingSignature);
    assert_eq!(saved.session.pending_inputs(), 1);
    let request = saved.session.request().unwrap().clone();
    assert_eq!(request.signed_bytes(), first.tx);
    if matches!(decision, Decision::SignFirst(_)) {
        return finish_first(handle, network, client, peer, &first, saved, decision).await;
    }
    live = handle
        .resume_channel_updates(saved, Default::default())
        .unwrap();
    abort(&live, client, &mut peer, first.kind).await;
    expect_request(client, &second, decision).await;
    let saved = match decision {
        Decision::SignFirst(_) => unreachable!(),
        Decision::Abort => {
            abort(&live, client, &mut peer, second.kind).await;
            let saved = paused(&mut live).await;
            assert_eq!(
                saved.session.state().serialize(Default::default()).unwrap(),
                before.serialize(Default::default()).unwrap()
            );
            saved
        }
        Decision::SignSecond => {
            let next = paused(&mut live).await;
            assert_eq!(next.session.pending_inputs(), 0);
            let request = next.session.request().unwrap();
            assert_eq!(request.signed_bytes(), second.tx);
            let signed = sign(request, network, true);
            live = handle
                .resume_channel_updates(next, Default::default())
                .unwrap();
            let saved = complete(handle, &mut live, client, &mut peer, second.kind, signed).await;
            let from = payer().public_key();
            let to = responder().public_key();
            let a = before.balance(from).unwrap().unwrap();
            let b = before.balance(to).unwrap().unwrap();
            let (a, b) = match second.kind {
                Queued::Update => (a.checked_sub(&3.into()).unwrap(), b.add(&3.into())),
                Queued::Adjustment(Change::Deposit) => (a.add(&3.into()), b),
                Queued::Adjustment(Change::Withdraw) => (a.checked_sub(&3.into()).unwrap(), b),
                Queued::Shutdown => unreachable!(),
            };
            assert_eq!(saved.session.state().balance(from).unwrap(), Some(a));
            assert_eq!(saved.session.state().balance(to).unwrap(), Some(b));
            saved
        }
    };
    let stored = saved.session.state().serialize(Default::default()).unwrap();
    assert_eq!(saved.session.phase(), Phase::Open);
    assert_eq!(saved.session.pending_inputs(), 0);
    assert!(saved.session.request().is_none());
    assert_eq!(
        saved
            .session
            .cache()
            .fetch(deadline())
            .await
            .unwrap()
            .state
            .serialize(Default::default())
            .unwrap(),
        stored
    );
    saved.session.shutdown().await;
    peer.shutdown().await;
    stored
}
