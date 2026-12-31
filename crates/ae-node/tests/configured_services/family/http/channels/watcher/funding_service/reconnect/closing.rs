use super::*;
use ae_channels::{
    noise::connection::Connection,
    opening::reconnect::{self as transport, Transport},
    signing::abort::Code,
    unilateral::Kind as SoloKind,
};
use ae_node::channels::{
    client::HistoryQuery,
    update_service::{self as updates, Commands, Reply},
    update_session::Phase,
};

#[path = "closing/reopen.rs"]
pub(super) mod reopen;
#[path = "closing/reports.rs"]
pub(super) mod reports;

#[derive(Clone, Copy)]
pub(in super::super) enum Arrival {
    Accepted,
    Reopen(reopen::Scenario),
    Reports(reports::Policy),
    Ga {
        deferred: bool,
        error: bool,
        distinct: Option<bool>,
    },
    DuringSigning,
    DuringSigningMuted,
    AfterAbort,
    AfterAbortMuted,
    Stop,
    Replace,
    ReplaceEmpty,
    DirectFirst,
}
impl Arrival {
    pub(super) fn deferred(self) -> bool {
        matches!(
            self,
            Self::DuringSigning
                | Self::DuringSigningMuted
                | Self::DirectFirst
                | Self::Ga { deferred: true, .. }
        )
    }
    pub(super) fn info(self) -> bool {
        match self {
            Self::Reports(policy) => policy.info(),
            Self::Reopen(scenario) => scenario.info(),
            _ => true,
        }
    }
    fn muted(self) -> bool {
        matches!(self, Self::DuringSigningMuted | Self::AfterAbortMuted)
            || matches!(self, Self::Reopen(scenario) if scenario.muted())
    }
}

async fn run(arrival: Arrival) {
    super::super::run(super::super::Case::Reconnect(Case::AttachedSolo(
        Solo::Closing(arrival),
    )))
    .await;
}

#[tokio::test]
async fn restored_attached_closing_preserves_an_already_accepted_attachment() {
    run(Arrival::Accepted).await;
}
#[tokio::test]
async fn restored_attached_closing_accepts_calls_after_postponed_attachment() {
    run(Arrival::DuringSigning).await;
}
#[tokio::test]
async fn restored_attached_closing_postponed_attachment_with_update_muted() {
    run(Arrival::DuringSigningMuted).await;
}
#[tokio::test]
async fn restored_attached_closing_accepts_calls_before_transfer() {
    run(Arrival::AfterAbort).await;
}
#[tokio::test]
async fn restored_attached_closing_late_attachment_with_update_muted() {
    run(Arrival::AfterAbortMuted).await;
}
#[tokio::test]
async fn restored_attached_closing_stop_preserves_messages_without_dispatching_request() {
    run(Arrival::Stop).await;
}
#[tokio::test]
async fn restored_attached_closing_replacement_isolates_queued_messages_and_first_request() {
    run(Arrival::Replace).await;
}
#[tokio::test]
async fn restored_attached_closing_replacement_releases_empty_delayed_route() {
    run(Arrival::ReplaceEmpty).await;
}

#[tokio::test]
async fn restored_attached_closing_direct_first_discards_a_postponed_listener_request() {
    run(Arrival::DirectFirst).await;
}

pub(super) async fn configure(lease: &ae_node::channels::cache::Lease, arrival: Arrival) {
    let mut saved = lease.fetch(deadline()).await.unwrap();
    let mut policy = ae_channels::options::Cached::from_cache(&saved.options)
        .unwrap()
        .report;
    policy.flags.set("update", !arrival.muted()).unwrap();
    if !arrival.info() {
        policy.flags.set("info", false).unwrap();
        policy.flags.set("debug", true).unwrap();
    }
    if let Arrival::Reports(case) = arrival {
        policy.flags.set("debug", true).unwrap();
        policy.flags.set("error", case.error()).unwrap();
    }
    if let Arrival::Ga { error, .. } = arrival {
        policy.flags.set("error", error).unwrap();
        policy.flags.set("debug", true).unwrap();
    }
    policy.log_keep = 64;
    policy.write_cache(&mut saved.options).unwrap();
    lease
        .update_options_if_current(saved.state, saved.options, deadline())
        .await
        .unwrap();
}

async fn prepare(commands: &Commands, kind: SoloKind) {
    let reply = commands
        .unilateral(
            kind,
            Default::default(),
            ae_node::channels::updates::Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Prepared(_)));
}

pub(super) async fn start(
    handle: &node::Handle,
    running: &mut owner::Running,
    commands: &Commands,
) -> updates::Running {
    prepare(commands, SoloKind::CloseSolo).await;
    let session = connected(running).await;
    assert_eq!(session.pending_inputs(), 0);
    handle
        .resume_channel_updates(
            updates::Handoff {
                session: *session,
                reason: updates::Reason::Requested,
            },
            Default::default(),
        )
        .unwrap()
}

pub(super) async fn postponed(handle: &node::Handle, live: &mut updates::Running, expected: usize) {
    // No further blocks are mined during this wait. The only inputs in
    // flight are the expected attach calls or the transferred first frame.
    // Handoff can win select! before either, so inspect the retained inbox
    // until the same signing session holds the expected inputs.
    within(async {
        loop {
            live.handle
                .handoff(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let paused = live
                .finish(deadline())
                .await
                .unwrap()
                .into_handoff()
                .unwrap();
            assert!(matches!(paused.reason, updates::Reason::Requested));
            assert_eq!(paused.session.phase(), Phase::AwaitingSignature);
            assert!(!paused.session.peer_connected());
            let pending = paused.session.pending_inputs();
            assert!(pending <= expected);
            *live = handle
                .resume_channel_updates(paused, Default::default())
                .unwrap();
            if pending == expected {
                break;
            }
        }
    })
    .await;
}

async fn abort(commands: &Commands, tag: Tag) {
    assert!(matches!(
        commands
            .abort_signature(Some(tag), Code::Integer(42), deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Ok(Reply::Done)
    ));
}

pub(super) async fn cancel(commands: &Commands, client: &mut Receiver, tag: Tag) {
    abort(commands, tag).await;
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("aborted_update".into())
    );
}

pub(super) async fn enter(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    live: &updates::Running,
    client: &mut Receiver,
    raw: &[u8],
    arrival: Arrival,
) {
    // Close on chain independently while the actor still awaits a response.
    // Its subsequent abort must observe the new closing channel.
    let request = if arrival.info() {
        signing(client, Tag::CloseSolo).await
    } else {
        // With info disabled, signing is the first delivery. Do not skip
        // a stray fsm_up report while looking for this request.
        let next = client.recv(deadline()).await.unwrap();
        let Payload::Sign(req) = &next.message.info else {
            panic!("expected CloseSolo first, got {:?}", next.message)
        };
        assert_eq!(req.tag, Tag::CloseSolo);
        req.clone()
    };
    let tx = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    let signed = SignedTransaction::new(tx, vec![responder().sign(&bytes)]);
    admit(handle, Arc::new(signed)).await;
    mine(handle, Kind::Micro).await;
    assert_eq!(live.handle.status().phase, Phase::AwaitingSignature);
    if arrival.info() {
        cancel(&live.handle, client, Tag::CloseSolo).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("closing".into())
        );
    } else {
        abort(&live.handle, Tag::CloseSolo).await;
    }
    if !arrival.muted() {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Signed(raw.into())
        );
    }
}

async fn send_message(commands: &Commands, n: u8) {
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    let result = commands
        .message(
            None,
            Arc::from(payer().public_key().as_ref()),
            Arc::from([n]),
            until,
        )
        .unwrap()
        .wait(until)
        .await;
    assert!(
        matches!(result, Ok(Reply::Done)),
        "message {n} stalled: {result:?}"
    );
}

pub(super) async fn settle(commands: &Commands, client: &mut Receiver) {
    prepare(commands, SoloKind::Settle).await;
    // Read exactly the next event. A muted or repeated update must not
    // precede this signing request.
    assert!(
        matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Sign(req) if req.tag==Tag::Settle)
    );
}
pub(super) async fn paused(live: &updates::Running, client: &mut Receiver) {
    send_message(&live.handle, 10).await;
    assert_eq!(live.handle.status().phase, Phase::Closing);
    assert!(!live.handle.status().peer_connected);
    settle(&live.handle, client).await;
    send_message(&live.handle, 11).await;
    assert_eq!(live.handle.status().phase, Phase::AwaitingSignature);
}

pub(super) struct Direct {
    peer: Transport,
    local: Transport,
    first: ae_channels::noise::session::Received,
}
impl Direct {
    pub(super) fn attach(self, live: &updates::Running) -> (Transport, updates::Ticket) {
        let receipt = live
            .handle
            .attach_responder(self.local, self.first, deadline())
            .unwrap();
        (self.peer, receipt)
    }
}

pub(super) async fn direct(
    listener: Listener,
    admission: &Admission,
    budget: Budget,
    raw: &[u8],
) -> Direct {
    let binding = listener.binding();
    let peer = transport::connect(
        listener.local_addr(),
        binding,
        admission,
        budget,
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    peer.sender()
        .try_send(
            &codec::Message::ChannelReestablish(codec::Reestablish {
                chain_hash: &binding.chain,
                channel_id: &binding.channel,
                tx: raw,
            }),
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (local, first) = listener.wait(deadline()).await.unwrap();
    Direct { peer, local, first }
}

async fn second_request(
    live: &updates::Running,
    client: &mut Receiver,
    peer: &mut Connection,
    binding: Binding,
    raw: &[u8],
    barrier: &codec::Message<'_>,
) {
    prepare(&live.handle, SoloKind::Slash).await;
    assert!(
        matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Sign(req) if req.tag==Tag::Slash)
    );
    peer.send(
        &codec::Message::ChannelReestablish(codec::Reestablish {
            chain_hash: &binding.chain,
            channel_id: &binding.channel,
            tx: raw,
        }),
        deadline(),
    )
    .await
    .unwrap();
    peer.send(barrier, deadline()).await.unwrap();
    assert!(
        matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Message{info,..} if info.as_ref()==b"parked")
    );
    assert_eq!(live.handle.status().phase, Phase::AwaitingSignature);
    cancel(&live.handle, client, Tag::Slash).await;
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("channel_reestablished".into())
    );
    let ack = peer.receive(deadline()).await.unwrap();
    check_ack(ack.message().unwrap(), binding, raw);
}

async fn history(commands: &Commands, arrival: Arrival) {
    let query = HistoryQuery::new(
        64,
        None,
        Some(vec![
            "channel_reest_ack".into(),
            "channel_reestablish".into(),
            "update".into(),
        ]),
    )
    .unwrap();
    let Reply::History(history) = commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing closing history")
    };
    let entries: Vec<_> = history
        .entries()
        .iter()
        .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
        .collect();
    let mut expected = vec![("snd", "channel_reest_ack"), ("rcv", "channel_reestablish")];
    if !matches!(
        arrival,
        Arrival::Replace | Arrival::ReplaceEmpty | Arrival::DirectFirst | Arrival::Ga { .. }
    ) {
        expected.extend_from_within(..);
    }
    if !arrival.muted() {
        expected.push(("rpt", "update"));
    }
    assert_eq!(entries, expected);
}

fn check_ack(frame: codec::Message<'_>, binding: Binding, raw: &[u8]) {
    assert!(
        matches!(frame,codec::Message::ChannelReestablishAck(r) if r.chain_hash==binding.chain && r.channel_id==binding.channel && r.tx==raw)
    );
}
fn check_message(frame: codec::Message<'_>, binding: Binding, n: u8) {
    assert!(
        matches!(frame,codec::Message::Inband{channel_id,from,to,info}
        if channel_id==binding.channel && from==responder().public_key().as_ref() && to==payer().public_key().as_ref() && info==[n])
    );
}

pub(super) async fn finish(
    mut live: updates::Running,
    client: &mut Receiver,
    peer: &mut Connection,
    binding: Binding,
    raw: &[u8],
    arrival: Arrival,
    mut replacement: Option<Transport>,
) {
    let commands = &live.handle;
    if !matches!(arrival, Arrival::ReplaceEmpty | Arrival::DirectFirst) {
        for expected in [10, 11] {
            let frame = peer.receive(deadline()).await.unwrap();
            check_message(frame.message().unwrap(), binding, expected);
        }
    }
    if !matches!(arrival, Arrival::Stop) {
        let initiator = payer().public_key();
        let responder = responder().public_key();
        let barrier = codec::Message::Inband {
            channel_id: &binding.channel,
            from: initiator.as_ref(),
            to: responder.as_ref(),
            info: b"parked",
        };
        if replacement.is_none() {
            // A following peer message is a barrier for the held first frame.
            peer.send(&barrier, deadline()).await.unwrap();
            assert!(
                matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Message{info,..} if info.as_ref()==b"parked")
            );
            assert!(!live.handle.status().peer_connected);
            cancel(commands, client, Tag::Settle).await;
            if let Arrival::Ga {
                distinct: Some(distinct),
                error,
                ..
            } = arrival
            {
                Box::pin(failure(live, client, peer, binding, distinct, error)).await;
                return;
            }
        }
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("channel_reestablished".into())
        );
        if let Some(new) = &mut replacement {
            let ack = new.receive(deadline()).await.unwrap();
            check_ack(ack.message().unwrap(), binding, raw);
            // Prove both directions still use the direct replacement after
            // the delayed transfer, and no old request generated a second ACK.
            new.sender()
                .try_send(&barrier, deadline())
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Message{info,..} if info.as_ref()==b"parked")
            );
        } else {
            let ack = peer.receive(deadline()).await.unwrap();
            check_ack(ack.message().unwrap(), binding, raw);
        }
        if matches!(arrival, Arrival::Ga { .. }) {
            history(commands, arrival).await;
            assert_eq!(commands.status().phase, Phase::Closing);
            assert!(commands.status().peer_connected);
            live.stop();
        } else {
            send_message(commands, 12).await;
            assert_eq!(live.handle.status().phase, Phase::Closing);
            assert!(live.handle.status().peer_connected);
            if let Some(new) = &mut replacement {
                let frame = new.receive(deadline()).await.unwrap();
                check_message(frame.message().unwrap(), binding, 12);
            } else {
                let frame = peer.receive(deadline()).await.unwrap();
                check_message(frame.message().unwrap(), binding, 12);
                Box::pin(second_request(&live, client, peer, binding, raw, &barrier)).await;
            }
            settle(commands, client).await;
            cancel(commands, client, Tag::Settle).await;
            history(commands, arrival).await;
            live.stop();
        }
    }
    assert!(matches!(
        live.finish(deadline()).await,
        Err(updates::Error::Stopped)
    ));
    assert!(matches!(
        &client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(_)
    ));
    assert!(matches!(
        peer.receive(deadline()).await,
        Err(ae_channels::noise::connection::Error::Io(_))
    ));
    if let Some(mut new) = replacement {
        assert!(matches!(
            new.receive(deadline()).await,
            Err(ae_channels::opening::Error::Closed)
        ));
        new.shutdown().await;
    }
}

macro_rules! closing_ga {
    ($case:ident, $deferred:expr, $error:expr, $distinct:expr) => {
        #[tokio::test]
        async fn $case() {
            run(Arrival::Ga {
                deferred: $deferred,
                error: $error,
                distinct: $distinct,
            })
            .await;
        }
    };
}

closing_ga!(
    restored_attached_closing_ga_late_all_same,
    false,
    true,
    Some(false)
);
closing_ga!(
    restored_attached_closing_ga_late_all_distinct,
    false,
    true,
    Some(true)
);
closing_ga!(
    restored_attached_closing_ga_late_all_current,
    false,
    true,
    None
);
closing_ga!(
    restored_attached_closing_ga_late_muted_same,
    false,
    false,
    Some(false)
);
closing_ga!(
    restored_attached_closing_ga_late_muted_distinct,
    false,
    false,
    Some(true)
);
closing_ga!(
    restored_attached_closing_ga_late_muted_current,
    false,
    false,
    None
);
closing_ga!(
    restored_attached_closing_ga_deferred_all_same,
    true,
    true,
    Some(false)
);
closing_ga!(
    restored_attached_closing_ga_deferred_all_distinct,
    true,
    true,
    Some(true)
);
closing_ga!(
    restored_attached_closing_ga_deferred_all_current,
    true,
    true,
    None
);
closing_ga!(
    restored_attached_closing_ga_deferred_muted_same,
    true,
    false,
    Some(false)
);
closing_ga!(
    restored_attached_closing_ga_deferred_muted_distinct,
    true,
    false,
    Some(true)
);
closing_ga!(
    restored_attached_closing_ga_deferred_muted_current,
    true,
    false,
    None
);

// The two captured nested GA transactions differ only in the outer
// account. Bind their inner off-chain transaction to the live channel.
pub(super) fn candidate(binding: Binding, distinct: bool) -> Vec<u8> {
    let mut tx = hex::decode(concat!(
        "f8cf0b01c0b8caf8c85102a10100000000000000000000000000000000000000",
        "000000000000000000000000018203040385e8d4a51000821388843b9aca00b8",
        "90f88e0b01c0b889f8875102a101000000000000000000000000000000000000",
        "00000000000000000000000000018203040385e8d4a51000821388843b9aca00",
        "b84ff84d0b01c0b848f8463902a1060000000000000000000000000000000000",
        "00000000000000000000000000000902a0000000000000000000000000000000",
        "0000000000000000000000000000000007",
    ))
    .unwrap();
    const OUTER_ACCOUNT_END: usize = 44;
    assert_eq!(tx[OUTER_ACCOUNT_END], 1);
    if distinct {
        tx[OUTER_ACCOUNT_END] = 2;
    }
    assert_eq!(tx.len(), 209);
    let start = tx.len() - 66;
    assert_eq!(tx[start - 1], 6);
    assert_eq!(&tx[start..start + 31], &[0; 31]);
    assert_eq!(tx[start + 31], 9);
    tx[start..start + 32].copy_from_slice(&binding.channel);
    tx
}
async fn failure(
    mut live: updates::Running,
    client: &mut Receiver,
    peer: &mut Connection,
    binding: Binding,
    distinct: bool,
    error: bool,
) {
    use ae_node::channels::client::{Event, ExitReason, HistoryValue};
    let reason = if distinct {
        "not_latest_state"
    } else {
        "not_mutually_signed"
    };
    let report = if error {
        let msg = client.recv(deadline()).await.unwrap();
        assert_eq!(msg.message.channel, Some(binding.channel));
        assert_eq!(msg.message.tag, "error");
        assert_eq!(msg.message.info, Payload::Info(reason.into()));
        Some(msg)
    } else {
        None
    };
    let frame = peer.receive(deadline()).await.unwrap();
    let mut expected = vec![0x61];
    expected.extend(binding.channel);
    expected.extend((reason.len() as u16).to_be_bytes());
    expected.extend(reason.as_bytes());
    assert_eq!(frame.bytes(), expected);
    assert!(matches!(
        live.finish(deadline()).await,
        Err(updates::Error::ProtocolError)
    ));
    let died = client.recv(deadline()).await.unwrap();
    assert_eq!(died.message.channel, Some(binding.channel));
    assert_eq!(died.message.tag, "info");
    assert_eq!(
        died.message.info,
        Payload::Died(ExitReason::Error(reason.into()))
    );
    let debug = client.recv(deadline()).await.unwrap();
    assert_eq!(debug.message.channel, Some(binding.channel));
    assert_eq!(debug.message.tag, "debug");
    let Payload::Log(history) = &debug.message.info else {
        panic!("missing debug history")
    };
    let rows: Vec<_> = history
        .iter()
        .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
        .collect();
    if let Some(report) = report {
        assert_eq!(rows[0], ("rpt", "error"));
        assert_eq!(history[0].entry.value.as_report(), Some(&report.message));
    }
    assert_eq!(
        rows.iter().filter(|&&r| r == ("rpt", "error")).count(),
        usize::from(error)
    );
    let close = usize::from(error);
    assert_eq!(rows[close], ("evt", "close"));
    assert!(
        matches!(history[close].entry.value.as_ref(), HistoryValue::Event(Event::CloseError(r)) if r==reason)
    );
    assert!(!rows.iter().any(|&(_, tag)| matches!(
        tag,
        "channel_reestablish" | "channel_reest_ack" | "generic_error"
    )));
    assert!(matches!(
        peer.receive(deadline()).await,
        Err(ae_channels::noise::connection::Error::Io(_))
    ));
}
