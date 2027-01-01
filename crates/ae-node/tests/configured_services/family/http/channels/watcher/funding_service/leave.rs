use super::*;
use ae_channels::codec;
use ae_node::channels::{
    client::{self, ExitReason, HistoryValue},
    funding::Event,
    funding_service::Established,
    update_service as service,
    update_session::{Phase, Session, Stop},
    updates::Block,
};
#[cfg(feature = "test-support")]
#[derive(Clone, Copy)]
pub(super) enum Pressure {
    Peer,
    Mailbox,
    Bytes,
}
#[derive(Clone, Copy)]
pub(super) enum Case {
    Pair(bool),
    UnreadPair(bool),
    UnreadResponder,
    Simultaneous,
    WrongAck(bool),
    #[cfg(feature = "test-support")]
    Blocked {
        ack: bool,
        report_error: bool,
        pressure: Pressure,
    },
    PostponeCommands,
    SoloClose,
    KeepResponder,
    HistoryCapacity(usize),
    TerminalCapacity,
    TerminalDelivery,
    Timeout,
    AfterUpdate,
}
async fn peer(s: &mut Session) -> ae_channels::noise::session::Received {
    loop {
        if let Event::Peer(frame) = s.next_event(deadline()).await.unwrap() {
            return frame;
        }
    }
}
async fn report(c: &mut Receiver, expected: &[u8], notice: bool) {
    let m = c.recv(deadline()).await.unwrap();
    assert_eq!(m.message.tag, "leave");
    assert!(matches!(&m.message.info, Payload::Signed(raw) if raw.as_ref() == expected));
    assert_eq!(
        m.message.notice.as_deref(),
        notice.then_some("keep_running")
    );
}
async fn stopped(s: &mut service::Running, round: u64) -> Hash256 {
    let service::Outcome::Stopped(state) = s.finish(deadline()).await.unwrap() else {
        panic!("normal leave")
    };
    assert_eq!(state.reason, Stop::Leave);
    assert_eq!(state.round, round.into());
    state.state_hash
}
async fn terminal(
    receiver: &mut Receiver,
    funding: &[client::Logged],
    channel: [u8; 32],
    close: client::Event,
    expected: &[(&str, &str)],
) {
    let reason = match &close {
        client::Event::CloseError(reason) => ExitReason::Error(reason.clone()),
        _ => ExitReason::Atom("normal".into()),
    };
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Died(reason)
    );
    let log = receiver.recv(deadline()).await.unwrap();
    let Payload::Log(entries) = &log.message.info else {
        panic!("terminal debug history")
    };
    // terminate/3 snapshots the newest-first window before reporting died.
    let rows: Vec<_> = entries
        .iter()
        .take(expected.len())
        .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
        .collect();
    assert_eq!(rows, expected);
    // Funding deliberately reports a failed signature before both peers
    // complete creation. Preserve that entire prior window verbatim.
    assert!(entries.ends_with(funding));
    assert!(
        entries[expected.len()..entries.len() - funding.len()]
            .iter()
            .all(|l| {
                !matches!(
                    l.entry.tag.as_str(),
                    "leave" | "leave_ack" | "error" | "close"
                )
            })
    );
    let mut closed = 0;
    for item in &entries[..expected.len()] {
        match item.entry.value.as_ref() {
            HistoryValue::Event(event) => {
                assert_eq!(event, &close);
                closed += 1;
            }
            HistoryValue::Peer(peer) => {
                let message = peer.message().unwrap();
                assert_eq!(message.name(), item.entry.tag);
                assert!(matches!(message,
                    codec::Message::Leave { channel_id } | codec::Message::LeaveAck { channel_id }
                        if channel_id == channel));
            }
            HistoryValue::Report(report) => assert_eq!(item.entry.tag, report.tag),
            _ => panic!("unexpected leave history value"),
        }
    }
    assert_eq!(closed, 1);
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

async fn retained_history(handle: &service::Handle, channel: [u8; 32]) {
    let query = client::HistoryQuery::new(
        8,
        Some(vec!["snd".into(), "rcv".into()]),
        Some(vec!["leave".into(), "leave_ack".into()]),
    )
    .unwrap();
    let service::Reply::History(history) = handle
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("leave history")
    };
    let [row] = history.entries() else {
        panic!("only the accepted peer leave is retained")
    };
    let HistoryValue::Peer(peer) = row.entry.value.as_ref() else {
        panic!("peer leave")
    };
    assert!(
        matches!(peer.message().unwrap(), codec::Message::Leave { channel_id } if channel_id == channel)
    );
    let json: serde_json::Value = serde_json::from_slice(&history.json(4096).unwrap()).unwrap();
    assert_eq!(json[0]["type"], "receive");
    assert_eq!(json[0]["tag"], "leave");
}

pub(super) async fn fill_history(reports: &mut client::Session, receiver: &mut Receiver) {
    // Rotate away the funding window, then fill the older list with 16
    // large reports. A keep change can release it on the next insertion.
    reports.change_log_keep(1).unwrap();
    for n in 0..2 {
        let payload = Payload::Info(n.to_string());
        assert!(
            reports
                .report("info", payload.clone(), None, deadline())
                .await
                .unwrap()
        );
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            payload
        );
    }
    reports.change_log_keep(17).unwrap();
    for n in 0..16 {
        let text = format!("{n:02}{}", "x".repeat((1 << 20) - 1026));
        assert!(
            reports
                .report("info", Payload::Info(text), None, deadline())
                .await
                .unwrap()
        );
        drop(receiver.recv(deadline()).await.unwrap());
    }
    for n in 0..16 {
        // Each report costs 260 bytes plus its content. Leave less space
        // than one logical peer message and drain every mailbox receipt.
        let info = if n < 9 {
            "x".repeat(1024)
        } else {
            n.to_string()
        };
        match reports
            .report("info", Payload::Info(info), None, deadline())
            .await
        {
            Ok(true) => drop(receiver.recv(deadline()).await.unwrap()),
            Err(client::Error::Capacity) => return,
            other => panic!("unexpected report reservation {other:?}"),
        }
    }
    panic!("expected history pressure");
}

pub(super) async fn terminal_history(
    reports: &mut client::Session,
    receiver: &mut Receiver,
    remaining: usize,
) -> Vec<client::Logged> {
    // Two one-byte reports replace the funding window. Fill the rest
    // exactly, without keeping any of the mailbox permits.
    reports.change_log_keep(1).unwrap();
    let mut bytes = (16 << 20) - remaining;
    for n in 0..18 {
        if n == 2 {
            reports.change_log_keep(64).unwrap();
        }
        let weight = if n < 2 { 261 } else { bytes / (18 - n) };
        let info = Payload::Info(char::from(b'A' + n as u8).to_string().repeat(weight - 260));
        assert!(
            reports
                .report("info", info, None, deadline())
                .await
                .unwrap()
        );
        drop(receiver.recv(deadline()).await.unwrap());
        bytes -= weight;
    }
    assert_eq!(bytes, 0);
    // Capture the fifteen newest reports. The oldest large row and the
    // two short markers can be evicted to make room for later events.
    let history = reports.history(64, None, None);
    assert_eq!(history.len(), 18);
    history.into_iter().take(15).cloned().collect()
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    mut a: Established,
    mut b: Established,
    (mut ac, mut bc): (Receiver, Receiver),
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    #[cfg(feature = "test-support")]
    if let Case::Blocked {
        ack,
        report_error,
        pressure,
    } = case
    {
        return boxed_case(|| {
            blocked::check(
                handle,
                gate.unwrap(),
                (a, b),
                ac,
                ack,
                report_error,
                pressure,
            )
        })
        .await;
    }
    if let Case::UnreadResponder = case {
        return boxed_case(|| unread::keep_open(handle, a, b, bc)).await;
    }
    let unread = matches!(case, Case::UnreadPair(_));
    let case = if let Case::UnreadPair(caller) = case {
        unread::fill(&mut a.reports).await;
        unread::fill(&mut b.reports).await;
        Case::Pair(caller)
    } else {
        case
    };
    let prior = |session: &client::Session| {
        session
            .history(if unread { 128 } else { 64 }, None, None)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>()
    };
    let mut initiator = prior(&a.reports);
    let mut responder = prior(&b.reports);
    let channel = a.channel.id();
    let initial = a.channel.negotiation().ledger_snapshot();
    let signed = initial.latest_signed().unwrap().1.encode();
    let from_a = a.channel.sender().unwrap().clone();
    let from_b = b.channel.sender().unwrap().clone();
    let a_called = !matches!(case, Case::Pair(false) | Case::TerminalDelivery);
    if matches!(case, Case::TerminalCapacity | Case::TerminalDelivery) {
        // The second case fits the frame(s), signed report and close
        // exactly. Died and the debug snapshot must still be deliverable.
        let available = |called: bool, notice: bool| {
            if matches!(case, Case::TerminalCapacity) {
                return 0;
            }
            let frames = (256 + 64 + 32) * (1 + usize::from(called));
            let report =
                256 + "leave".len() + signed.len() + if notice { "keep_running".len() } else { 0 };
            frames + report + 256 + "leave".len()
        };
        initiator = terminal_history(&mut a.reports, &mut ac, available(a_called, false)).await;
        responder =
            terminal_history(&mut b.reports, &mut bc, available(!a_called, !a_called)).await;
        if matches!(case, Case::TerminalDelivery) {
            // The frame(s), leave report and close exactly fit, so the
            // terminal snapshot must retain both short markers as well.
            initiator = prior(&a.reports);
            responder = prior(&b.reports);
            assert_eq!((initiator.len(), responder.len()), (18, 18));
        }
    }
    if matches!(
        case,
        Case::Pair(_) | Case::AfterUpdate | Case::TerminalCapacity | Case::TerminalDelivery
    ) {
        let config = if unread {
            unread::config()
        } else {
            service::Config::default()
        };
        let mut a = handle.start_channel_updates(a, config.clone()).unwrap();
        let mut b = handle.start_channel_updates(b, config).unwrap();
        let (raw, round) = if matches!(case, Case::AfterUpdate) {
            a.handle
                .update(
                    update_service::transfer(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                )
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let r = signing(&mut ac, Tag::Update).await;
            let mut leave = a.handle.leave(deadline()).unwrap();
            assert!(matches!(
                leave.wait(Instant::now() + Duration::from_millis(10)).await,
                Err(service::CommandError::Timeout)
            ));
            a.handle
                .submit_signature(Tag::Update, sign(&r, network, false), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let r = signing(&mut bc, Tag::UpdateAck).await;
            let signed = sign(&r, network, true);
            b.handle
                .submit_signature(Tag::UpdateAck, signed.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            assert_eq!(update_service::update(&mut ac, 2).await, signed.encode());
            assert_eq!(update_service::update(&mut bc, 2).await, signed.encode());
            leave.wait(deadline()).await.unwrap();
            (signed.encode(), 2)
        } else {
            let h = if a_called { &a.handle } else { &b.handle };
            h.leave(deadline()).unwrap().wait(deadline()).await.unwrap();
            (signed, 1)
        };
        // Keep leave queued during shutdown so its cost counts alongside
        // the final died message and the snapshot of the pre-died history.
        if unread {
            use ae_channels::noise::Role;
            // Capture retirement independently of the leave command ticket.
            // A slow baseline can finish after we drain, before asserting order.
            let until = Instant::now() + Duration::from_secs(2);
            let (left, right) = tokio::join!(a.finish(until), b.finish(until));
            let closed = (!from_a.is_running(), !from_b.is_running());
            let removed = [Role::Initiator, Role::Responder]
                .map(|role| handle.channel_by_role(channel, role).unwrap().is_none());
            let finished = (left.is_ok(), right.is_ok());
            unread::drain(&mut ac, channel).await;
            unread::drain(&mut bc, channel).await;
            for (owner, result) in [(&mut a, left), (&mut b, right)] {
                let outcome = match result {
                    Err(service::Error::Timeout) => owner.finish(deadline()).await.unwrap(),
                    other => other.unwrap(),
                };
                let service::Outcome::Stopped(state) = outcome else {
                    panic!("expected terminal leave")
                };
                assert_eq!(state.reason, Stop::Leave);
                assert_eq!(state.channel, channel);
                assert_eq!(state.round, round.into());
                assert_eq!(state.state_hash, initial.hash());
            }
            assert_eq!(
                (closed, removed, finished),
                ((true, true), [true, true], (true, true)),
                "before either client drained"
            );
        } else {
            assert_eq!(stopped(&mut a, round).await, stopped(&mut b, round).await);
        }
        report(&mut ac, &raw, false).await;
        report(&mut bc, &raw, !a_called).await;
        for (receiver, called, funding) in [
            (&mut ac, a_called, &initiator),
            (&mut bc, !a_called, &responder),
        ] {
            let expected: &[(&str, &str)] = if called {
                &[
                    ("evt", "close"),
                    ("rpt", "leave"),
                    ("rcv", "leave_ack"),
                    ("snd", "leave"),
                ]
            } else {
                &[("evt", "close"), ("rpt", "leave"), ("rcv", "leave")]
            };
            terminal(
                receiver,
                funding,
                channel,
                client::Event::CloseAtom("leave".into()),
                expected,
            )
            .await;
        }
        return;
    }
    if matches!(case, Case::KeepResponder | Case::HistoryCapacity(_)) {
        let retained = if let Case::HistoryCapacity(room) = case {
            Some(terminal_history(&mut b.reports, &mut bc, room).await)
        } else {
            None
        };
        // A chain notice may update this option without changing the signed ledger.
        b.reports.last_change(Some([77; 32]));
        let mut a = a.updates(handle, Default::default()).unwrap();
        let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
        if matches!(case, Case::KeepResponder) {
            for id in [channel, [255; 32]] {
                from_a
                    .post(&codec::Message::LeaveAck { channel_id: &id }, deadline())
                    .unwrap();
            }
        }
        from_a
            .post(
                &codec::Message::Leave {
                    channel_id: &[255; 32],
                },
                deadline(),
            )
            .unwrap();
        assert!(
            bc.recv(Instant::now() + Duration::from_millis(10))
                .await
                .is_err()
        );
        from_a
            .post(
                &codec::Message::Leave {
                    channel_id: &channel,
                },
                deadline(),
            )
            .unwrap();
        assert!(
            matches!(peer(&mut a).await.message().unwrap(), codec::Message::LeaveAck { channel_id } if channel_id == channel)
        );
        report(&mut bc, &signed, true).await;
        retained_history(&b.handle, channel).await;
        b.handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let mut recovered = b.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert_eq!(recovered.session.phase(), Phase::Open);
        let log = recovered.session.reports().history(64, None, None);
        assert_eq!(log[0].entry.operation, "rpt");
        assert_eq!(log[0].entry.tag, "leave");
        assert_eq!(log[1].entry.operation, "rcv");
        assert_eq!(log[1].entry.tag, "leave");
        if let Some(retained) = retained {
            // The accepted leave and its report displaced only older
            // diagnostics. The most recent fifteen remain unchanged.
            assert!(log.len() >= 2 + retained.len());
            assert!(
                log[2..]
                    .iter()
                    .copied()
                    .take(retained.len())
                    .eq(retained.iter())
            );
            assert_eq!(log.iter().filter(|e| e.entry.tag == "leave").count(), 2);
        } else {
            for (row, id) in log[2..4].iter().zip([[255; 32], channel]) {
                assert_eq!(row.entry.operation, "drop");
                assert_eq!(row.entry.tag, "leave_ack");
                let HistoryValue::Peer(peer) = row.entry.value.as_ref() else {
                    panic!("dropped peer acknowledgement")
                };
                assert!(
                    matches!(peer.message().unwrap(), codec::Message::LeaveAck { channel_id } if channel_id == id)
                );
            }
        }
        assert_eq!(recovered.session.state().hash(), initial.hash());
        let cache = recovered.session.cache().fetch(deadline()).await.unwrap();
        assert_eq!(
            cache.options["last_channel_change"],
            [vec![1], vec![77; 32]].concat()
        );
        assert_eq!(cache.state.latest_signed().unwrap().1.encode(), signed);
        tokio::join!(a.shutdown(), recovered.session.shutdown());
        return;
    }
    let mut b = b.updates(handle, Default::default()).unwrap();
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let receipt = a.handle.leave(deadline()).unwrap();
    drop(receipt); // Dropping the result observer does not cancel the accepted command.
    assert!(
        matches!(peer(&mut b).await.message().unwrap(), codec::Message::Leave { channel_id } if channel_id == channel)
    );
    match case {
        Case::Simultaneous => {
            assert!(matches!(
                a.finish(Instant::now()).await,
                Err(service::Error::Timeout)
            ));
            from_b
                .post(
                    &codec::Message::Leave {
                        channel_id: &channel,
                    },
                    deadline(),
                )
                .unwrap();
            report(&mut ac, &signed, false).await;
            assert!(
                matches!(peer(&mut b).await.message().unwrap(), codec::Message::LeaveAck { channel_id } if channel_id == channel)
            );
            assert_eq!(stopped(&mut a, 1).await, initial.hash());
            terminal(
                &mut ac,
                &initiator,
                channel,
                client::Event::CloseAtom("leave".into()),
                &[
                    ("evt", "close"),
                    ("rpt", "leave"),
                    ("snd", "leave_ack"),
                    ("rcv", "leave"),
                    ("snd", "leave"),
                ],
            )
            .await;
        }
        Case::WrongAck(ack) => {
            from_b
                .post(
                    &if ack {
                        codec::Message::LeaveAck {
                            channel_id: &[255; 32],
                        }
                    } else {
                        codec::Message::Leave {
                            channel_id: &[255; 32],
                        }
                    },
                    deadline(),
                )
                .unwrap();
            let m = ac.recv(deadline()).await.unwrap();
            assert_eq!(m.message.tag, "error");
            assert_eq!(m.message.info, Payload::Info("channel_id_mismatch".into()));
            assert!(
                matches!(peer(&mut b).await.message().unwrap(), codec::Message::Error(m) if m.channel_id == channel && m.data == b"channel_id_mismatch")
            );
            assert!(matches!(
                a.finish(deadline()).await,
                Err(service::Error::ProtocolError)
            ));
            terminal(
                &mut ac,
                &initiator,
                channel,
                client::Event::CloseError("channel_id_mismatch".into()),
                &[("rpt", "error"), ("evt", "close"), ("snd", "leave")],
            )
            .await;
        }
        Case::PostponeCommands => {
            let mut mutual = a
                .handle
                .mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
                .unwrap();
            // Even an invalid force-progress operation is postponed before validation.
            let mut force = a
                .handle
                .force_progress(
                    update_service::transfer()[0].clone(),
                    Default::default(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                )
                .unwrap();
            for ticket in [&mut mutual, &mut force] {
                assert!(matches!(
                    ticket
                        .wait(Instant::now() + Duration::from_millis(10))
                        .await,
                    Err(service::CommandError::Timeout)
                ));
            }
            from_b
                .post(
                    &codec::Message::LeaveAck {
                        channel_id: &channel,
                    },
                    deadline(),
                )
                .unwrap();
            report(&mut ac, &signed, false).await;
            stopped(&mut a, 1).await;
            for ticket in [&mut mutual, &mut force] {
                assert!(matches!(
                    ticket.wait(deadline()).await,
                    Err(service::CommandError::Closed)
                ));
            }
        }
        Case::SoloClose => {
            a.handle
                .unilateral(
                    ae_channels::unilateral::Kind::CloseSolo,
                    Default::default(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                )
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let request = signing(&mut ac, Tag::CloseSolo).await;
            let signed = sign(&request, network, false);
            let hash = signed.hash();
            a.handle
                .submit_signature(Tag::CloseSolo, signed, deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            update_service::open(&a.handle, 1).await;
            // Pool submission precedes the chain event that generates a client report.
            let pool = handle
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .bindings()
                .admission
                .current()
                .unwrap()
                .client
                .clone();
            assert!(
                pool.peek(20, None, None)
                    .unwrap()
                    .await
                    .unwrap()
                    .iter()
                    .any(|tx| tx.hash() == hash)
            );
            a.handle
                .handoff(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let recovered = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
            assert_eq!(recovered.session.phase(), Phase::Open);
            assert_eq!(recovered.session.state().hash(), initial.hash());
            recovered.session.shutdown().await;
        }
        Case::Timeout => {
            let m = ac.recv(deadline()).await.unwrap();
            assert_eq!(m.message.info, Payload::Info("timeout".into()));
            assert!(
                matches!(a.finish(deadline()).await, Err(service::Error::EventTimeout(ref s)) if s == "awaiting_leave_ack")
            );
            terminal(
                &mut ac,
                &initiator,
                channel,
                client::Event::CloseTimeout("awaiting_leave_ack".into()),
                &[("rpt", "info"), ("evt", "close"), ("snd", "leave")],
            )
            .await;
            assert!(b.next_event(deadline()).await.is_err());
        }
        _ => unreachable!(),
    }
    b.shutdown().await;
}

mod unread {
    use super::*;
    use ae_channels::noise::Role;

    #[tokio::test]
    async fn initiator_leave_retires_both_owners_before_clients_drain() {
        super::super::run(super::super::Case::Leave(Case::UnreadPair(true))).await;
    }

    #[tokio::test]
    async fn responder_leave_with_keep_running_notice_still_retires_both_owners() {
        super::super::run(super::super::Case::Leave(Case::UnreadPair(false))).await;
    }

    #[tokio::test]
    async fn continuing_responder_keeps_ordinary_mailbox_capacity_on_leave() {
        super::super::run(super::super::Case::Leave(Case::UnreadResponder)).await;
    }

    pub(super) fn config() -> service::Config {
        service::Config {
            operation_timeout: Duration::from_millis(100),
            ..Default::default()
        }
    }

    pub(super) async fn fill(session: &mut client::Session) {
        session.change_log_keep(128).unwrap();
        for n in 0..32 {
            assert!(
                session
                    .report("info", Payload::Info(n.to_string()), None, deadline())
                    .await
                    .unwrap()
            );
        }
        // Ordinary delivery must not consume a slot reserved for exit.
        assert!(matches!(
            session
                .report(
                    "info",
                    Payload::Info("probe".into()),
                    None,
                    Instant::now() + Duration::from_millis(40)
                )
                .await,
            Err(client::Error::Timeout)
        ));
    }

    pub(super) async fn drain(client: &mut Receiver, channel: [u8; 32]) {
        for n in 0..32 {
            let item = client.recv(deadline()).await.unwrap().message;
            assert_eq!(item.channel, Some(channel));
            assert_eq!(item.tag, "info");
            assert_eq!(item.info, Payload::Info(n.to_string()));
        }
    }

    pub(super) async fn keep_open(
        node: &node::Handle,
        a: Established,
        mut b: Established,
        mut client: Receiver,
    ) {
        let channel = b.channel.id();
        let state = b.channel.negotiation().ledger_snapshot();
        let signed = state.latest_signed().unwrap().1.encode();
        let sender = b.channel.sender().unwrap().clone();
        let remote = a.channel.sender().unwrap().clone();
        fill(&mut b.reports).await;
        let mut a = a.updates(node, Default::default()).unwrap();
        let mut b = node.start_channel_updates(b, config()).unwrap();
        remote
            .post(
                &codec::Message::Leave {
                    channel_id: &channel,
                },
                deadline(),
            )
            .unwrap();
        assert!(matches!(
            peer(&mut a).await.message().unwrap(),
            codec::Message::LeaveAck { channel_id } if channel_id == channel
        ));
        // The ack precedes the leave report. This owner stays open, so
        // ordinary delivery waits for the client across operation deadlines.
        let mut handoff = b.handle.handoff(deadline()).unwrap();
        assert!(matches!(
            handoff
                .wait(Instant::now() + Duration::from_millis(300))
                .await,
            Err(service::CommandError::Timeout)
        ));
        assert!(sender.is_running());
        assert!(
            node.channel_by_role(channel, Role::Responder)
                .unwrap()
                .is_some()
        );
        drain(&mut client, channel).await;
        report(&mut client, &signed, true).await;
        handoff.wait(deadline()).await.unwrap();
        let mut open = b
            .finish(deadline())
            .await
            .unwrap()
            .into_handoff()
            .unwrap()
            .session;
        assert_eq!(open.phase(), Phase::Open);
        assert_eq!(open.state().hash(), state.hash());
        let cached = open.cache().fetch(deadline()).await.unwrap();
        assert_eq!(cached.state.latest_signed().unwrap().1.encode(), signed);
        let history = open.reports().history(128, None, None);
        let rows: Vec<_> = history
            .iter()
            .filter(|r| matches!(r.entry.tag.as_str(), "leave" | "leave_ack" | "close"))
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect();
        assert_eq!(rows, [("rpt", "leave"), ("rcv", "leave")]);
        // A second full mailbox catches a leaked exit reservation even
        // if scheduling masked it during the handoff.
        fill(open.reports()).await;
        drain(&mut client, channel).await;
        tokio::join!(a.shutdown(), open.shutdown());
    }
}

#[cfg(feature = "test-support")]
mod blocked {
    use super::*;
    use ae_channels::noise::Role;

    #[tokio::test]
    async fn mismatched_leave_ack_reports_before_peer_credit() {
        reject(true, true).await;
    }

    #[tokio::test]
    async fn mismatched_leave_ack_with_error_muted_still_sends_peer_error() {
        reject(true, false).await;
    }

    #[tokio::test]
    async fn mismatched_simultaneous_leave_reports_before_peer_credit() {
        reject(false, true).await;
    }

    #[tokio::test]
    async fn mismatched_leave_ack_retires_before_client_drains_error() {
        run_blocked(true, true, Pressure::Mailbox).await;
    }

    #[tokio::test]
    async fn mismatched_leave_ack_retires_before_client_drains_with_error_muted() {
        run_blocked(true, false, Pressure::Mailbox).await;
    }

    async fn reject(ack: bool, report_error: bool) {
        run_blocked(ack, report_error, Pressure::Peer).await;
    }

    #[tokio::test]
    async fn mismatched_leave_ack_retires_while_client_retains_all_message_bytes() {
        run_blocked(true, true, Pressure::Bytes).await;
    }

    async fn run_blocked(ack: bool, report_error: bool, pressure: Pressure) {
        let case = super::super::Case::Leave(Case::Blocked {
            ack,
            report_error,
            pressure,
        });
        boxed_case(|| super::super::run_inner(case, Some(Role::Initiator))).await;
    }

    pub(super) async fn check(
        node: &node::Handle,
        budget: &Budget,
        (mut a, b): (Established, Established),
        mut client: Receiver,
        ack: bool,
        report_error: bool,
        pressure: Pressure,
    ) {
        let channel = a.channel.id();
        let mut config = service::Config::default();
        let full_client = !matches!(pressure, Pressure::Peer);
        let mut retained = Vec::new();
        if full_client {
            config.operation_timeout = Duration::from_millis(40);
            if matches!(pressure, Pressure::Bytes) {
                // Reading an envelope returns its queue slot. Keeping the
                // envelope holds the byte permits until the client drops it.
                a.reports.change_log_keep(4).unwrap();
                for _ in 0..16 {
                    let bytes = (1 << 20) - "info".len() - 256;
                    let value = Payload::Info("x".repeat(bytes));
                    assert!(
                        a.reports
                            .report("info", value, None, deadline())
                            .await
                            .unwrap()
                    );
                    retained.push(client.recv(deadline()).await.unwrap());
                }
                a.reports.change_log_keep(64).unwrap();
            } else {
                for n in 0..32 {
                    assert!(
                        a.reports
                            .report("info", Payload::Info(n.to_string()), None, deadline())
                            .await
                            .unwrap()
                    );
                }
            }
            // The probe must time out on the selected resource.
            assert!(matches!(
                a.reports
                    .report(
                        "info",
                        Payload::Info("probe".into()),
                        None,
                        Instant::now() + config.operation_timeout
                    )
                    .await,
                Err(client::Error::Timeout)
            ));
        }
        let prior = a
            .reports
            .history(64, None, None)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        let local = a.channel.sender().unwrap().clone();
        let remote = b.channel.sender().unwrap().clone();
        let mut b = b.updates(node, Default::default()).unwrap();
        let mut owner = node.start_channel_updates(a, config).unwrap();
        assert!(
            node.channel_by_role(channel, Role::Initiator)
                .unwrap()
                .is_some()
        );
        assert!(matches!(
            owner
                .handle
                .leave(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap(),
            service::Reply::Done
        ));
        assert!(matches!(
            peer(&mut b).await.message().unwrap(),
            codec::Message::Leave { channel_id } if channel_id == channel
        ));
        // Only the initiator's outgoing budget is held. Receiving the original
        // leave first keeps that send out of the pressure observation.
        within(async {
            while budget.available().1 != 8 << 20 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let held = (!full_client).then(|| budget.hold_all_but_one_outgoing_credit());
        if held.is_some() {
            assert_eq!(budget.available().1, 1);
        }
        let mut wrong = channel;
        wrong[0] ^= 1;
        let message = if ack {
            codec::Message::LeaveAck { channel_id: &wrong }
        } else {
            codec::Message::Leave { channel_id: &wrong }
        };
        let mut received = None;
        let mut retired = false;
        if full_client {
            let ticket = remote.try_send(&message, deadline()).unwrap();
            tokio::time::timeout_at(deadline(), ticket.wait())
                .await
                .unwrap()
                .unwrap();
            // aesc_fsm:maybe_send_rpt/3 sends to the local mailbox without
            // waiting for its reader. Do not consume a single report until
            // after observing the peer and the first retirement deadline.
            let until = Instant::now() + Duration::from_millis(800);
            received = tokio::time::timeout_at(until, peer(&mut b))
                .await
                .ok()
                .map(|frame| frame.bytes().to_vec());
            retired = tokio::time::timeout_at(until, async {
                while local.is_running()
                    || node
                        .channel_by_role(channel, Role::Initiator)
                        .unwrap()
                        .is_some()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok();
            // Even a late baseline can now deliver its terminal messages
            // and release both owners before the ordering assertion.
            if matches!(pressure, Pressure::Bytes) {
                assert_eq!(retained.len(), 16);
                drop(retained);
            } else {
                unread::drain(&mut client, channel).await;
            }
        } else {
            remote.post(&message, deadline()).unwrap();
        }
        let count = 2 + usize::from(report_error);
        let mut reports = Vec::with_capacity(count);
        let until = Instant::now() + Duration::from_secs(3);
        let timely = if full_client {
            received.is_some() && retired
        } else {
            tokio::time::timeout_at(until, async {
                // Zero available means the writer is waiting for the rest of
                // the error frame's bytes, even with the local error muted.
                while budget.available().1 != 0 {
                    tokio::task::yield_now().await;
                }
                while reports.len() < count {
                    let Ok(report) = client.recv(until).await else {
                        return false;
                    };
                    reports.push(report);
                }
                budget.available().1 == 0
            })
            .await
            .unwrap_or(false)
        };
        let early = reports.len();
        // Let a failing implementation drain too, then report the ordering failure.
        drop(held);
        let reason = "channel_id_mismatch";
        let expected = codec::Message::Error(codec::Data {
            channel_id: &channel,
            data: reason.as_bytes(),
        })
        .encode(Default::default())
        .unwrap();
        let received_before_drain = received.is_some();
        match received {
            Some(actual) => assert_eq!(actual, expected),
            None => assert_eq!(peer(&mut b).await.bytes(), expected.as_slice()),
        }
        assert!(matches!(
            owner.finish(deadline()).await,
            Err(service::Error::ProtocolError)
        ));
        assert!(!local.is_running());
        assert!(
            node.channel_by_role(channel, Role::Initiator)
                .unwrap()
                .is_none()
        );
        while reports.len() < count {
            reports.push(client.recv(deadline()).await.unwrap());
        }
        for report in &reports {
            assert_eq!(report.message.channel, Some(channel));
        }
        let close = usize::from(report_error);
        if report_error {
            assert_eq!(reports[0].message.tag, "error");
            assert_eq!(reports[0].message.info, Payload::Info(reason.into()));
        }
        assert_eq!(reports[close].message.tag, "info");
        assert_eq!(
            reports[close].message.info,
            Payload::Died(ExitReason::Error(reason.into()))
        );
        assert_eq!(reports[close + 1].message.tag, "debug");
        let Payload::Log(entries) = &reports[close + 1].message.info else {
            panic!("missing leave error history");
        };
        if report_error {
            assert_eq!(entries[0].entry.operation, "rpt");
            assert_eq!(entries[0].entry.tag, "error");
            assert_eq!(
                entries[0].entry.value.as_report(),
                Some(&reports[0].message)
            );
        }
        let event = &entries[close].entry;
        assert_eq!(event.operation, "evt");
        assert_eq!(event.tag, "close");
        assert!(
            matches!(event.value.as_ref(), HistoryValue::Event(client::Event::CloseError(s)) if s==reason)
        );
        let sent = &entries[close + 1].entry;
        assert_eq!(sent.operation, "snd");
        assert_eq!(sent.tag, "leave");
        assert!(matches!(sent.value.as_ref(),HistoryValue::Peer(frame)
            if matches!(frame.message().unwrap(),codec::Message::Leave{channel_id} if channel_id==channel)));
        // No rejected receive, generic error cast, died or debug in the window.
        assert_eq!(&entries[close + 2..], prior.as_slice());
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        let until = deadline();
        loop {
            match b.next_event(until).await {
                Ok(Event::Chain(_)) => continue,
                Err(ae_node::channels::update_session::Error::Funding(error))
                    if matches!(*error, ae_node::channels::funding::Error::Closed) =>
                {
                    break;
                }
                _ => panic!("expected peer close after exactly one error"),
            }
        }
        b.shutdown().await;
        assert!(
            node.channel_by_role(channel, Role::Responder)
                .unwrap()
                .is_none()
        );
        within(async {
            while budget.available() != (8 << 20, 8 << 20) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        if full_client {
            assert!(
                timely,
                "before draining the client, peer error received = {received_before_drain}, owner retired = {retired}"
            );
        } else {
            assert!(
                timely,
                "received {early} of {count} local reports before peer credit release"
            );
        }
    }
}
