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
#[derive(Clone, Copy)]
pub(super) enum Case {
    Pair(bool),
    Simultaneous,
    WrongAck(bool),
    PostponeCommands,
    SoloClose,
    KeepResponder,
    HistoryCapacity,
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
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let prior = |session: &client::Session| {
        session
            .history(64, None, None)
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
    }
    if matches!(
        case,
        Case::Pair(_) | Case::AfterUpdate | Case::TerminalCapacity | Case::TerminalDelivery
    ) {
        let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
        let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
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
        assert_eq!(stopped(&mut a, round).await, stopped(&mut b, round).await);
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
    if matches!(case, Case::KeepResponder | Case::HistoryCapacity) {
        if matches!(case, Case::HistoryCapacity) {
            fill_history(&mut b.reports, &mut bc).await;
        }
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
        if matches!(case, Case::HistoryCapacity) {
            let mut handoff = b.finish(deadline()).await.unwrap().into_handoff().unwrap();
            assert!(matches!(&handoff.reason, service::Reason::Operational {
                error: ae_node::channels::update_session::Error::Client(e), event: None,
            } if matches!(e.as_ref(), client::Error::Capacity)));
            assert_eq!(handoff.session.phase(), Phase::LeaveWork);
            let reports = handoff.session.reports();
            assert!(
                reports
                    .history(1, None, Some(&["leave".into(), "leave_ack".into()]))
                    .is_empty()
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(20), peer(&mut a))
                    .await
                    .is_err()
            );
            reports.change_log_keep(1).unwrap();
            b = handle
                .resume_channel_updates(handoff, Default::default())
                .unwrap();
        }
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
        let log = recovered.session.reports().history(8, None, None);
        assert_eq!(log[0].entry.operation, "rpt");
        assert_eq!(log[0].entry.tag, "leave");
        assert_eq!(log[1].entry.operation, "rcv");
        assert_eq!(log[1].entry.tag, "leave");
        if matches!(case, Case::HistoryCapacity) {
            // Both old lists, including the large filler entries, have rotated out.
            assert_eq!(log.len(), 2);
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
