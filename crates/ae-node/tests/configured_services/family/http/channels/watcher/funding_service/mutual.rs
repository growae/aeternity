use super::update_service::open;
use super::*;
use ae_channels::{codec, mutual::Options};
use ae_node::channels::{
    funding_service::Established,
    update_service as service,
    update_session::{Phase, Stop},
    updates::Block,
};
use ae_types::Hash256;

#[path = "mutual/fallback.rs"]
pub(super) mod fallback;
#[path = "mutual/late.rs"]
mod late;
#[path = "mutual/outer.rs"]
pub(super) mod outer;
#[path = "mutual/reopen.rs"]
mod reopen;

#[derive(Clone, Copy, Debug)]
pub(super) enum Late {
    Ordered,
    Reversed,
    SigningUnlock,
    ReopenUnlock,
    ReopenAwaitingAck,
    ReopenAwaitingLeaveAck,
    ReopenAdjustment(ae_channels::adjustment::Kind),
    Timeout,
    Deposit,
    Withdraw,
    Unlock,
    Leave,
    Outer {
        role: ae_channels::noise::Role,
        closing: bool,
        temporary: bool,
    },
}

async fn phase(h: &service::Handle, expected: Phase) {
    within(async {
        while h.status().phase != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn conflict(c: &mut Receiver, code: u16) {
    let m = c.recv(deadline()).await.unwrap();
    assert!(
        matches!(&m.message.info,Payload::Conflict{code:actual,..}if *actual==code),
        "{:?}",
        m.message.info
    );
}
async fn info(c: &mut Receiver, expected: &str) {
    assert_eq!(
        c.recv(deadline()).await.unwrap().message.info,
        Payload::Info(expected.into())
    );
}
async fn onchain(c: &mut Receiver, expected: &str, signed: &SignedTransaction<ae_tx::Transaction>) {
    let m = c.recv(deadline()).await.unwrap();
    assert!(
        matches!(&m.message.info,Payload::OnChain{transaction,info,transaction_type}if transaction.as_ref()==signed.encode()&&info==expected&&transaction_type=="channel_close_mutual_tx"),
        "{:?}",
        m.message.info
    );
}
async fn request(
    a: &service::Handle,
    c: &mut Receiver,
    nonce: Option<u64>,
    ttl: u64,
) -> Arc<ae_channels::signing::Request> {
    let reply = a
        .mutual_close(
            Options {
                pricing: ae_channels::funding::Options {
                    nonce: nonce.map(Into::into),
                    ..Default::default()
                },
                ttl: ae_channels::mutual::Ttl::Absolute(ttl.into()),
            },
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let service::Reply::Prepared(prepared) = reply else {
        panic!("prepared")
    };
    let sign = signing(c, Tag::Shutdown).await;
    assert_eq!(prepared.request.signed(), sign.signed());
    sign
}
async fn submit(h: &service::Handle, tag: Tag, s: SignedTransaction<ae_tx::Transaction>) {
    assert!(matches!(
        h.submit_signature(tag, s, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap(),
        service::Reply::Done
    ));
}

async fn passive_drops(
    handle: &service::Handle,
    client: &mut Receiver,
    sender: &ae_channels::noise::session::Sender,
    channel: &[u8; 32],
    expected: Phase,
) {
    use ae_channels::codec::{Created, Data, Message, Reestablish, Rejected, Signed};
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    handle
        .change_log_keep(64, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let query = HistoryQuery::new(64, Some(vec!["drop".into()]), None).unwrap();
    let service::Reply::History(before) = handle
        .history(query.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("initial discard history")
    };
    let previous = before.entries().len();
    drop(before);
    let mut other = *channel;
    other[0] ^= 1;
    let conflict = Rejected {
        channel_id: channel,
        round: 999.into(),
        error_code: 2.into(),
    };
    let reestablish = Reestablish {
        channel_id: channel,
        chain_hash: &[7; 32],
        tx: b"late",
    };
    let late = Created {
        channel_id: channel,
        block_hash: &[7; 32],
        tx: b"late",
        updates: vec![],
    };
    let signed = Signed {
        channel_id: channel,
        block_hash: &[7; 32],
        tx: b"late",
    };
    let lock = Data {
        channel_id: channel,
        data: &[8; 32],
    };
    let cases = [
        (Message::UpdateError(conflict.clone()), false),
        (Message::DepositError(conflict.clone()), false),
        (Message::WithdrawError(conflict.clone()), false),
        (
            Message::WithdrawError(Rejected {
                channel_id: &other,
                ..conflict.clone()
            }),
            true,
        ),
        (
            Message::DepositError(Rejected {
                error_code: 5.into(),
                ..conflict.clone()
            }),
            true,
        ),
        (Message::ShutdownError(conflict), true),
        (Message::ChannelReestablishAck(reestablish.clone()), true),
        (Message::ChannelReestablish(reestablish), true),
        (
            Message::Leave {
                channel_id: channel,
            },
            true,
        ),
        (Message::LeaveAck { channel_id: &other }, true),
        (
            Message::Error(Data {
                channel_id: channel,
                data: b"channel_id_mismatch",
            }),
            true,
        ),
        (Message::Update(late.clone()), true),
        (Message::DepositCreated(late.clone()), true),
        (Message::WithdrawCreated(late), true),
        (
            Message::UpdateAck(Data {
                channel_id: channel,
                data: b"late",
            }),
            true,
        ),
        (Message::DepositSigned(signed.clone()), true),
        (Message::WithdrawSigned(signed.clone()), true),
        (Message::ShutdownAck(signed), true),
        (Message::DepositLocked(lock.clone()), true),
        (Message::WithdrawLocked(lock), true),
    ];
    for (message, _) in &cases {
        sender
            .try_send(message, deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    // The ordered in-band message must still reach the original initiator.
    sender
        .try_send(
            &Message::Inband {
                channel_id: channel,
                from: responder().public_key().as_ref(),
                to: payer().public_key().as_ref(),
                info: b"after passive drops",
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let barrier = client.recv(deadline()).await.unwrap();
    assert!(
        matches!(&barrier.message.info,Payload::Message{info,..} if info.as_ref()==b"after passive drops")
    );
    assert_eq!(handle.status().phase, expected);
    assert_eq!(handle.status().round, 1.into());
    let service::Reply::History(history) = handle
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("discard history")
    };
    let dropped: Vec<_> = cases
        .iter()
        .rev()
        .filter_map(|(msg, logged)| logged.then_some(msg))
        .collect();
    assert_eq!(history.entries().len(), previous + dropped.len());
    for (actual, message) in history.entries().iter().zip(dropped) {
        assert_eq!(actual.entry.operation, "drop");
        assert_eq!(actual.entry.tag, message.name());
        let HistoryValue::Peer(peer) = actual.entry.value.as_ref() else {
            panic!("dropped peer message")
        };
        assert_eq!(&peer.message().unwrap(), message);
        assert_eq!(
            peer.encoded().unwrap(),
            message.encode(Default::default()).unwrap()
        );
    }
    assert_eq!(history.json(4096).unwrap(), b"[]");

    let code = if expected == Phase::Closing { 43 } else { 44 };
    handle
        .reject_signature(Tag::Shutdown, code, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let drops =
        HistoryQuery::new(1, Some(vec!["drop".into()]), Some(vec!["unknown".into()])).unwrap();
    let service::Reply::History(log) = handle
        .history(drops, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("passive signing error history")
    };
    assert_eq!(log.entries().len(), 1);
    assert_eq!(
        log.entries()[0].entry.value.as_ref(),
        &HistoryValue::SignatureError {
            tag: Tag::Shutdown,
            code,
        }
    );
    assert_eq!(log.json(4096).unwrap(), b"[]");
    assert_eq!(handle.status().phase, expected);
    assert_eq!(handle.status().round, 1.into());
}

async fn close_history(
    owner: &service::Handle,
    tags: &[&str],
) -> ae_node::channels::client::HistorySnapshot {
    let query = ae_node::channels::client::HistoryQuery::new(
        64,
        Some(vec!["rcv".into(), "rpt".into()]),
        Some(tags.iter().map(|s| (*s).into()).collect()),
    )
    .unwrap();
    read_close_history(owner, query).await
}

async fn read_close_history(
    owner: &service::Handle,
    query: ae_node::channels::client::HistoryQuery,
) -> ae_node::channels::client::HistorySnapshot {
    let service::Reply::History(history) = owner
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("close history")
    };
    history
}

async fn signed_close(
    owner: &service::Handle,
    tag: Tag,
    expected: codec::Message<'_>,
    bytes: &[u8],
) {
    use ae_codec::api::{ApiType, encode};
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    let query = HistoryQuery::new(
        8,
        Some(vec!["rcv".into(), "snd".into()]),
        Some(vec![expected.name().into(), "signed".into()]),
    )
    .unwrap();
    let history = read_close_history(owner, query).await;
    let rows = history.entries();
    assert!(rows.len() >= 2, "missing signed close reply");
    assert_eq!(rows[0].entry.operation, "snd");
    let HistoryValue::Peer(peer) = rows[0].entry.value.as_ref() else {
        panic!("sent shutdown")
    };
    assert_eq!(peer.message().unwrap(), expected);
    assert_eq!(rows[1].entry.operation, "rcv");
    assert_eq!(rows[1].entry.tag, "signed");
    assert_eq!(
        rows[1].entry.value.as_ref(),
        &HistoryValue::Signature {
            tag,
            transaction: bytes.into()
        }
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r.entry.value == rows[1].entry.value)
            .count(),
        1
    );
    let json: serde_json::Value = serde_json::from_slice(&history.json(1 << 20).unwrap()).unwrap();
    assert_eq!(json[1]["type"], "receive");
    assert_eq!(json[1]["info"]["tx_type"], tag.name());
    assert_eq!(
        json[1]["info"]["tx"],
        encode(
            ApiType::Transaction,
            encode(ApiType::Transaction, bytes).as_bytes()
        )
    );
}

async fn pool_rejection(
    owner: &service::Handle,
    other: &service::Handle,
    expected: codec::Message<'_>,
) {
    use ae_node::channels::client::{HistoryFormatError, HistoryQuery, HistoryValue};
    let query = HistoryQuery::new(
        4,
        Some(vec!["snd".into(), "rcv".into(), "rpt".into()]),
        Some(vec![
            "shutdown_error".into(),
            "shutdown_ack".into(),
            "conflict".into(),
        ]),
    )
    .unwrap();
    let history = read_close_history(owner, query).await;
    let rows = history.entries();
    assert_eq!(
        rows.iter()
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [
            ("snd", "shutdown_error"),
            ("rpt", "conflict"),
            ("rcv", "shutdown_error"),
            ("rcv", "shutdown_ack")
        ]
    );
    let HistoryValue::Peer(peer) = rows[3].entry.value.as_ref() else {
        panic!("received shutdown acknowledgement")
    };
    assert_eq!(peer.message().unwrap(), expected);
    assert!(matches!(
        rows[2].entry.value.as_ref(),
        HistoryValue::Event(ae_node::channels::client::Event::PoolRejected(
            "shutdown_error"
        ))
    ));
    assert!(matches!(
        history.json(1 << 20),
        Err(HistoryFormatError::NativeCase)
    ));
    drop(history);
    let sent = HistoryQuery::from_params(&serde_json::json!({"n":1,"type":["snd"]})).unwrap();
    let history = read_close_history(owner, sent).await;
    let json: serde_json::Value = serde_json::from_slice(&history.json(4096).unwrap()).unwrap();
    assert_eq!(json[0]["tag"], "shutdown_error");
    assert_eq!(json[0]["info"]["round"], 1);
    assert_eq!(json[0]["info"]["error_code"], 5);
    // A failed peer re-submission returns to open without recording a local rejection.
    let history = close_history(other, &["shutdown_error", "conflict", "on_chain_tx"]).await;
    assert_eq!(history.entries()[0].entry.tag, "conflict");
    assert_eq!(history.entries()[1].entry.tag, "on_chain_tx");
}

async fn received_close(owner: &service::Handle, expected: codec::Message<'_>, report: Payload) {
    use ae_node::channels::client::HistoryValue;
    let history = close_history(owner, &[expected.name(), "info", "on_chain_tx"]).await;
    let rows = history.entries();
    let mut seen = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.entry.operation == "rcv" && row.entry.tag == expected.name());
    let (index, row) = seen.next().unwrap();
    assert!(seen.next().is_none());
    let HistoryValue::Peer(peer) = row.entry.value.as_ref() else {
        panic!("received cooperative close")
    };
    assert_eq!(peer.message().unwrap(), expected);
    assert_eq!(
        peer.encoded().unwrap(),
        expected.encode(Default::default()).unwrap()
    );
    assert_eq!(
        rows[index - 1].entry.value.as_report().unwrap().info,
        report
    );
}

async fn closing_depths(
    handle: &ae_node::runtime::Handle,
    mut owner: service::Running,
    channel: [u8; 32],
) -> service::Running {
    use ae_node::channels::{
        client::{HistoryQuery, HistoryValue},
        funding::Event,
        watcher::Notification,
    };
    let mut other = channel;
    other[0] ^= 1;
    let mut expected = Vec::new();
    for (channel_id, tag, transaction) in [
        (channel, "deposit", Some(Hash256([75; 32]))),
        (channel, "withdraw", Some(Hash256([76; 32]))),
        (other, "deposit", Some(Hash256([75; 32]))),
        (channel, "closed", Some(Hash256([94; 32]))),
        (channel, "closed", None),
    ] {
        let mut handoff = super::chain_events::take(owner).await;
        handoff.reason = service::Reason::Event(Event::Chain(Notification::MinimumDepth {
            channel: channel_id,
            transaction,
            tag: tag.into(),
        }));
        owner = handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        expected.push(HistoryValue::DroppedDepth {
            channel_id,
            transaction,
            tag: tag.into(),
        });
    }
    let query = HistoryQuery::new(
        6,
        Some(vec!["drop".into()]),
        Some(vec!["minimum_depth_achieved".into()]),
    )
    .unwrap();
    let history = read_close_history(&owner.handle, query).await;
    assert_eq!(owner.handle.status().phase, Phase::Closing);
    assert_eq!(history.entries().len(), expected.len());
    for (row, expected) in history.entries().iter().zip(expected.iter().rev()) {
        assert_eq!(row.entry.value.as_ref(), expected);
    }
    assert_eq!(history.json(4096).unwrap(), b"[]");
    owner
}

#[tokio::test]
async fn shutdown_ack_signature_defers_unlock_until_channel_closed() {
    super::run(Case::MutualLate(Late::SigningUnlock)).await;
}

async fn retain_unlock(
    handle: &ae_node::runtime::Handle,
    mut owner: service::Running,
    expected: Phase,
) -> service::Running {
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut handoff = owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert_eq!(handoff.session.phase(), expected);
    assert_eq!(handoff.session.pending_inputs(), 1);
    assert!(
        handoff
            .session
            .reports()
            .history(1, None, Some(&["channel_unlocked".into()]))
            .is_empty()
    );
    handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap()
}

async fn unmatched_unlock(
    handle: &ae_node::runtime::Handle,
    owner: service::Running,
    callback: &ae_chain::channel::report::Unlocked,
    expected: Phase,
) -> service::Running {
    use ae_node::channels::{funding::Event, watcher::Notification};
    let mut handoff = super::chain_events::take(owner).await;
    handoff.reason = service::Reason::Event(Event::Chain(Notification::Unlocked(Box::new(
        callback.clone(),
    ))));
    let resumed = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    if expected == Phase::AwaitingSignature {
        return retain_unlock(handle, resumed, expected).await;
    }
    assert_unlock_drop(&resumed.handle, callback, expected).await;
    resumed
}

async fn assert_unlock_drop(
    owner: &service::Handle,
    callback: &ae_chain::channel::report::Unlocked,
    expected: Phase,
) {
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    let query = HistoryQuery::new(2, None, Some(vec!["channel_unlocked".into()])).unwrap();
    let history = read_close_history(owner, query).await;
    assert_eq!(owner.status().phase, expected);
    assert_eq!(history.entries().len(), 1);
    let row = &history.entries()[0].entry;
    assert_eq!(row.operation, "drop");
    assert_eq!(
        row.value.as_ref(),
        &HistoryValue::ChannelUnlocked {
            channel_id: callback.channel_id,
            block: callback.block,
            channel: callback.status.channel.serialize().unwrap().into(),
            changed: false,
            latest: None,
        }
    );
    assert_eq!(history.json(4096).unwrap(), b"[]");
}

async fn watched_close(owner: &service::Handle, signed: &SignedTransaction<ae_tx::Transaction>) {
    use ae_codec::api::{ApiType, encode};
    use ae_node::channels::client::HistoryValue;
    let snapshot = close_history(owner, &["channel_closed", "on_chain_tx"]).await;
    let rows = snapshot.entries();
    assert_eq!(
        rows.iter()
            .filter(|r| r.entry.tag == "channel_closed")
            .count(),
        1
    );
    assert!(matches!(&rows[0].entry.value.as_report().unwrap().info,
        Payload::OnChain { transaction, info, .. } if info == "channel_closed" && transaction.as_ref() == signed.encode()));
    let row = &rows[1].entry;
    assert_eq!(
        (row.operation.as_str(), row.tag.as_str()),
        ("rcv", "channel_closed")
    );
    let HistoryValue::ChannelClosed {
        fields,
        closed_at,
        transaction,
    } = row.value.as_ref()
    else {
        panic!("watcher event")
    };
    assert_eq!(fields.transaction_hash, signed.hash());
    assert_eq!(
        fields.transaction_type,
        ae_tx::TransactionKind::ChannelCloseMutual
    );
    assert!(closed_at.is_none());
    assert_eq!(transaction.as_ref(), signed.encode());
    let json: serde_json::Value = serde_json::from_slice(&snapshot.json(65536).unwrap()).unwrap();
    let twice = |kind, bytes: &[u8]| encode(kind, encode(kind, bytes).as_bytes());
    assert_eq!(json[1]["type"], "receive");
    assert_eq!(json[1]["tag"], "channel_closed");
    assert_eq!(
        json[1]["info"],
        serde_json::json!({
            "tx_type": "channel_close_mutual_tx",
            "tx_hash": twice(ApiType::TxHash, &signed.hash().0),
            "block_hash": twice(ApiType::MicroBlockHash, &fields.block.0),
            "tx": twice(ApiType::Transaction, &signed.encode()),
            "height": fields.height.to_u64().unwrap(),
        })
    );
}

async fn terminal(client: &mut Receiver, channel: [u8; 32], timeout: Option<&str>) {
    use ae_node::channels::client::{self, Event, ExitReason, HistoryValue};

    let silent = timeout == Some("mutual_closed");
    let confirmation = if !silent {
        let received = client.recv(deadline()).await.unwrap();
        assert_eq!(received.message.tag, "info");
        assert_eq!(received.message.channel, Some(channel));
        assert_eq!(
            received.message.info,
            Payload::Info(
                if timeout.is_some() {
                    "timeout"
                } else {
                    "closed_confirmed"
                }
                .into()
            )
        );
        Some(received.message)
    } else {
        None
    };
    let died = client.recv(deadline()).await.unwrap();
    assert_eq!(died.message.channel, Some(channel));
    assert_eq!(
        died.message.info,
        Payload::Died(ExitReason::Atom(
            if silent { "timeout" } else { "normal" }.into()
        ))
    );
    let debug = client.recv(deadline()).await.unwrap();
    assert_eq!(debug.message.tag, "debug");
    assert_eq!(debug.message.channel, Some(channel));
    let Payload::Log(entries) = &debug.message.info else {
        panic!("missing terminal history")
    };
    let mut rows = entries.iter().map(|logged| &logged.entry);
    if let Some(report) = confirmation {
        let info = rows.next().unwrap();
        assert_eq!(
            (info.operation.as_str(), info.tag.as_str()),
            ("rpt", "info")
        );
        assert_eq!(info.value.as_report(), Some(&report));
    }
    let close = rows.next().unwrap();
    assert_eq!(
        (close.operation.as_str(), close.tag.as_str()),
        ("evt", "close")
    );
    let reason = match timeout {
        None => Event::CloseAtom("closed_confirmed".into()),
        Some("mutual_closed") => Event::CloseAtom("timeout".into()),
        Some(state) => Event::CloseTimeout(state.into()),
    };
    assert_eq!(close.value.as_ref(), &HistoryValue::Event(reason));
    assert!(rows.all(|entry| entry.value != close.value));
    assert!(entries.iter().all(|logged| !matches!(
        logged.entry.value.as_ref(),
        HistoryValue::Report(report) if matches!(report.info, Payload::Died(_) | Payload::Log(_))
    )));
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
    case: Case,
) {
    let closing = match case {
        Case::MutualLate(Late::Outer { closing, .. }) => closing,
        _ => matches!(case, Case::MutualClosing | Case::MutualLate(_)),
    };
    let mismatch = match case {
        Case::MutualLate(Late::Outer {
            role, temporary, ..
        }) => {
            let peer = match role {
                ae_channels::noise::Role::Initiator => &b,
                ae_channels::noise::Role::Responder => &a,
            };
            Some((
                role,
                peer.channel.sender().unwrap().clone(),
                outer::id(peer, temporary),
            ))
        }
        _ => None,
    };
    let channel = a.channel.id();
    let peer = b.channel.sender().unwrap().clone();
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    let mut late_unlock = None;
    if closing {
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
        let r = signing(&mut ac, Tag::CloseSolo).await;
        submit(&a.handle, Tag::CloseSolo, sign(&r, network, false)).await;
        mine(handle, Kind::Micro).await;
        for c in [&mut ac, &mut bc] {
            loop {
                let m = c.recv(deadline()).await.unwrap();
                if m.message.info == Payload::Info("closing".into()) {
                    break;
                }
            }
        }
        phase(&a.handle, Phase::Closing).await;
        phase(&b.handle, Phase::Closing).await;
        if let Case::MutualLate(
            which @ (Late::ReopenUnlock
            | Late::ReopenAwaitingAck
            | Late::ReopenAwaitingLeaveAck
            | Late::ReopenAdjustment(_)),
        ) = case
        {
            return Box::pin(reopen::run(
                handle,
                network,
                (a, b, ac, bc),
                &peer,
                channel,
                which,
            ))
            .await;
        }
        // Neither participant has requested a settlement. Replay the same
        // unlock against each owner at a different stage of the close.
        let callback = {
            use ae_chain::channel::{
                Channel,
                report::{Previous, Status, Unlocked, Version},
            };
            use ae_node::channels::client::HistoryValue;
            let log = close_history(&b.handle, &["channel_closing"]).await;
            let HistoryValue::ChannelChanged {
                channel_id,
                channel: bytes,
                ..
            } = log.entries()[0].entry.value.as_ref()
            else {
                panic!("missing closing watcher record")
            };
            assert_eq!(*channel_id, channel);
            let record = Arc::new(Channel::deserialize(channel, bytes).unwrap());
            let previous = Previous::Version(Version::of(&record));
            Unlocked {
                channel_id: channel,
                block: Hash256([0xc1; 32]),
                status: Status::basic(record, &previous),
            }
        };
        if matches!(case, Case::MutualClosing) {
            b = closing_depths(handle, b, channel).await;
            b = unmatched_unlock(handle, b, &callback, Phase::Closing).await;
            passive_drops(&a.handle, &mut ac, &peer, &channel, Phase::Closing).await;
        }
        late_unlock = Some(callback);
    }
    if let Some((role, sender, outside)) = mismatch {
        let (owner, peer) = match role {
            ae_channels::noise::Role::Initiator => ((&mut a, &mut ac), (&mut b, &mut bc)),
            ae_channels::noise::Role::Responder => ((&mut b, &mut bc), (&mut a, &mut ac)),
        };
        let expected = if closing { Phase::Closing } else { Phase::Open };
        return Box::pin(outer::check(
            network,
            role,
            expected,
            owner,
            peer,
            &sender,
            (channel, outside),
        ))
        .await;
    }
    if matches!(case, Case::MutualClose) {
        let r = request(&a.handle, &mut ac, None, 0).await;
        let invalid = SignedTransaction::new(r.signed().transaction().clone(), vec![]);
        assert!(
            a.handle
                .submit_signature(Tag::Shutdown, invalid, deadline())
                .unwrap()
                .wait(deadline())
                .await
                .is_err()
        );
        info(&mut ac, "bad_signature").await;
        conflict(&mut ac, 1).await;
        open(&a.handle, 1).await;
        open(&b.handle, 1).await;
        assert!(
            !close_history(&a.handle, &["signed"])
                .await
                .entries()
                .iter()
                .any(|r| matches!(
                    r.entry.value.as_ref(),
                    ae_node::channels::client::HistoryValue::Signature {
                        tag: Tag::Shutdown,
                        ..
                    }
                ))
        );
        let _ = request(&a.handle, &mut ac, None, 0).await;
        a.handle
            .reject_signature(Tag::Shutdown, 1, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        conflict(&mut ac, 1).await;
        open(&a.handle, 1).await;
        // An explicit local TTL is not copied by the peer's native reconstruction.
        let r = request(&a.handle, &mut ac, None, 999).await;
        submit(&a.handle, Tag::Shutdown, sign(&r, network, false)).await;
        conflict(&mut bc, 1).await;
        conflict(&mut ac, 1).await;
        open(&a.handle, 1).await;
        open(&b.handle, 1).await;
        assert!(
            close_history(&b.handle, &["shutdown"])
                .await
                .entries()
                .is_empty()
        );
        // A rejected countersignature reaches the initiator as ShutdownError.
        // Code 5 has its own native callback and synthetic deposit_error entry.
        for code in [1, 5] {
            let r = request(&a.handle, &mut ac, None, 0).await;
            submit(&a.handle, Tag::Shutdown, sign(&r, network, false)).await;
            info(&mut bc, "shutdown").await;
            let _ = signing(&mut bc, Tag::ShutdownAck).await;
            b.handle
                .reject_signature(Tag::ShutdownAck, code, deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            conflict(&mut bc, code).await;
            conflict(&mut ac, code).await;
            open(&a.handle, 1).await;
            open(&b.handle, 1).await;
            if code == 5 {
                use ae_node::channels::client::{HistoryQuery, HistoryValue};
                for (owner, initiator) in [(&a.handle, true), (&b.handle, false)] {
                    let query = HistoryQuery::new(
                        1,
                        Some(vec!["snd".into()]),
                        Some(vec!["deposit_error".into(), "shutdown_error".into()]),
                    )
                    .unwrap();
                    let service::Reply::History(history) = owner
                        .history(query, deadline())
                        .unwrap()
                        .wait(deadline())
                        .await
                        .unwrap()
                    else {
                        panic!("error history")
                    };
                    let rejection = codec::Rejected {
                        channel_id: &channel,
                        round: 1.into(),
                        error_code: 5.into(),
                    };
                    let expected = if initiator {
                        codec::Message::DepositError(rejection)
                    } else {
                        codec::Message::ShutdownError(rejection)
                    };
                    assert_eq!(history.entries().len(), 1);
                    let entry = &history.entries()[0].entry;
                    assert_eq!(entry.operation, "snd");
                    assert_eq!(entry.tag, expected.name());
                    let HistoryValue::Peer(peer) = entry.value.as_ref() else {
                        panic!("rejection")
                    };
                    assert_eq!(peer.message().unwrap(), expected);
                    assert_eq!(
                        peer.encoded().unwrap(),
                        expected.encode(Default::default()).unwrap()
                    );
                    let json: serde_json::Value =
                        serde_json::from_slice(&history.json(4096).unwrap()).unwrap();
                    assert_eq!(json[0]["tag"], expected.name());
                    assert_eq!(json[0]["info"]["error_code"], 5);
                    assert_eq!(json[0]["info"]["round"], 1);
                }
            }
        }
        // Both parties authenticate a bad nonce; rejection occurs at pool admission.
        let r = request(&a.handle, &mut ac, Some(99), 0).await;
        submit(&a.handle, Tag::Shutdown, sign(&r, network, false)).await;
        info(&mut bc, "shutdown").await;
        let r = signing(&mut bc, Tag::ShutdownAck).await;
        let bad = sign(&r, network, true);
        submit(&b.handle, Tag::ShutdownAck, bad.clone()).await;
        onchain(&mut bc, "close_mutual", &bad).await;
        info(&mut bc, "closing").await;
        conflict(&mut ac, 5).await;
        conflict(&mut bc, 5).await;
        info(&mut bc, "open").await;
        open(&a.handle, 1).await;
        open(&b.handle, 1).await;
        pool_rejection(
            &a.handle,
            &b.handle,
            codec::Message::ShutdownAck(codec::Signed {
                channel_id: &channel,
                block_hash: r.block_hash(),
                tx: &bad.encode(),
            }),
        )
        .await;
    }
    let r = request(&a.handle, &mut ac, None, 0).await;
    assert_eq!(
        r.signed().transaction().view().nonce(),
        (if closing { 3 } else { 2 }).into()
    );
    let half = sign(&r, network, false);
    submit(&a.handle, Tag::Shutdown, half.clone()).await;
    info(&mut bc, "shutdown").await;
    let r = signing(&mut bc, Tag::ShutdownAck).await;
    if let Case::MutualLate(which) = case {
        match which {
            Late::Ordered | Late::Reversed => (),
            Late::SigningUnlock => {
                b = Box::pin(unmatched_unlock(
                    handle,
                    b,
                    late_unlock.as_ref().unwrap(),
                    Phase::AwaitingSignature,
                ))
                .await;
            }
            Late::Timeout => {
                late::returned(&a.handle, &mut ac, &peer, &channel).await;
                super::update_service::finish(a, b, 1).await;
                return;
            }
            _ => {
                late::rejected(
                    handle,
                    a,
                    &mut ac,
                    &peer,
                    late_unlock.as_ref().unwrap(),
                    which,
                )
                .await;
                b.stop();
                assert!(matches!(
                    b.finish(deadline()).await,
                    Err(service::Error::Stopped)
                ));
                return;
            }
        }
    }
    let signed = sign(&r, network, true);
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    let mut ticket = b
        .handle
        .submit_signature(Tag::ShutdownAck, signed.clone(), deadline())
        .unwrap();
    assert!(matches!(
        ticket
            .wait(Instant::now() + Duration::from_millis(10))
            .await,
        Err(service::CommandError::Timeout)
    ));
    drop(held);
    ticket.wait(deadline()).await.unwrap();
    for c in [&mut ac, &mut bc] {
        onchain(c, "close_mutual", &signed).await;
        if !closing {
            info(c, "closing").await;
        }
    }
    if matches!(case, Case::MutualTimeout) {
        terminal(&mut ac, channel, Some("mutual_closed")).await;
        assert!(matches!(
            a.finish(deadline()).await,
            Err(service::Error::EventTimeout(state)) if state == "mutual_closed"
        ));
        phase(&b.handle, Phase::MutualClosed).await;
        b.stop();
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        return;
    }
    phase(&a.handle, Phase::MutualClosed).await;
    phase(&b.handle, Phase::MutualClosed).await;
    if matches!(case, Case::MutualDepthTimeout) {
        signed_close(
            &a.handle,
            Tag::Shutdown,
            codec::Message::Shutdown(codec::Signed {
                channel_id: &channel,
                block_hash: r.block_hash(),
                tx: &half.encode(),
            }),
            &half.encode(),
        )
        .await;
        signed_close(
            &b.handle,
            Tag::ShutdownAck,
            codec::Message::ShutdownAck(codec::Signed {
                channel_id: &channel,
                block_hash: r.block_hash(),
                tx: &signed.encode(),
            }),
            &signed.encode(),
        )
        .await;
        received_close(
            &b.handle,
            codec::Message::Shutdown(codec::Signed {
                channel_id: &channel,
                block_hash: r.block_hash(),
                tx: &half.encode(),
            }),
            Payload::Info("shutdown".into()),
        )
        .await;
        received_close(
            &a.handle,
            codec::Message::ShutdownAck(codec::Signed {
                channel_id: &channel,
                block_hash: r.block_hash(),
                tx: &signed.encode(),
            }),
            Payload::OnChain {
                transaction: signed.encode().into(),
                transaction_type: "channel_close_mutual_tx".into(),
                info: "close_mutual".into(),
            },
        )
        .await;
    }
    for (id, notice) in [
        (channel, "tx_already_on_chain"),
        ([0xff; 32], "chain_id_mismatch"),
    ] {
        peer.post(
            &codec::Message::ShutdownError(codec::Rejected {
                channel_id: &id,
                round: 999.into(),
                error_code: 42.into(),
            }),
            deadline(),
        )
        .unwrap();
        let m = ac.recv(deadline()).await.unwrap();
        assert!(
            matches!(&m.message.info,Payload::Conflict{channel,round,code}if *channel==id&&*round==999.into()&&*code==42)
        );
        assert_eq!(m.message.notice.as_deref(), Some(notice));
        phase(&a.handle, Phase::MutualClosed).await;
        let history = close_history(&a.handle, &["shutdown_error", "conflict"]).await;
        let rows = history.entries();
        assert_eq!(rows[0].entry.tag, "shutdown_error");
        assert_eq!(rows[0].entry.operation, "rcv");
        let ae_node::channels::client::HistoryValue::Peer(error) = rows[0].entry.value.as_ref()
        else {
            panic!("shutdown error")
        };
        assert_eq!(
            error.message().unwrap(),
            codec::Message::ShutdownError(codec::Rejected {
                channel_id: &id,
                round: 999.into(),
                error_code: 42.into()
            })
        );
        assert_eq!(rows[1].entry.tag, "conflict");
        assert_eq!(
            rows[1].entry.value.as_report().unwrap().info,
            m.message.info
        );
        assert_eq!(
            rows[1].entry.value.as_report().unwrap().notice.as_deref(),
            Some(notice)
        );
    }
    if matches!(case, Case::MutualLate(Late::SigningUnlock)) {
        b = Box::pin(retain_unlock(handle, b, Phase::MutualClosed)).await;
    } else if let Case::MutualLate(which) = case {
        a = late::postpone(
            handle,
            a,
            &mut ac,
            &peer,
            late_unlock.as_ref().unwrap(),
            which,
        )
        .await;
    }
    if let Case::MutualHistory { receipt_only } = case {
        let mut handoff = super::chain_events::take(a).await;
        // A direct mutual close has one height and no closed_at row.
        // Leave room either for its receive row alone or for neither row.
        let room = if receipt_only {
            signed.encode().len() + 512 + 1
        } else {
            0
        };
        let prior = super::leave::terminal_history(handoff.session.reports(), &mut ac, room).await;
        a = handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        mine(handle, Kind::Micro).await;
        tokio::select! {
            _ = onchain(&mut ac, "channel_closed", &signed) => (),
            result = a.finish(deadline()) => {
                if let Ok(service::Outcome::Handoff(h)) = result
                    && let service::Reason::Operational { error, .. } = h.reason
                {
                    panic!("close watch handed off before reporting: {error:?}");
                }
                panic!("close owner stopped before reporting");
            }
        }
        onchain(&mut bc, "channel_closed", &signed).await;
        let query = ae_node::channels::client::HistoryQuery::new(17, None, None).unwrap();
        let history = read_close_history(&a.handle, query).await;
        assert_eq!(&history.entries()[2..], prior.as_slice());
    } else {
        mine(handle, Kind::Micro).await;
        for c in [&mut ac, &mut bc] {
            onchain(c, "channel_closed", &signed).await;
        }
    }
    phase(&b.handle, Phase::Closed).await;
    watched_close(&b.handle, &signed).await;
    if matches!(case, Case::MutualDepthTimeout) {
        terminal(&mut ac, channel, Some("channel_closed")).await;
        assert!(matches!(
            a.finish(deadline()).await,
            Err(service::Error::EventTimeout(state)) if state == "channel_closed"
        ));
        b.stop();
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        return;
    }
    phase(&a.handle, Phase::Closed).await;
    watched_close(&a.handle, &signed).await;
    if matches!(case, Case::MutualLate(Late::SigningUnlock)) {
        assert_unlock_drop(&b.handle, late_unlock.as_ref().unwrap(), Phase::Closed).await;
    } else if let Case::MutualLate(which) = case {
        late::replayed(&a.handle, late_unlock.as_ref().unwrap(), which).await;
    } else if let Some(callback) = late_unlock {
        a = unmatched_unlock(handle, a, &callback, Phase::Closed).await;
        passive_drops(&a.handle, &mut ac, &peer, &channel, Phase::Closed).await;
    }
    mine(handle, Kind::Key).await;
    for c in [&mut ac, &mut bc] {
        terminal(c, channel, None).await;
    }
    for result in [a.finish(deadline()).await, b.finish(deadline()).await] {
        let service::Outcome::Stopped(s) = result.unwrap() else {
            panic!("confirmed")
        };
        assert_eq!(s.reason, Stop::ClosedConfirmed);
        assert_eq!(s.round, 1.into());
    }
}

async fn still_waiting(owner: &service::Handle, ticket: &mut service::Ticket) {
    // Completing a later command on the same mailbox proves that the
    // actor has already handled the second shutdown request.
    owner
        .change_log_keep(32, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(
        ticket.wait(Instant::now()).await,
        Err(service::CommandError::Timeout)
    ));
}

pub(super) async fn queued(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    let first = request(&a.handle, &mut ac, None, 0).await;
    let mut second = a
        .handle
        .mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap();
    still_waiting(&a.handle, &mut second).await;
    submit(&a.handle, Tag::Shutdown, sign(&first, network, false)).await;
    info(&mut bc, "shutdown").await;
    let ack = signing(&mut bc, Tag::ShutdownAck).await;
    phase(&a.handle, Phase::MutualClosing).await;
    still_waiting(&a.handle, &mut second).await;
    let signed = sign(&ack, network, true);
    submit(&b.handle, Tag::ShutdownAck, signed.clone()).await;
    for client in [&mut ac, &mut bc] {
        onchain(client, "close_mutual", &signed).await;
        info(client, "closing").await;
    }
    phase(&a.handle, Phase::MutualClosed).await;
    phase(&b.handle, Phase::MutualClosed).await;
    assert!(matches!(
        second.wait(deadline()).await,
        Err(service::CommandError::UnknownRequest)
    ));
    super::update_service::finish(a, b, 1).await;
}

pub(super) async fn queued_deadline(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    use ae_channels::signing::abort::Code;

    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    let first = request(&a.handle, &mut ac, None, 999).await;
    assert_eq!(first.signed().transaction().view().ttl(), Some(&999.into()));

    // Keep both requests queued behind the local signature. Only the first
    // queued command has a short deadline. Each ticket wait expires earlier.
    tokio::time::pause();
    let delay = Duration::from_secs(1);
    let mut short = a
        .handle
        .mutual_close(
            Options {
                ttl: ae_channels::mutual::Ttl::Absolute(998.into()),
                ..Default::default()
            },
            Block::Hash(Hash256::ZERO),
            Instant::now() + delay,
        )
        .unwrap();
    let mut live = a
        .handle
        .mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap();
    still_waiting(&a.handle, &mut short).await;
    still_waiting(&a.handle, &mut live).await;
    drop(live);
    tokio::time::advance(delay).await;
    tokio::time::resume();

    a.handle
        .abort_signature(Some(Tag::Shutdown), Code::Integer(42), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    info(&mut ac, "aborted_update").await;
    assert!(matches!(
        short.wait(deadline()).await,
        Err(service::CommandError::Timeout)
    ));
    // Only delivery of the owner's final answer consumes the ticket.
    assert!(matches!(
        short.wait(deadline()).await,
        Err(service::CommandError::Completed)
    ));
    let message = ac.recv(deadline()).await.unwrap();
    let Payload::Sign(replayed) = &message.message.info else {
        panic!("expected one replayed shutdown")
    };
    assert_eq!(replayed.tag, Tag::Shutdown);
    assert_eq!(replayed.signed().transaction().view().ttl(), None);
    submit(&a.handle, Tag::Shutdown, sign(replayed, network, false)).await;
    info(&mut bc, "shutdown").await;
    let ack = signing(&mut bc, Tag::ShutdownAck).await;
    let signed = sign(&ack, network, true);
    submit(&b.handle, Tag::ShutdownAck, signed.clone()).await;
    for client in [&mut ac, &mut bc] {
        onchain(client, "close_mutual", &signed).await;
        info(client, "closing").await;
    }
    phase(&a.handle, Phase::MutualClosed).await;
    phase(&b.handle, Phase::MutualClosed).await;
    super::update_service::finish(a, b, 1).await;
}

pub(super) async fn wrong_channel(
    handle: &ae_node::runtime::Handle,
    a: Established,
    b: Established,
) {
    let sender = a.channel.sender().unwrap().clone();
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    sender
        .post(
            &codec::Message::Shutdown(codec::Signed {
                channel_id: &[0xff; 32],
                block_hash: &[0; 32],
                tx: &[],
            }),
            deadline(),
        )
        .unwrap();
    assert!(matches!(
        b.finish(deadline()).await,
        Err(service::Error::NativeException("function_clause"))
    ));
    a.stop();
    assert!(a.finish(deadline()).await.is_err());
}
