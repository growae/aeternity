use super::*;
use ae_channels::{adjustment::Kind as Change, noise::Role};
use ae_node::channels::{
    adjustment::Command, funding_service::Established, update_service as service,
    update_session::Phase, updates::Block,
};

#[path = "adjustment_flow/after_lock.rs"]
mod after_lock;
#[cfg(feature = "test-support")]
#[path = "adjustment_flow/blocked.rs"]
mod blocked;
#[path = "adjustment_flow/peer_history.rs"]
mod peer_history;
#[path = "adjustment_flow/protocol.rs"]
mod protocol;
#[path = "adjustment_flow/shutdown_ack.rs"]
mod shutdown_ack;
#[path = "adjustment_flow/transfer.rs"]
mod transfer;

async fn phase(h: &service::Handle, expected: Phase) {
    within(async {
        while h.status().phase != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn onchain(c: &mut Receiver, expected: &str, signed: &SignedTransaction<ae_tx::Transaction>) {
    let m = c.recv(deadline()).await.unwrap();
    assert!(
        matches!(&m.message.info, Payload::OnChain { transaction, info, .. } if transaction.as_ref() == signed.encode() && info == expected),
        "{:?}",
        m.message
    );
}
async fn info(c: &mut Receiver, expected: &str) {
    assert_eq!(
        c.recv(deadline()).await.unwrap().message.info,
        Payload::Info(expected.into())
    );
}
// The observer must see the exact message the other participant sent, once,
// immediately before the client report. The raw history is newest first.
async fn exchange_history(
    sender: &service::Handle,
    receiver: &service::Handle,
    name: &str,
    reply_tag: Option<Tag>,
) {
    use ae_channels::codec::Message;
    use ae_codec::api::{ApiType, encode};
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    let query = HistoryQuery::new(
        64,
        Some(vec!["snd".into(), "rcv".into()]),
        Some(vec![name.into(), "signed".into()]),
    )
    .unwrap();
    let sent = read_history(sender, query).await;
    let (i, sent_row) = sent
        .entries()
        .iter()
        .enumerate()
        .find(|(_, r)| r.entry.operation == "snd" && r.entry.tag == name)
        .unwrap();
    let HistoryValue::Peer(peer) = sent_row.entry.value.as_ref() else {
        panic!("expected sent adjustment")
    };
    let message = peer.message().unwrap();
    if let Some(tag) = reply_tag {
        let local = &sent.entries()[i + 1].entry;
        assert_eq!(
            (local.operation.as_str(), local.tag.as_str()),
            ("rcv", "signed")
        );
        let HistoryValue::Signature {
            tag: actual,
            transaction,
        } = local.value.as_ref()
        else {
            panic!("expected the local reply before the send")
        };
        assert_eq!(*actual, tag);
        let tx = match &message {
            Message::DepositCreated(m) | Message::WithdrawCreated(m) => {
                assert_eq!(m.updates.len(), 2);
                m.tx
            }
            Message::DepositSigned(m) | Message::WithdrawSigned(m) => m.tx,
            _ => panic!("unexpected adjustment message"),
        };
        assert_eq!(transaction.as_ref(), tx);
        assert_eq!(
            sent.entries()
                .iter()
                .filter(|row| row.entry.value == local.value)
                .count(),
            1
        );
    }
    let query = HistoryQuery::new(
        64,
        Some(vec!["rcv".into(), "rpt".into()]),
        Some(vec![name.into(), "info".into(), "on_chain_tx".into()]),
    )
    .unwrap();
    let received = read_history(receiver, query).await;
    let mut exact = received.entries().iter().enumerate().filter(|(_, row)| {
        row.entry.operation == "rcv"
            && row.entry.tag == name
            && matches!(row.entry.value.as_ref(), HistoryValue::Peer(other) if other == peer)
    });
    let (index, _) = exact
        .next()
        .expect("accepted adjustment in receive history");
    assert!(exact.next().is_none());
    let report = received.entries()[index - 1]
        .entry
        .value
        .as_report()
        .unwrap();
    match &message {
        Message::DepositSigned(m) | Message::WithdrawSigned(m) => {
            assert!(
                matches!(&report.info, Payload::OnChain { transaction, info, .. }
                if info == name && transaction.as_ref() == m.tx)
            );
        }
        _ => assert_eq!(report.info, Payload::Info(name.into())),
    }
    let from: serde_json::Value = serde_json::from_slice(&sent.json(1 << 20).unwrap()).unwrap();
    let to: serde_json::Value = serde_json::from_slice(&received.json(1 << 20).unwrap()).unwrap();
    assert_eq!(from[i]["type"], "send");
    assert_eq!(to[index]["type"], "receive");
    assert_eq!(to[index]["tag"], name);
    assert_eq!(to[index]["info"], from[i]["info"]);
    let twice = |kind, bytes: &[u8]| encode(kind, encode(kind, bytes).as_bytes());
    let data = &to[index]["info"]["data"];
    match message {
        Message::DepositCreated(m) | Message::WithdrawCreated(m) => {
            assert_eq!(data["tx"], twice(ApiType::Transaction, m.tx));
            assert_eq!(data["updates"].as_array().unwrap().len(), m.updates.len());
        }
        Message::DepositSigned(m) | Message::WithdrawSigned(m) => {
            assert_eq!(data["tx"], twice(ApiType::Transaction, m.tx));
        }
        Message::DepositLocked(m) | Message::WithdrawLocked(m) => {
            assert_eq!(data["tx_hash"], twice(ApiType::TxHash, m.data));
        }
        _ => panic!("unexpected adjustment history"),
    }
}

pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    for owner in [&a.handle, &b.handle] {
        owner
            .change_log_keep(64, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
    }
    for (index, (change, first)) in [
        (Change::Deposit, true),
        (Change::Withdraw, true),
        (Change::Deposit, false),
        (Change::Withdraw, false),
    ]
    .into_iter()
    .enumerate()
    {
        let round = index as u64 + 2;
        let (sender, recipient, sc, rc) = if first {
            (&a.handle, &b.handle, &mut ac, &mut bc)
        } else {
            (&b.handle, &a.handle, &mut bc, &mut ac)
        };
        let command = Command {
            kind: change,
            account: None,
            amount: 17.into(),
            metadata: vec![b"owned adjustment".to_vec()].into(),
            options: Default::default(),
            block: Block::Hash(Hash256::ZERO),
        };
        if index == 0 {
            let mut zero = command.clone();
            zero.amount = 0.into();
            assert!(matches!(
                sender
                    .adjustment(zero, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await,
                Err(service::CommandError::UnknownRequest)
            ));
            let mut wide = command.clone();
            wide.metadata = vec![vec![0; 1 << 20]].into();
            assert!(matches!(
                sender.adjustment(wide, deadline()),
                Err(service::CommandError::Capacity)
            ));
        }
        let service::Reply::Prepared(p) = sender
            .adjustment(command, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("prepared")
        };
        let request = signing(sc, change.tag()).await;
        assert_eq!(p.request.signed(), request.signed());
        assert_eq!(request.updates().len(), 2);
        let transaction = request.signed().transaction().clone();
        let mut bytes = network.signing_prefix(false);
        bytes.extend(transaction.encode());
        let owner = if first { payer() } else { responder() };
        let half = SignedTransaction::new(transaction, vec![owner.sign(&bytes)]);
        sender
            .submit_signature(change.tag(), half, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        phase(sender, Phase::AdjustmentHalf).await;
        assert_eq!(sender.status().round, (round - 1).into());
        info(
            rc,
            if change == Change::Deposit {
                "deposit_created"
            } else {
                "withdraw_created"
            },
        )
        .await;
        let request = signing(rc, change.created_tag()).await;
        exchange_history(
            sender,
            recipient,
            change.created_tag().name(),
            Some(change.tag()),
        )
        .await;
        let signed = sign(&request, network, true);
        let held = handle
            .importer()
            .unwrap()
            .service_work_wait(128 << 20)
            .await
            .unwrap();
        let mut receipt = recipient
            .submit_signature(change.created_tag(), signed.clone(), deadline())
            .unwrap();
        assert!(matches!(
            receipt
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        drop(held);
        receipt.wait(deadline()).await.unwrap();
        assert!(matches!(
            receipt.wait(deadline()).await,
            Err(service::CommandError::Completed)
        ));
        onchain(
            sc,
            if change == Change::Deposit {
                "deposit_signed"
            } else {
                "withdraw_signed"
            },
            &signed,
        )
        .await;
        onchain(
            rc,
            if change == Change::Deposit {
                "deposit_created"
            } else {
                "withdraw_created"
            },
            &signed,
        )
        .await;
        phase(sender, Phase::AdjustmentDepth).await;
        phase(recipient, Phase::AdjustmentDepth).await;
        exchange_history(
            recipient,
            sender,
            &format!("{}_signed", change.name()),
            Some(change.created_tag()),
        )
        .await;
        assert_eq!(sender.status().round, (round - 1).into());
        assert_eq!(recipient.status().round, (round - 1).into());
        mine(handle, Kind::Micro).await;
        onchain(sc, "channel_changed", &signed).await;
        onchain(rc, "channel_changed", &signed).await;
        assert_eq!(sender.status().round, (round - 1).into());
        assert_eq!(recipient.status().round, (round - 1).into());
        mine(handle, Kind::Key).await;
        for c in [sc, rc] {
            info(
                c,
                if change == Change::Deposit {
                    "own_deposit_locked"
                } else {
                    "own_withdraw_locked"
                },
            )
            .await;
            info(
                c,
                if change == Change::Deposit {
                    "deposit_locked"
                } else {
                    "withdraw_locked"
                },
            )
            .await;
            let updated = c.recv(deadline()).await.unwrap();
            assert!(
                matches!(&updated.message.info, Payload::Signed(raw) if raw.as_ref() == signed.encode()),
                "{:?}",
                updated.message
            );
        }
        update_service::open(sender, round).await;
        update_service::open(recipient, round).await;
        let locked = format!("{}_locked", change.name());
        exchange_history(sender, recipient, &locked, None).await;
        exchange_history(recipient, sender, &locked, None).await;
    }
    update_service::finish(a, b, 5).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mismatch {
    LockHash,
    LockChannel,
    LockBoth,
    HalfSignedChannel,
    #[cfg(feature = "test-support")]
    ChainChange,
    #[cfg(feature = "test-support")]
    CancelledLockHash,
}

#[derive(Clone, Copy)]
pub(super) enum Trigger {
    UpdateError { other_channel: bool },
    Deposit,
    Shutdown,
    ShutdownError,
}

#[derive(Clone, Copy)]
pub(super) enum CoSign {
    Missing,
    Automatic,
    Attached,
}

#[derive(Clone, Copy)]
pub(super) enum Follow {
    PeerLock { role: Role, signing: CoSign },
    PeerUpdate,
    PeerDeposit,
    PeerWithdraw,
    LocalTransfer,
    LocalDeposit,
    LocalWithdraw,
    Timeout,
}

#[derive(Clone, Copy)]
pub(super) enum Failure {
    Transfer {
        role: Role,
        report: bool,
        keep_running: bool,
    },
    ShutdownAck {
        kind: Change,
        action: Follow,
    },
    ShutdownAfterTransferRejection(Follow),
    ShutdownControl {
        closing: bool,
    },
    Rejections,
    PeerHistory(Change, bool),
    Outer(Change),
    Updates,
    Record(Role, Change, Record),
    Fatal {
        kind: Change,
        mismatch: Mismatch,
        report_error: bool,
        report_info: bool,
    },
    Protocol {
        kind: Change,
        during: Phase,
        debug: bool,
        trigger: Trigger,
    },
    AssumeDepth(Change),
    LateErrors(Change),
    DepthDuringAck {
        kind: Change,
        leave: bool,
    },
    DelayedFunding(Change),
}

#[derive(Clone, Copy)]
pub(super) enum Record {
    LegacyMeta,
    WrongType,
    MissingMeta,
    MissingAmount,
    ExtraMeta,
    ExtraEmptyList,
    ExtraBinaries,
    ExtraList,
    ExtraMixed,
    JoinedMeta,
    ScalarPrefix,
    ShortValue,
    ShortHeader,
    LeadingZero,
    Empty,
}
impl Record {
    pub(super) const SUFFIXES: [Self; 4] = [
        Self::ExtraEmptyList,
        Self::ExtraBinaries,
        Self::ExtraList,
        Self::ExtraMixed,
    ];
    pub(super) const FRAMES: [Self; 6] = [
        Self::JoinedMeta,
        Self::ScalarPrefix,
        Self::ShortValue,
        Self::ShortHeader,
        Self::LeadingZero,
        Self::Empty,
    ];

    pub(super) fn sample(self) -> (Vec<u8>, ae_node::channels::client::ExitReason) {
        use ae_codec::{
            object::{Field, FieldType},
            rlp::{self, Rlp},
        };
        use ae_node::channels::client::ExitReason;
        use ae_tx::channels::{Update, UpdateFieldMismatch};
        let bytes = match self {
            Self::MissingAmount => Update::Deposit {
                from: payer().public_key(),
                amount: 5.into(),
            },
            _ => Update::Meta {
                data: b"prior".to_vec(),
            },
        }
        .encode();
        let Rlp::List(mut fields) = rlp::decode(&bytes).unwrap() else {
            panic!("update record")
        };
        let reason = match self {
            Self::JoinedMeta => {
                // OTP encoded op_meta(<<"prior">>) twice in one update slot.
                assert_eq!(hex::encode(&bytes), "ca82024002857072696f72");
                let pair = bytes.repeat(2);
                let reason = ExitReason::TrailingList(Arc::from(pair.as_slice()));
                assert_eq!(
                    reason.trailing_list_term(),
                    Some(("trailing", fields, pair.as_slice(), bytes.as_slice()))
                );
                return (pair, reason);
            }
            Self::ScalarPrefix => {
                let joined = [&[7][..], bytes.as_slice()].concat();
                let reason = ExitReason::TrailingBinary(Arc::from(joined.as_slice()));
                assert_eq!(
                    reason.trailing_binary_term(),
                    Some(("trailing", &[7][..], joined.as_slice(), bytes.as_slice()))
                );
                return (joined, reason);
            }
            Self::ShortValue => {
                return (
                    vec![0x84, 2, 3],
                    ExitReason::BadmatchBinary(Arc::from([2, 3])),
                );
            }
            Self::ShortHeader => return (vec![0xff], ExitReason::BadmatchBinary(Arc::from([]))),
            Self::LeadingZero => {
                return (
                    vec![0xb8, 0],
                    ExitReason::Exception("leading_zeroes_in_size".into()),
                );
            }
            Self::Empty => return (vec![], ExitReason::Exception("function_clause".into())),
            Self::LegacyMeta => {
                fields[1] = Rlp::Bytes(&[1]);
                ExitReason::Exception("function_clause".into())
            }
            Self::WrongType => {
                let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../ae-channels/tests/fixtures/erlang_channel_funding.json"
                )))
                .unwrap();
                let tx = ae_execution::channels::state::Signed::decode(
                    &hex::decode(fixture["cases"][0]["signed"].as_str().unwrap()).unwrap(),
                )
                .unwrap();
                return (
                    tx.transaction().encode(),
                    ExitReason::Exception("function_clause".into()),
                );
            }
            Self::MissingMeta | Self::MissingAmount => {
                fields.pop().unwrap();
                let (name, kind) = if matches!(self, Self::MissingMeta) {
                    ("data", FieldType::Binary)
                } else {
                    ("amount", FieldType::Integer)
                };
                ExitReason::IllegalTemplateOrValues(Arc::new(UpdateFieldMismatch::Missing(vec![
                    Field {
                        name: name.into(),
                        kind,
                    },
                ])))
            }
            Self::ExtraEmptyList | Self::ExtraBinaries | Self::ExtraList | Self::ExtraMixed => {
                // One list containing exactly the values left by the native
                // metadata template, after the "prior" field was consumed.
                let suffix = match self {
                    Self::ExtraEmptyList => "c1c0",
                    Self::ExtraBinaries => "c20506",
                    Self::ExtraList => "c3c20102",
                    Self::ExtraMixed => "cc846d656d6f80c5c3820304c0",
                    _ => unreachable!(),
                };
                let encoded = hex::decode(suffix).unwrap();
                let Rlp::List(values) = rlp::decode(&encoded).unwrap() else {
                    unreachable!()
                };
                fields.extend(values);
                let record = rlp::encode_list(&fields);
                return (
                    record,
                    ExitReason::IllegalTemplateOrValues(Arc::new(
                        UpdateFieldMismatch::ExtraValues(encoded),
                    )),
                );
            }
            Self::ExtraMeta => {
                fields.push(Rlp::Bytes(&[5]));
                ExitReason::IllegalTemplateOrValues(Arc::new(UpdateFieldMismatch::ExtraBinary(
                    vec![5],
                )))
            }
        };
        (rlp::encode(&Rlp::List(fields)), reason)
    }
}

#[tokio::test]
async fn nested_update_suffix_survives_adjustment_termination_in_both_roles() {
    for role in [Role::Initiator, Role::Responder] {
        for kind in [Change::Deposit, Change::Withdraw] {
            for record in Record::SUFFIXES {
                super::run(super::Case::AdjustmentFailure(Failure::Record(
                    role, kind, record,
                )))
                .await;
            }
        }
    }
}

#[tokio::test]
async fn peer_adjustment_update_frames_preserve_native_exit_and_history() {
    for role in [Role::Initiator, Role::Responder] {
        for kind in [Change::Deposit, Change::Withdraw] {
            for record in Record::FRAMES {
                super::run(super::Case::AdjustmentFailure(Failure::Record(
                    role, kind, record,
                )))
                .await;
            }
        }
    }
}

#[tokio::test]
async fn open_adjustment_update_records_preserve_the_previous_history_and_exact_reason() {
    for role in [Role::Initiator, Role::Responder] {
        for kind in [Change::Deposit, Change::Withdraw] {
            for record in [
                Record::LegacyMeta,
                Record::WrongType,
                Record::MissingMeta,
                Record::MissingAmount,
                Record::ExtraMeta,
            ] {
                super::run(super::Case::AdjustmentFailure(Failure::Record(
                    role, kind, record,
                )))
                .await;
            }
        }
    }
}

#[tokio::test]
async fn delayed_funding_lock_waits_for_adjustment_recovery_before_discard() {
    for kind in [Change::Deposit, Change::Withdraw] {
        super::run(super::Case::AdjustmentFailure(Failure::DelayedFunding(
            kind,
        )))
        .await;
    }
}

#[tokio::test]
async fn late_peer_errors_preserve_deposit_depth_and_recover_on_matching_rejection() {
    super::run(super::Case::AdjustmentFailure(Failure::LateErrors(
        Change::Deposit,
    )))
    .await;
}

#[tokio::test]
async fn late_peer_errors_preserve_withdraw_depth_and_recover_on_matching_rejection() {
    super::run(super::Case::AdjustmentFailure(Failure::LateErrors(
        Change::Withdraw,
    )))
    .await;
}

#[tokio::test]
async fn recovered_depth_waits_for_update_ack_and_replays_once() {
    for kind in [Change::Deposit, Change::Withdraw] {
        super::run(super::Case::AdjustmentFailure(Failure::DepthDuringAck {
            kind,
            leave: false,
        }))
        .await;
    }
}

#[tokio::test]
async fn recovered_depth_waits_for_leave_ack_across_handoff() {
    for kind in [Change::Deposit, Change::Withdraw] {
        super::run(super::Case::AdjustmentFailure(Failure::DepthDuringAck {
            kind,
            leave: true,
        }))
        .await;
    }
}

async fn error_history(handle: &service::Handle) -> ae_node::channels::client::HistorySnapshot {
    let tags = [
        "update_error",
        "deposit_error",
        "withdraw_error",
        "shutdown_error",
    ];
    let query = ae_node::channels::client::HistoryQuery::new(
        64,
        None,
        Some(tags.into_iter().map(String::from).collect()),
    )
    .unwrap();
    read_history(handle, query).await
}

async fn read_history(
    handle: &service::Handle,
    query: ae_node::channels::client::HistoryQuery,
) -> ae_node::channels::client::HistorySnapshot {
    let service::Reply::History(history) = handle
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("peer history")
    };
    history
}

async fn funding_lock_history(
    handle: &service::Handle,
    locked: &ae_channels::codec::Message<'_>,
    recovered: bool,
) {
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    let query = HistoryQuery::new(
        2,
        Some(vec!["drop".into()]),
        Some(vec![locked.name().into()]),
    )
    .unwrap();
    let history = read_history(handle, query).await;
    assert_eq!(history.entries().len(), usize::from(recovered));
    if recovered {
        let HistoryValue::Peer(peer) = history.entries()[0].entry.value.as_ref() else {
            panic!("discarded funding lock")
        };
        assert_eq!(&peer.message().unwrap(), locked);
    }
}

async fn barrier(
    sender: &ae_channels::noise::session::Sender,
    client: &mut Receiver,
    channel: &[u8; 32],
) {
    use ae_channels::codec::Message;
    // A message on the same ordered stream proves that the preceding frames were consumed.
    sender
        .try_send(
            &Message::Inband {
                channel_id: channel,
                from: responder().public_key().as_ref(),
                to: payer().public_key().as_ref(),
                info: b"after peer frames",
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let barrier = client.recv(deadline()).await.unwrap();
    assert!(
        matches!(&barrier.message.info, Payload::Message{info,..} if info.as_ref() == b"after peer frames")
    );
}

async fn late_errors(
    handle: &service::Handle,
    client: &mut Receiver,
    sender: &ae_channels::noise::session::Sender,
    channel: &[u8; 32],
    depth: Option<Change>,
) {
    use ae_channels::codec::{Message, Rejected};
    use ae_node::channels::client::HistoryValue;
    let previous = error_history(handle).await.entries().len();
    let rejected = |code: u16| Rejected {
        channel_id: channel,
        round: 999.into(),
        error_code: code.into(),
    };
    let mut other = *channel;
    other[0] ^= 1;
    let mut cases = vec![
        (Message::UpdateError(rejected(2)), false),
        (Message::DepositError(rejected(2)), depth.is_some()),
        (Message::WithdrawError(rejected(2)), depth.is_some()),
    ];
    match depth {
        None => cases.extend([
            (
                Message::UpdateError(Rejected {
                    channel_id: &other,
                    ..rejected(2)
                }),
                true,
            ),
            (Message::UpdateError(rejected(42)), true),
            (Message::DepositError(rejected(5)), true),
            (Message::WithdrawError(rejected(1)), true),
            (Message::ShutdownError(rejected(2)), true),
        ]),
        Some(Change::Deposit) => cases.extend([
            (Message::DepositError(rejected(42)), true),
            (Message::WithdrawError(rejected(5)), true),
        ]),
        Some(Change::Withdraw) => cases.extend([
            (Message::WithdrawError(rejected(42)), true),
            (Message::DepositError(rejected(5)), true),
        ]),
    }
    for (message, _) in &cases {
        sender
            .try_send(message, deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    barrier(sender, client, channel).await;
    assert_eq!(
        handle.status().phase,
        if depth.is_some() {
            Phase::AdjustmentDepth
        } else {
            Phase::Open
        }
    );
    assert_eq!(handle.status().round, 1.into());
    let history = error_history(handle).await;
    let expected: Vec<_> = cases
        .iter()
        .rev()
        .filter_map(|(msg, logged)| logged.then_some(msg))
        .collect();
    assert_eq!(history.entries().len(), previous + expected.len());
    for (actual, message) in history.entries().iter().zip(expected) {
        assert_eq!(actual.entry.operation, "drop");
        assert_eq!(actual.entry.tag, message.name());
        let HistoryValue::Peer(peer) = actual.entry.value.as_ref() else {
            panic!("peer error")
        };
        assert_eq!(&peer.message().unwrap(), message);
        assert_eq!(
            peer.encoded().unwrap(),
            message.encode(Default::default()).unwrap()
        );
    }
    // Native fold_history ignores drops after applying its query and count.
    assert_eq!(history.json(4096).unwrap(), b"[]");
}

async fn pool_rejection_history(owner: &service::Handle, other: &service::Handle, kind: Change) {
    use ae_node::channels::client::{Event, HistoryFormatError, HistoryQuery, HistoryValue};
    let error = format!("{}_error", kind.name());
    let ack = format!("{}_signed", kind.name());
    let query = HistoryQuery::new(
        4,
        Some(vec!["snd".into(), "rcv".into(), "rpt".into()]),
        Some(vec![ack.clone(), error.clone(), "conflict".into()]),
    )
    .unwrap();
    let log = read_history(owner, query).await;
    let rows = log.entries();
    assert_eq!(
        rows.iter()
            .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [
            ("snd", error.as_str()),
            ("rpt", "conflict"),
            ("rcv", error.as_str()),
            ("rcv", ack.as_str()),
        ]
    );
    assert!(matches!(
        rows[3].entry.value.as_ref(),
        HistoryValue::Peer(_)
    ));
    assert_eq!(
        rows[2].entry.value.as_ref(),
        &HistoryValue::Event(Event::AdjustmentRejected(kind))
    );
    assert!(matches!(
        log.json(1 << 20),
        Err(HistoryFormatError::NativeCase)
    ));
    drop(log);

    // Excluding the received atom lets the ordinary sent map render.
    let sent = HistoryQuery::from_params(&serde_json::json!({"n": 1, "type": ["snd"]})).unwrap();
    let log = read_history(owner, sent).await;
    let json: serde_json::Value = serde_json::from_slice(&log.json(4096).unwrap()).unwrap();
    assert_eq!(json[0]["type"], "send");
    assert_eq!(json[0]["tag"], error);
    assert_eq!(json[0]["info"]["error_code"], 5);
    assert_eq!(json[0]["info"]["round"], 1);
    drop(log);

    // The counterparty sees a peer rejection while waiting for depth.
    // Its conflict and recovery map have no local pool failure between them
    // and its earlier on-chain report.
    let query = HistoryQuery::new(
        3,
        Some(vec!["snd".into(), "rcv".into(), "rpt".into()]),
        Some(vec![error.clone(), "conflict".into(), "on_chain_tx".into()]),
    )
    .unwrap();
    let log = read_history(other, query).await;
    assert_eq!(
        log.entries()
            .iter()
            .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [
            ("snd", error.as_str()),
            ("rpt", "conflict"),
            ("rpt", "on_chain_tx")
        ]
    );
    log.json(1 << 20).unwrap();
}

async fn resume_at_depth(
    handle: &ae_node::runtime::Handle,
    owner: service::Running,
    channel: [u8; 32],
    kind: Change,
    signed: &SignedTransaction<ae_tx::Transaction>,
) -> service::Running {
    use ae_node::channels::{funding::Event, watcher::Notification};
    let mut handoff = super::chain_events::take(owner).await;
    mine(handle, Kind::Key).await;
    // Take the actual callback and resume with it first in the inbox, so the
    // subsequent history command cannot race the watcher.
    let event = handoff.session.next_event(deadline()).await.unwrap();
    assert!(matches!(&event, Event::Chain(Notification::MinimumDepth {
        channel: id, transaction: Some(hash), tag
    }) if *id == channel && *hash == signed.hash() && tag == kind.name()));
    handoff.reason = service::Reason::Event(event);
    handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap()
}

async fn late_depth_after_rejection(
    handle: &ae_node::runtime::Handle,
    owner: service::Running,
    client: &mut Receiver,
    channel: [u8; 32],
    kind: Change,
    signed: &SignedTransaction<ae_tx::Transaction>,
) -> service::Running {
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    // The local pool already accepted the signed adjustment. A peer's
    // rejection rolled back the pending update but left the watcher running.
    mine(handle, Kind::Micro).await;
    onchain(client, "channel_changed", signed).await;
    let query = HistoryQuery::new(128, None, None).unwrap();
    let before = read_history(&owner.handle, query.clone()).await;
    let owner = resume_at_depth(handle, owner, channel, kind, signed).await;
    let after = read_history(&owner.handle, query).await;
    assert_eq!(
        after.entries().len(),
        before.entries().len() + 1,
        "missing late {} depth",
        kind.name()
    );
    let (first, previous) = after.entries().split_first().unwrap();
    assert_eq!(first.entry.operation, "drop");
    assert_eq!(first.entry.tag, "minimum_depth_achieved");
    assert_eq!(
        first.entry.value.as_ref(),
        &HistoryValue::DroppedDepth {
            channel_id: channel,
            transaction: Some(signed.hash()),
            tag: kind.name().into(),
        }
    );
    assert_eq!(previous, before.entries());
    let latest = read_history(&owner.handle, HistoryQuery::new(1, None, None).unwrap()).await;
    assert_eq!(latest.json(4096).unwrap(), b"[]");
    update_service::open(&owner.handle, 1).await;
    assert!(matches!(
        client.recv(Instant::now()).await,
        Err(ae_node::channels::client::Error::Timeout)
    ));
    owner
}

async fn depth_during_ack(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (owner, client): (service::Running, &mut Receiver),
    (remote, sender): (
        &mut ae_node::channels::update_session::Session,
        &ae_channels::noise::session::Sender,
    ),
    (channel, kind, signed): ([u8; 32], Change, &SignedTransaction<ae_tx::Transaction>),
    leave: bool,
) {
    use ae_channels::codec::{Message, Rejected};
    use ae_node::channels::{
        client::{HistoryQuery, HistoryValue},
        update_session::Stop,
    };
    owner
        .handle
        .change_log_keep(64, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    mine(handle, Kind::Micro).await;
    onchain(client, "channel_changed", signed).await;
    let waiting = if leave {
        owner
            .handle
            .leave(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        assert!(
            matches!(peer(remote).await.message().unwrap(), Message::Leave { channel_id } if channel_id == channel)
        );
        Phase::AwaitingLeaveAck
    } else {
        owner
            .handle
            .update(
                update_service::transfer(),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(client, Tag::Update).await;
        submit(&owner.handle, Tag::Update, sign(&request, network, false)).await;
        assert!(matches!(
            peer(remote).await.message().unwrap(),
            Message::Update(_)
        ));
        Phase::AwaitingAck
    };
    phase(&owner.handle, waiting).await;
    let query = HistoryQuery::new(128, None, None).unwrap();
    let before = read_history(&owner.handle, query.clone()).await;
    let mut owner = resume_at_depth(handle, owner, channel, kind, signed).await;
    let held = read_history(&owner.handle, query.clone()).await;
    assert_eq!(owner.handle.status().phase, waiting);
    assert_eq!(held.entries(), before.entries());
    drop(held);
    // A second handoff must retain exactly one deferred callback without
    // replaying it while the state remains unchanged.
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let handoff = owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert_eq!(
        handoff.session.pending_inputs(),
        1,
        "lost {} depth in {waiting:?}",
        kind.name()
    );
    let stable = handoff.session.state().latest_signed().unwrap().1.encode();
    let mut owner = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    if leave {
        sender
            .post(
                &Message::LeaveAck {
                    channel_id: &channel,
                },
                deadline(),
            )
            .unwrap();
        let report = client.recv(deadline()).await.unwrap();
        assert_eq!(report.message.tag, "leave");
        assert!(matches!(&report.message.info, Payload::Signed(raw) if raw.as_ref() == stable));
        let service::Outcome::Stopped(stopped) = owner.finish(deadline()).await.unwrap() else {
            panic!("leave did not finish")
        };
        assert_eq!(stopped.reason, Stop::Leave);
        assert_eq!(stopped.round, 1.into());
        return;
    }
    sender
        .post(
            &Message::UpdateError(Rejected {
                channel_id: &channel,
                round: 1.into(),
                error_code: 2.into(),
            }),
            deadline(),
        )
        .unwrap();
    conflict(client, 2, 1).await;
    update_service::open(&owner.handle, 1).await;
    let after = read_history(&owner.handle, query).await;
    let (rows, previous) = after.entries().split_at(3);
    assert_eq!(previous, before.entries());
    assert_eq!(
        rows.iter()
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [
            ("drop", "minimum_depth_achieved"),
            ("rpt", "conflict"),
            ("rcv", "update_error")
        ]
    );
    assert_eq!(
        rows[0].entry.value.as_ref(),
        &HistoryValue::DroppedDepth {
            channel_id: channel,
            transaction: Some(signed.hash()),
            tag: kind.name().into(),
        }
    );
    let done = super::chain_events::take(owner).await;
    assert_eq!(
        done.session.state().latest_signed().unwrap().1.encode(),
        stable
    );
    done.session.shutdown().await;
}

async fn matching_rejection(handle: &service::Handle, channel: &[u8; 32], kind: Change) {
    use ae_channels::codec::{Message, Rejected};
    use ae_node::channels::client::HistoryValue;
    let expected = Rejected {
        channel_id: channel,
        round: 1.into(),
        error_code: 5.into(),
    };
    let expected = match kind {
        Change::Deposit => Message::DepositError(expected),
        Change::Withdraw => Message::WithdrawError(expected),
    };
    let history = error_history(handle).await;
    let first = &history.entries()[0].entry;
    assert_eq!(first.operation, "snd");
    assert_eq!(first.tag, expected.name());
    let HistoryValue::Peer(peer) = first.value.as_ref() else {
        panic!("recovery error")
    };
    assert_eq!(peer.message().unwrap(), expected);
    assert_eq!(
        peer.encoded().unwrap(),
        expected.encode(Default::default()).unwrap()
    );
    let json: serde_json::Value = serde_json::from_slice(&history.json(4096).unwrap()).unwrap();
    assert_eq!(json.as_array().unwrap().len(), 1);
    assert_eq!(json[0]["type"], "send");
    assert_eq!(json[0]["tag"], expected.name());
    assert_eq!(json[0]["info"]["error_code"], 5);
    assert_eq!(json[0]["info"]["round"], 1);
}

#[tokio::test]
async fn assumed_deposit_after_peer_rejection_has_no_current_watch() {
    super::run(super::Case::AdjustmentFailure(Failure::AssumeDepth(
        Change::Deposit,
    )))
    .await;
}
#[tokio::test]
async fn assumed_withdraw_after_peer_rejection_terminates_with_native_bad_action() {
    super::run(super::Case::AdjustmentFailure(Failure::AssumeDepth(
        Change::Withdraw,
    )))
    .await;
}
fn command(kind: Change, nonce: Option<u64>) -> Command {
    let mut options = ae_channels::adjustment::Options::default();
    options.pricing.nonce = nonce.map(Into::into);
    Command {
        kind,
        account: None,
        amount: 17.into(),
        metadata: Arc::from([]),
        options,
        block: Block::Hash(Hash256::ZERO),
    }
}
pub(super) async fn prepare(
    h: &service::Handle,
    c: &mut Receiver,
    kind: Change,
    nonce: Option<u64>,
) -> Arc<ae_channels::signing::Request> {
    let service::Reply::Prepared(p) = h
        .adjustment(command(kind, nonce), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("prepared")
    };
    let r = signing(c, kind.tag()).await;
    assert_eq!(r.signed(), p.request.signed());
    r
}
async fn submit(h: &service::Handle, tag: Tag, signed: SignedTransaction<ae_tx::Transaction>) {
    h.submit_signature(tag, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
}
async fn reject(h: &service::Handle, tag: Tag, code: u16) {
    h.reject_signature(tag, code, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
}
async fn conflict(c: &mut Receiver, code: u16, round: u64) {
    let m = c.recv(deadline()).await.unwrap();
    assert!(
        matches!(&m.message.info, Payload::Conflict { code: actual, round: actual_round, .. } if *actual == code && *actual_round == round.into()),
        "expected conflict code {code}, round {round}: {:?}",
        m.message
    );
}
async fn quiet(c: &mut Receiver) {
    assert!(
        c.recv(Instant::now() + Duration::from_millis(10))
            .await
            .is_err()
    );
}
async fn peer(
    b: &mut ae_node::channels::update_session::Session,
) -> ae_channels::noise::session::Received {
    loop {
        if let ae_node::channels::funding::Event::Peer(frame) =
            b.next_event(deadline()).await.unwrap()
        {
            return frame;
        }
    }
}
pub(super) async fn failure(
    case: Failure,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b): (Established, Established),
    (mut ac, mut bc): (Receiver, Receiver),
    funding_error: Option<Arc<ae_channels::client::Report<Payload>>>,
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    use ae_channels::codec;
    let channel = a.channel.id();
    // Build each large scenario inside the boxed helper. Constructing
    // the futures inline reserves stack even for unrelated match arms.
    if let Failure::PeerHistory(kind, receipt_only) = case {
        return super::boxed_case(|| {
            peer_history::run(kind, receipt_only, handle, network, (a, b, ac, bc))
        })
        .await;
    }
    let reversed = matches!(
        case,
        Failure::Record(Role::Responder, ..)
            | Failure::Transfer {
                role: Role::Responder,
                ..
            }
            | Failure::ShutdownAck {
                action: Follow::PeerLock {
                    role: Role::Responder,
                    ..
                },
                ..
            }
    );
    let (a, b) = if reversed {
        std::mem::swap(&mut ac, &mut bc);
        (b, a)
    } else {
        (a, b)
    };
    let temporary = matches!(case, Failure::DelayedFunding(_))
        .then(|| b.channel.negotiation().temporary_id().unwrap());
    let delayed = temporary.as_ref().map(|id| codec::Message::FundingLocked {
        temporary_channel_id: id,
        channel_id: &channel,
    });
    let from_b = b.channel.sender().unwrap().clone();
    let local = matches!(case, Failure::Fatal { .. }).then(|| a.channel.sender().unwrap());
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    if matches!(case, Failure::Rejections) {
        let b = handle.start_channel_updates(b, Default::default()).unwrap();
        for kind in [Change::Deposit, Change::Withdraw] {
            let r = prepare(&a.handle, &mut ac, kind, None).await;
            let empty = SignedTransaction::new(r.signed().transaction().clone(), vec![]);
            assert!(
                a.handle
                    .submit_signature(kind.tag(), empty, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .is_err()
            );
            info(&mut ac, "bad_signature").await;
            conflict(&mut ac, 1, 1).await;
            update_service::open(&a.handle, 1).await;
            quiet(&mut bc).await;
            prepare(&a.handle, &mut ac, kind, None).await;
            reject(&a.handle, kind.tag(), 42).await;
            conflict(&mut ac, 42, 1).await;
            update_service::open(&a.handle, 1).await;
            quiet(&mut bc).await;
            prepare(&a.handle, &mut ac, kind, None).await;
            assert!(matches!(
                a.handle
                    .adjustment(command(kind, None), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap(),
                service::Reply::Conflict
            ));
            conflict(&mut ac, 2, 1).await;
            update_service::open(&a.handle, 1).await;
            quiet(&mut bc).await;
            let r = prepare(&a.handle, &mut ac, kind, None).await;
            submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
            info(
                &mut bc,
                if kind == Change::Deposit {
                    "deposit_created"
                } else {
                    "withdraw_created"
                },
            )
            .await;
            signing(&mut bc, kind.created_tag()).await;
            reject(&b.handle, kind.created_tag(), 42).await;
            conflict(&mut bc, 42, 1).await;
            conflict(&mut ac, 42, 1).await;
            update_service::open(&a.handle, 1).await;
            update_service::open(&b.handle, 1).await;
            let r = prepare(&a.handle, &mut ac, kind, Some(1)).await;
            submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
            info(
                &mut bc,
                if kind == Change::Deposit {
                    "deposit_created"
                } else {
                    "withdraw_created"
                },
            )
            .await;
            let r = signing(&mut bc, kind.created_tag()).await;
            let signed = sign(&r, network, true);
            submit(&b.handle, kind.created_tag(), signed.clone()).await;
            onchain(
                &mut bc,
                if kind == Change::Deposit {
                    "deposit_created"
                } else {
                    "withdraw_created"
                },
                &signed,
            )
            .await;
            conflict(&mut ac, 5, 1).await;
            conflict(&mut bc, 5, 1).await;
            update_service::open(&a.handle, 1).await;
            update_service::open(&b.handle, 1).await;
            pool_rejection_history(&a.handle, &b.handle, kind).await;
        }
        // Inject an arbitrary peer fallback round last: the real recipient's
        // later rejection must not race the next adjustment's Half phase.
        let kind = Change::Withdraw;
        let r = prepare(&a.handle, &mut ac, kind, None).await;
        submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
        info(&mut bc, "withdraw_created").await;
        signing(&mut bc, kind.created_tag()).await;
        from_b
            .post(
                &codec::Message::WithdrawError(codec::Rejected {
                    channel_id: &channel,
                    round: 999.into(),
                    error_code: 42.into(),
                }),
                deadline(),
            )
            .unwrap();
        conflict(&mut ac, 42, 999).await;
        reject(&b.handle, kind.created_tag(), 42).await;
        conflict(&mut bc, 42, 1).await;
        update_service::open(&a.handle, 1).await;
        update_service::open(&b.handle, 1).await;
        update_service::finish(a, b, 1).await;
        return;
    }
    let mut b = b.updates(handle, Default::default()).unwrap();
    match case {
        Failure::Transfer { role, report, .. } => {
            super::boxed_case(|| {
                transfer::exercise(&mut a, &mut b, &mut ac, &from_b, &channel, role, report)
            })
            .await;
        }
        Failure::ShutdownAfterTransferRejection(action) => {
            super::boxed_case(|| shutdown_ack::reject_transfer(&a.handle)).await;
            super::boxed_case(|| {
                shutdown_ack::recover(network, &mut a, &mut b, &mut ac, &from_b, &channel, action)
            })
            .await;
        }
        Failure::ShutdownControl { closing } => {
            super::boxed_case(|| {
                shutdown_ack::control(
                    handle,
                    network,
                    (&mut a, &mut ac),
                    &mut b,
                    &from_b,
                    &channel,
                    closing,
                )
            })
            .await;
        }
        Failure::Outer(kind) => {
            let created = codec::Created {
                channel_id: &[255; 32],
                block_hash: &[0; 32],
                tx: &[],
                updates: vec![],
            };
            from_b
                .post(
                    &if kind == Change::Deposit {
                        codec::Message::DepositCreated(created)
                    } else {
                        codec::Message::WithdrawCreated(created)
                    },
                    deadline(),
                )
                .unwrap();
            if kind == Change::Withdraw {
                conflict(&mut ac, 2, 1).await;
                assert!(matches!(
                    peer(&mut b).await.message().unwrap(),
                    codec::Message::WithdrawError(_)
                ));
                update_service::open(&a.handle, 1).await;
                let r = prepare(&a.handle, &mut ac, kind, None).await;
                submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
                assert!(matches!(
                    peer(&mut b).await.message().unwrap(),
                    codec::Message::WithdrawCreated(_)
                ));
                let signed = codec::Signed {
                    channel_id: &[255; 32],
                    block_hash: &[0; 32],
                    tx: &[],
                };
                from_b
                    .post(&codec::Message::WithdrawSigned(signed), deadline())
                    .unwrap();
                conflict(&mut ac, 2, 1).await;
                assert!(matches!(
                    peer(&mut b).await.message().unwrap(),
                    codec::Message::WithdrawError(_)
                ));
                update_service::open(&a.handle, 1).await;
                a.stop();
                assert!(a.finish(deadline()).await.is_err());
            } else {
                assert!(matches!(
                    a.finish(deadline()).await,
                    Err(service::Error::NativeException("function_clause"))
                ));
            }
        }
        Failure::Record(_, kind, record) => {
            use ae_node::channels::{
                client::{self, HistoryQuery},
                update_session,
            };
            let before = read_history(&a.handle, HistoryQuery::new(64, None, None).unwrap()).await;
            let (record, expected) = record.sample();
            let valid = ae_tx::channels::Update::Meta {
                data: b"prior".to_vec(),
            }
            .encode();
            let previous = b.state().latest_signed().unwrap().1.encode();
            let proposal = codec::Created {
                channel_id: &channel,
                block_hash: &[0; 32],
                tx: &previous,
                updates: vec![&valid, &record],
            };
            let message = match kind {
                Change::Deposit => codec::Message::DepositCreated(proposal),
                Change::Withdraw => codec::Message::WithdrawCreated(proposal),
            };
            initial_funding::send(&from_b, &message).await;
            let Err(service::Error::Round(error)) = a.finish(deadline()).await else {
                panic!("expected adjustment record exception")
            };
            assert!(
                matches!(error.as_ref(), update_session::Error::AdjustmentException(actual) if actual == &expected)
            );
            let died = ac.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, Some(channel));
            assert_eq!(died.info, Payload::Died(expected));
            let debug = ac.recv(deadline()).await.unwrap().message;
            let Payload::Log(entries) = &debug.info else {
                panic!("terminal log")
            };
            assert_eq!(entries.as_ref(), before.entries());
            assert!(matches!(
                ac.recv(deadline()).await,
                Err(client::Error::Closed)
            ));
        }
        Failure::Updates => {
            from_b
                .post(
                    &codec::Message::DepositCreated(codec::Created {
                        channel_id: &channel,
                        block_hash: &[0; 32],
                        tx: &[],
                        updates: vec![&[255]],
                    }),
                    deadline(),
                )
                .unwrap();
            let Err(service::Error::Round(error)) = a.finish(deadline()).await else {
                panic!("expected the update decoder to terminate before transaction validation")
            };
            assert!(matches!(error.as_ref(),
                ae_node::channels::update_session::Error::AdjustmentException(reason)
                if reason.badmatch_binary_term()==Some(("badmatch",&[][..]))
            ));
        }
        Failure::Protocol {
            during: Phase::Open,
            ..
        } => {
            super::boxed_case(|| {
                protocol::terminal(&mut a, &mut b, &mut ac, &from_b, &channel, case, network)
            })
            .await;
        }
        Failure::Fatal { kind, .. }
        | Failure::Protocol { kind, .. }
        | Failure::ShutdownAck { kind, .. }
        | Failure::AssumeDepth(kind)
        | Failure::LateErrors(kind)
        | Failure::DepthDuringAck { kind, .. }
        | Failure::DelayedFunding(kind) => {
            if matches!(case, Failure::LateErrors(_)) {
                a.handle
                    .change_log_keep(64, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap();
                late_errors(&a.handle, &mut ac, &from_b, &channel, None).await;
            }
            let r = prepare(&a.handle, &mut ac, kind, None).await;
            let half = if reversed {
                let tx = r.signed().transaction().clone();
                let mut bytes = network.signing_prefix(false);
                bytes.extend(tx.encode());
                SignedTransaction::new(tx, vec![responder().sign(&bytes)])
            } else {
                sign(&r, network, false)
            };
            submit(&a.handle, kind.tag(), half).await;
            let frame = peer(&mut b).await;
            match (kind, frame.message().unwrap()) {
                (Change::Deposit, codec::Message::DepositCreated(m))
                | (Change::Withdraw, codec::Message::WithdrawCreated(m)) => {
                    assert_eq!(m.channel_id, channel);
                }
                _ => panic!("unexpected adjustment proposal"),
            }
            drop(frame);
            if matches!(
                case,
                Failure::Protocol {
                    during: Phase::AdjustmentHalf,
                    ..
                }
            ) {
                super::boxed_case(|| {
                    protocol::terminal(&mut a, &mut b, &mut ac, &from_b, &channel, case, network)
                })
                .await;
                b.shutdown().await;
                return;
            }
            let mut other = channel;
            other[0] ^= 1;
            if matches!(
                case,
                Failure::Fatal {
                    mismatch: Mismatch::HalfSignedChannel,
                    ..
                }
            ) {
                phase(&a.handle, Phase::AdjustmentHalf).await;
                #[cfg(feature = "test-support")]
                if let Some(gate) = gate {
                    return super::boxed_case(|| {
                        blocked::run(
                            handle,
                            gate,
                            case,
                            (a, b, ac),
                            (local.unwrap(), from_b),
                            channel,
                            None,
                        )
                    })
                    .await;
                }
                let rejection = codec::Rejected {
                    channel_id: &other,
                    round: 999.into(),
                    error_code: 2.into(),
                };
                let message = match kind {
                    Change::Deposit => codec::Message::DepositError(rejection),
                    Change::Withdraw => codec::Message::WithdrawError(rejection),
                };
                from_b.post(&message, deadline()).unwrap();
                terminal(&mut a, &mut b, &mut ac, channel, case, None, funding_error).await;
                assert!(!local.unwrap().is_running());
                b.shutdown().await;
                return;
            }
            let signed = sign(&r, network, true);
            let bytes = signed.encode();
            let ack = codec::Signed {
                channel_id: &channel,
                block_hash: &[255; 32],
                tx: &bytes,
            };
            from_b
                .post(
                    &if kind == Change::Deposit {
                        codec::Message::DepositSigned(ack)
                    } else {
                        codec::Message::WithdrawSigned(ack)
                    },
                    deadline(),
                )
                .unwrap();
            onchain(
                &mut ac,
                if kind == Change::Deposit {
                    "deposit_signed"
                } else {
                    "withdraw_signed"
                },
                &signed,
            )
            .await;
            phase(&a.handle, Phase::AdjustmentDepth).await;
            // This peer reports a different block hash from our local request.
            // The receive log must preserve the received bytes.
            let query = ae_node::channels::client::HistoryQuery::new(
                2,
                Some(vec!["rcv".into()]),
                Some(vec![format!("{}_signed", kind.name())]),
            )
            .unwrap();
            let log = read_history(&a.handle, query).await;
            assert_eq!(log.entries().len(), 1);
            let ae_node::channels::client::HistoryValue::Peer(message) =
                log.entries()[0].entry.value.as_ref()
            else {
                panic!("received adjustment reply")
            };
            let received = match message.message().unwrap() {
                codec::Message::DepositSigned(m) | codec::Message::WithdrawSigned(m) => m,
                _ => panic!("expected signed adjustment"),
            };
            assert_eq!(received.channel_id, channel);
            assert_eq!(received.block_hash, &[255; 32]);
            assert_eq!(received.tx, bytes.as_slice());
            drop(log);
            if matches!(case, Failure::Protocol { .. } | Failure::ShutdownAck { .. }) {
                if matches!(
                    case,
                    Failure::Protocol {
                        during: Phase::AdjustmentLocked,
                        ..
                    } | Failure::ShutdownAck { .. }
                ) {
                    mine(handle, Kind::Micro).await;
                    onchain(&mut ac, "channel_changed", &signed).await;
                    mine(handle, Kind::Key).await;
                    info(&mut ac, &format!("own_{}_locked", kind.name())).await;
                    let frame = peer(&mut b).await;
                    let lock = match (kind, frame.message().unwrap()) {
                        (Change::Deposit, codec::Message::DepositLocked(lock))
                        | (Change::Withdraw, codec::Message::WithdrawLocked(lock)) => lock,
                        _ => panic!("expected local adjustment lock"),
                    };
                    assert_eq!(lock.channel_id, channel);
                    assert_eq!(lock.data, signed.hash().0);
                }
                if let Failure::ShutdownAck {
                    action: Follow::PeerLock { role, signing },
                    ..
                } = case
                {
                    super::boxed_case(|| {
                        after_lock::check(
                            handle,
                            network,
                            (role, kind, signing),
                            (a, ac),
                            (&mut b, &from_b),
                            (channel, signed),
                        )
                    })
                    .await;
                } else if let Failure::ShutdownAck { action, .. } = case {
                    phase(&a.handle, Phase::AdjustmentLocked).await;
                    super::boxed_case(|| {
                        shutdown_ack::recover(
                            network, &mut a, &mut b, &mut ac, &from_b, &channel, action,
                        )
                    })
                    .await;
                } else {
                    super::boxed_case(|| {
                        protocol::terminal(
                            &mut a, &mut b, &mut ac, &from_b, &channel, case, network,
                        )
                    })
                    .await;
                }
                b.shutdown().await;
                return;
            }
            if matches!(case, Failure::LateErrors(_)) {
                late_errors(&a.handle, &mut ac, &from_b, &channel, Some(kind)).await;
            }
            if let Some(locked) = &delayed {
                from_b
                    .try_send(locked, deadline())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                barrier(&from_b, &mut ac, &channel).await;
                assert_eq!(a.handle.status().phase, Phase::AdjustmentDepth);
                assert_eq!(a.handle.status().round, 1.into());
                funding_lock_history(&a.handle, locked, false).await;
            }
            if matches!(
                case,
                Failure::AssumeDepth(_)
                    | Failure::LateErrors(_)
                    | Failure::DepthDuringAck { .. }
                    | Failure::DelayedFunding(_)
            ) {
                // The native depth-error callback clears a deposit watch but
                // retains a withdrawal watch while recovering to Open.
                // awaiting_locked selects the rejection by watched kind and code.
                // Its recovery reports the local channel and stable round.
                let late = matches!(case, Failure::LateErrors(_));
                let mut reported_channel = channel;
                if late {
                    reported_channel[0] ^= 1;
                }
                let rejected = codec::Rejected {
                    channel_id: &reported_channel,
                    round: if late { 999.into() } else { 1.into() },
                    error_code: 5.into(),
                };
                from_b
                    .post(
                        &if kind == Change::Deposit {
                            codec::Message::DepositError(rejected)
                        } else {
                            codec::Message::WithdrawError(rejected)
                        },
                        deadline(),
                    )
                    .unwrap();
                conflict(&mut ac, 5, 1).await;
                update_service::open(&a.handle, 1).await;
                if let Failure::DepthDuringAck { leave, .. } = case {
                    super::boxed_case(|| {
                        depth_during_ack(
                            handle,
                            network,
                            (a, &mut ac),
                            (&mut b, &from_b),
                            (channel, kind, &signed),
                            leave,
                        )
                    })
                    .await;
                    b.shutdown().await;
                    return;
                }
                if let Some(locked) = &delayed {
                    // The original lock is replayed only after the recovery.
                    funding_lock_history(&a.handle, locked, true).await;
                    assert!(a.handle.status().peer_connected);
                    a.stop();
                    assert!(matches!(
                        a.finish(deadline()).await,
                        Err(service::Error::Stopped)
                    ));
                    b.shutdown().await;
                    return;
                }
                if matches!(case, Failure::LateErrors(_)) {
                    matching_rejection(&a.handle, &channel, kind).await;
                    a = super::boxed_case(|| {
                        late_depth_after_rejection(handle, a, &mut ac, channel, kind, &signed)
                    })
                    .await;
                }
                let reply = a
                    .handle
                    .assume_minimum_depth(signed.hash(), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await;
                if kind == Change::Deposit {
                    assert!(matches!(reply, Err(service::CommandError::UnknownRequest)));
                    a.stop();
                    assert!(matches!(
                        a.finish(deadline()).await,
                        Err(service::Error::Stopped)
                    ));
                } else {
                    assert!(matches!(
                        reply,
                        Err(service::CommandError::NativeException(
                            "bad_action_from_state_function"
                        ))
                    ));
                    assert_eq!(
                        ac.recv(deadline()).await.unwrap().message.info,
                        Payload::Died(ae_node::channels::client::ExitReason::Exception(
                            "bad_action_from_state_function".into()
                        ))
                    );
                    assert!(matches!(
                        a.finish(deadline()).await,
                        Err(service::Error::NativeException(
                            "bad_action_from_state_function"
                        ))
                    ));
                }
                b.shutdown().await;
                return;
            }
            let Failure::Fatal { mismatch, .. } = case else {
                unreachable!()
            };
            #[cfg(feature = "test-support")]
            if let Some(gate) = gate {
                return super::boxed_case(|| {
                    blocked::run(
                        handle,
                        gate,
                        case,
                        (a, b, ac),
                        (local.unwrap(), from_b),
                        channel,
                        Some((network, &signed)),
                    )
                })
                .await;
            }
            let valid = signed.hash().0;
            let mut different = valid;
            different[0] ^= 1;
            let (id, hash) = match mismatch {
                Mismatch::LockHash => (channel, different),
                Mismatch::LockChannel => (other, valid),
                Mismatch::LockBoth => (other, different),
                Mismatch::HalfSignedChannel => unreachable!(),
                #[cfg(feature = "test-support")]
                Mismatch::ChainChange | Mismatch::CancelledLockHash => unreachable!(),
            };
            let locked = codec::Data {
                channel_id: &id,
                data: &hash,
            };
            from_b
                .post(
                    &if kind == Change::Deposit {
                        codec::Message::DepositLocked(locked)
                    } else {
                        codec::Message::WithdrawLocked(locked)
                    },
                    deadline(),
                )
                .unwrap();
            barrier(&from_b, &mut ac, &channel).await;
            let query = ae_node::channels::client::HistoryQuery::new(
                1,
                Some(vec!["rcv".into()]),
                Some(vec![format!("{}_locked", kind.name())]),
            )
            .unwrap();
            assert!(read_history(&a.handle, query).await.entries().is_empty());
            assert_eq!(a.handle.status().phase, Phase::AdjustmentDepth);
            assert_eq!(a.handle.status().round, 1.into());
            mine(handle, Kind::Micro).await;
            onchain(&mut ac, "channel_changed", &signed).await;
            mine(handle, Kind::Key).await;
            let own = ac.recv(deadline()).await.unwrap();
            assert_eq!(own.message.channel, Some(channel));
            assert_eq!(own.message.tag, "info");
            assert_eq!(
                own.message.info,
                Payload::Info(format!("own_{}_locked", kind.name()))
            );
            terminal(
                &mut a,
                &mut b,
                &mut ac,
                channel,
                case,
                Some(valid),
                funding_error,
            )
            .await;
            assert!(!local.unwrap().is_running());
        }
        Failure::Rejections | Failure::PeerHistory(..) => unreachable!(),
    }
    b.shutdown().await;
}

async fn terminal(
    a: &mut service::Running,
    b: &mut ae_node::channels::update_session::Session,
    ac: &mut Receiver,
    channel: [u8; 32],
    case: Failure,
    local_hash: Option<[u8; 32]>,
    funding_error: Option<Arc<ae_channels::client::Report<Payload>>>,
) {
    use ae_channels::codec::Message;
    use ae_node::channels::client::{self, ExitReason, HistoryValue};
    let Failure::Fatal {
        kind,
        mismatch,
        report_error,
        report_info: true,
    } = case
    else {
        unreachable!()
    };
    assert_eq!(
        local_hash.is_none(),
        mismatch == Mismatch::HalfSignedChannel
    );
    let reason = match mismatch {
        Mismatch::LockHash if kind == Change::Deposit => "deposit_tx_hash_mismatch",
        Mismatch::LockHash => "withdraw_tx_hash_mismatch",
        Mismatch::LockChannel | Mismatch::LockBoth => "channel_id_mismatch",
        Mismatch::HalfSignedChannel => "chain_id_mismatch",
        #[cfg(feature = "test-support")]
        Mismatch::ChainChange | Mismatch::CancelledLockHash => unreachable!(),
    };
    let error = if report_error {
        let error = ac.recv(deadline()).await.unwrap();
        assert_eq!(error.message.channel, Some(channel));
        assert_eq!(error.message.tag, "error");
        assert_eq!(error.message.info, Payload::Info(reason.into()));
        Some(error)
    } else {
        None
    };
    if let Some(hash) = local_hash {
        let frame = peer(b).await;
        let lock = match (kind, frame.message().unwrap()) {
            (Change::Deposit, Message::DepositLocked(m))
            | (Change::Withdraw, Message::WithdrawLocked(m)) => m,
            _ => panic!("expected local adjustment lock"),
        };
        assert_eq!(lock.channel_id, channel);
        assert_eq!(lock.data, hash);
    }
    let frame = peer(b).await;
    assert!(
        matches!(frame.message().unwrap(), Message::Error(m) if m.channel_id == channel && m.data == reason.as_bytes())
    );
    assert!(matches!(
        a.finish(deadline()).await,
        Err(service::Error::ProtocolError)
    ));
    let died = ac.recv(deadline()).await.unwrap();
    assert_eq!(died.message.channel, Some(channel));
    assert_eq!(died.message.tag, "info");
    assert_eq!(
        died.message.info,
        Payload::Died(ExitReason::Error(reason.into()))
    );
    let debug = ac.recv(deadline()).await.unwrap();
    assert_eq!(debug.message.channel, Some(channel));
    assert_eq!(debug.message.tag, "debug");
    let Payload::Log(entries) = &debug.message.info else {
        panic!("terminal adjustment history")
    };
    let rows: Vec<_> = entries
        .iter()
        .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
        .collect();
    // The close event remains in the native snapshot even with error reports off.
    let close = usize::from(report_error);
    // This session also retains the earlier funding rejection. History is
    // newest first, so compare both reports with the actual client deliveries.
    assert_eq!(funding_error.is_some(), report_error);
    let errors: Vec<_> = entries
        .iter()
        .filter(|row| row.entry.operation == "rpt" && row.entry.tag == "error")
        .map(|row| row.entry.value.as_report().expect("error report"))
        .collect();
    if let Some(error) = error {
        assert_eq!(rows[0], ("rpt", "error"));
        assert_eq!(entries[0].entry.value.as_report(), Some(&error.message));
        assert_eq!(errors, [&error.message, funding_error.as_ref().unwrap()]);
    } else {
        assert!(errors.is_empty());
    }
    assert_eq!(rows[close], ("evt", "close"));
    assert!(matches!(entries[close].entry.value.as_ref(),
        HistoryValue::Event(client::Event::CloseError(r)) if r == reason));
    let tag = format!("{}_locked", kind.name());
    if mismatch == Mismatch::HalfSignedChannel {
        assert!(!rows.contains(&("snd", tag.as_str())));
        let rejected = format!("{}_error", kind.name());
        assert!(!rows.contains(&("rcv", rejected.as_str())));
    } else {
        assert_eq!(rows[close + 1], ("snd", tag.as_str()));
        let HistoryValue::Peer(sent) = entries[close + 1].entry.value.as_ref() else {
            panic!("missing sent lock in history")
        };
        match (kind, sent.message().unwrap()) {
            (Change::Deposit, Message::DepositLocked(lock))
            | (Change::Withdraw, Message::WithdrawLocked(lock)) => {
                assert_eq!(lock.channel_id, channel);
                assert_eq!(lock.data, local_hash.unwrap());
            }
            _ => panic!("unexpected adjustment lock in history"),
        }
        assert_eq!(rows[close + 2], ("rpt", "info"));
        assert_eq!(
            entries[close + 2].entry.value.as_report().unwrap().info,
            Payload::Info(format!("own_{tag}"))
        );
    }
    assert!(!rows.contains(&("rcv", tag.as_str())));
    assert!(!rows.contains(&("snd", "error")));
    for entry in entries.iter() {
        if let Some(report) = entry.entry.value.as_report() {
            assert!(!matches!(&report.info, Payload::Died(_)));
        }
    }
    assert!(matches!(
        ac.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}
