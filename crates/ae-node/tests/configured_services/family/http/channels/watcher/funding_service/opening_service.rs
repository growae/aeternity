use super::*;
#[path = "opening_service/attachment.rs"]
mod attachment;
#[cfg(feature = "test-support")]
#[path = "opening_service/blocked.rs"]
mod blocked;
#[path = "opening_service/events.rs"]
mod events;
#[path = "opening_service/owner.rs"]
mod owner;
#[path = "opening_service/retry.rs"]
mod retry;
use ae_node::channels::{
    client::HistoryValue,
    funding_service::{
        Established,
        opening::{Connect, Request},
    },
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Rejection {
    WrongTemporary,
    WrongTemporaryAndChain,
    WrongAcceptChain,
    #[cfg(feature = "test-support")]
    BlockedAcceptChain,
    WrongOpenChain,
}

#[derive(Clone, Copy)]
pub(super) enum Case {
    Owner(owner::Case),
    Pair,
    Wildcard,
    ClientDrop,
    Timeout,
    KeepRunning,
    Stop,
    Shutdown,
    Rejected(Rejection, bool, bool, bool),
    Events(events::Case),
    Attachment(attachment::Case),
    Retry(retry::Case),
}
impl Case {
    pub(super) fn expiring_route(self) -> bool {
        matches!(self, Self::Attachment(attachment::Case::RouteExpired))
    }
    pub(super) fn wildcard(self) -> bool {
        matches!(self, Self::Wildcard | Self::Attachment(_))
    }
}
pub(super) struct Input {
    pub listener: opening::Responder,
    pub setup: Setup,
    pub admission: Admission,
    pub budget: Budget,
}
#[tokio::test]
async fn owned_opening_reports_before_peer_traffic_and_preserves_history_through_funding() {
    super::run(super::Case::Opening(Case::Pair)).await;
}
#[tokio::test]
async fn owned_wildcard_opening_rejects_missing_accounts_then_funds_valid_peer() {
    super::run(super::Case::Opening(Case::Wildcard)).await;
}
#[tokio::test]
async fn owned_opening_client_loss_retires_listener_and_admission() {
    super::run(super::Case::Opening(Case::ClientDrop)).await;
}
#[tokio::test]
async fn owned_opening_zero_timeout_reports_after_fsm_up() {
    super::run(super::Case::Opening(Case::Timeout)).await;
}
#[tokio::test]
async fn owned_opening_keep_running_timeout_preserves_cancellable_wait() {
    super::run(super::Case::Opening(Case::KeepRunning)).await;
}
#[tokio::test]
async fn owned_opening_abandoned_wait_still_accepts_explicit_stop() {
    super::run(super::Case::Opening(Case::Stop)).await;
}
#[tokio::test]
async fn owned_opening_retires_with_node_generation() {
    super::run(super::Case::Opening(Case::Shutdown)).await;
}
#[tokio::test]
async fn owned_opening_rejected_accept_delivers_error_before_retiring_transport() {
    rejected(Rejection::WrongAcceptChain).await;
}
#[tokio::test]
async fn owned_opening_rejected_open_has_no_channel_for_a_generic_error() {
    rejected(Rejection::WrongOpenChain).await;
}
#[tokio::test]
async fn owned_opening_rejected_temporary_id_dies_without_a_close_event() {
    rejected(Rejection::WrongTemporary).await;
}
#[tokio::test]
async fn owned_opening_rejected_temporary_id_precedes_the_chain_hash_check() {
    rejected(Rejection::WrongTemporaryAndChain).await;
}
async fn rejected(kind: Rejection) {
    for info in [true, false] {
        for debug in [true, false] {
            for error in [true, false] {
                super::run(super::Case::Opening(Case::Rejected(
                    kind, info, debug, error,
                )))
                .await;
            }
        }
    }
}

pub(super) async fn up(client: &mut Receiver) -> ae_channels::cache::Token {
    let report = client.recv(deadline()).await.unwrap();
    assert_eq!(report.message.tag, "info");
    let Payload::FsmUp(token) = &report.message.info else {
        panic!("first report must be fsm_up")
    };
    token.clone()
}
fn history(established: &Established, role: &str, setup: &Setup) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_opening_history.json"
    )))
    .unwrap();
    let expected = fixture["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["role"] == role)
        .unwrap();
    let mut actual = vec![];
    for logged in established.reports.history(100, None, None) {
        let entry = &logged.entry;
        let mut row = json!({"operation":entry.operation,"tag":entry.tag});
        match entry.value.as_ref() {
            HistoryValue::Report(report) => match &report.info {
                Payload::FsmUp(_) => row["info"] = json!("fsm_up"),
                Payload::Info(info)
                    if matches!(info.as_str(), "channel_open" | "channel_accept") =>
                {
                    row["info"] = json!(info)
                }
                _ => continue,
            },
            HistoryValue::Peer(peer) => match peer.message().unwrap() {
                ae_channels::codec::Message::ChannelOpen(message) => {
                    assert_eq!(message.chain_hash, setup.chain_hash);
                    assert_eq!(message.temporary_channel_id, [9; 32]);
                    assert_eq!(message.initiator, setup.terms.initiator);
                    assert_eq!(message.responder, setup.terms.responder);
                    assert_eq!(
                        message.initiator_amount,
                        num_bigint::BigInt::from_bytes_be(
                            num_bigint::Sign::Plus,
                            setup.terms.initiator_amount.as_bytes()
                        )
                    );
                    assert_eq!(message.responder_amount, setup.terms.responder_amount);
                }
                ae_channels::codec::Message::ChannelAccept(message) => {
                    assert_eq!(message.chain_hash, setup.chain_hash);
                    assert_eq!(message.temporary_channel_id, [9; 32]);
                    assert_eq!(message.minimum_depth, 1.into());
                    assert_eq!(message.initiator, setup.terms.initiator);
                    assert_eq!(message.responder, setup.terms.responder);
                }
                _ => continue,
            },
            _ => continue,
        }
        actual.push(row);
    }
    assert_eq!(json!(actual), expected["history"], "{role}");
}

async fn reject(
    handle: &ae_node::runtime::Handle,
    input: Input,
    kind: Rejection,
    info: bool,
    debug: bool,
    error: bool,
) {
    use ae_channels::codec::Message;
    use ae_node::channels::client::{self, ExitReason};
    let Input {
        listener,
        mut setup,
        admission,
        budget,
    } = input;
    let mut config = Config::default();
    config.reports.log_keep = 64;
    for (tag, enabled) in [("info", info), ("debug", debug), ("error", error)] {
        config.reports.flags.set(tag, enabled).unwrap();
    }
    let address = listener.local_addr();
    let mut wrong_hash = setup.chain_hash;
    wrong_hash[0] ^= 1;
    let wrong_id = matches!(
        kind,
        Rejection::WrongTemporary | Rejection::WrongTemporaryAndChain
    );
    #[cfg(feature = "test-support")]
    let gate = (kind == Rejection::BlockedAcceptChain).then(|| budget.clone());
    let (mut service, mut client, mut peer, sent) = if kind == Rejection::WrongOpenChain {
        let (service, client) = handle
            .start_channel_opening(Request::Accept(Box::new(listener)), config)
            .unwrap();
        setup.chain_hash = wrong_hash;
        let peer = opening::connect_pending(
            address,
            setup,
            &admission,
            budget,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
        (service, client, peer, None)
    } else {
        let (service, client) = handle
            .start_channel_opening(
                Request::Connect(Box::new(Connect {
                    address,
                    temporary: [9; 32],
                    setup,
                    admission,
                    budget,
                    transport: Default::default(),
                })),
                config,
            )
            .unwrap();
        let mut peer = tokio::time::timeout_at(
            deadline(),
            listener.attach(|_| async { panic!("exact initiator") }),
        )
        .await
        .unwrap()
        .unwrap();
        let frame = tokio::time::timeout_at(deadline(), peer.receive())
            .await
            .unwrap()
            .unwrap();
        let Message::ChannelOpen(open) = frame.message().unwrap() else {
            panic!("channel_open")
        };
        assert_eq!(open.temporary_channel_id, [9; 32]);
        peer.check_open(&open).unwrap();
        (service, client, peer, Some(frame.bytes().to_vec()))
    };
    #[cfg(feature = "test-support")]
    if let Some(budget) = gate {
        let pending = blocked::Pending {
            service,
            client,
            peer,
            sent: sent.expect("initiator sent channel_open"),
            budget,
        };
        return boxed_case(|| pending.check(handle, wrong_hash, error)).await;
    }
    let startup = if info {
        let first = client.recv(deadline()).await.unwrap().message;
        assert!(matches!(first.info, Payload::FsmUp(_)));
        Some(first)
    } else {
        None
    };
    let sender = peer.sender();
    let message = if kind == Rejection::WrongOpenChain {
        peer.open([9; 32]).unwrap()
    } else {
        let Message::ChannelAccept(mut accept) = peer.accept().unwrap() else {
            panic!("channel_accept")
        };
        if wrong_id {
            accept.temporary_channel_id = &[8; 32];
        }
        if kind != Rejection::WrongTemporary {
            accept.chain_hash = &wrong_hash;
        }
        Message::ChannelAccept(accept)
    };
    sender
        .try_send(&message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let reference: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_opening_history.json"
    )))
    .unwrap();
    let reason = reference["rejected"]["reason"].as_str().unwrap();
    let peer_error = kind == Rejection::WrongAcceptChain;
    let error_report = if peer_error && error {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.tag, "error");
        assert_eq!(report.info, Payload::Info(reason.into()));
        Some(report)
    } else {
        None
    };
    let result = service.finish(deadline()).await;
    let exit = if wrong_id {
        assert!(matches!(
            result,
            Err(Error::Opening(opening::Error::WrongTemporaryId))
        ));
        ExitReason::Exception("function_clause".into())
    } else {
        assert!(matches!(
            result,
            Err(Error::Opening(opening::Error::ChainHashMismatch))
        ));
        ExitReason::Error(reason.into())
    };
    if info {
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.tag, "info");
        assert_eq!(died.info, Payload::Died(exit));
    }
    if debug {
        let log = client.recv(deadline()).await.unwrap().message;
        assert_eq!(log.tag, "debug");
        let Payload::Log(entries) = &log.info else {
            panic!("terminal log")
        };
        let mut entries = entries.iter().map(|item| item.entry.value.as_ref());
        if let Some(report) = &error_report {
            assert_eq!(entries.next().unwrap().as_report(), Some(report));
        }
        if !wrong_id {
            assert_eq!(
                entries.next(),
                Some(&HistoryValue::Event(client::Event::CloseError(
                    reason.into()
                )))
            );
        }
        if let Some(bytes) = sent {
            let Some(HistoryValue::Peer(frame)) = entries.next() else {
                panic!("sent opening")
            };
            assert_eq!(frame.encoded().unwrap(), bytes);
        }
        if let Some(first) = &startup {
            assert_eq!(entries.next().unwrap().as_report(), Some(first));
        }
        assert!(entries.next().is_none());
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    if peer_error {
        let frame = tokio::time::timeout_at(deadline(), peer.receive())
            .await
            .unwrap()
            .unwrap();
        let Message::Error(error) = frame.message().unwrap() else {
            panic!("peer error")
        };
        assert_eq!(error.channel_id, [9; 32]);
        assert_eq!(error.data, reason.as_bytes());
    }
    assert!(
        tokio::time::timeout_at(deadline(), peer.receive())
            .await
            .unwrap()
            .is_none()
    );
    peer.shutdown().await;
}

pub(super) async fn run(
    case: Case,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    input: Input,
) {
    if let Case::Rejected(kind, info, debug, error) = case {
        boxed_case(|| reject(handle, input, kind, info, debug, error)).await;
        return;
    }
    if let Case::Retry(case) = case {
        boxed_case(|| retry::run(case, handle, input)).await;
        return;
    }
    if let Case::Owner(case) = case {
        boxed_case(|| owner::run(case, handle, network, input)).await;
        return;
    }
    if let Case::Attachment(case) = case {
        boxed_case(|| attachment::run(case, handle, input)).await;
        return;
    }
    if let Case::Events(case) = case {
        boxed_case(|| events::run(case, handle, network, input)).await;
        return;
    }
    let Input {
        listener,
        setup,
        admission,
        budget,
    } = input;
    let address = listener.local_addr();
    let mut config = Config::default();
    config.create.fee = Some(100_000_000_000_000u64.into());
    config.reports.log_keep = 64;
    if matches!(case, Case::Timeout | Case::KeepRunning) {
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "awaiting_open".into(),
                ae_channels::timers::Value::Milliseconds(0.into()),
            )]))
            .unwrap();
        config.reports.keep_running = Some(matches!(case, Case::KeepRunning));
    }
    let (mut b, mut bc) = handle
        .start_channel_opening(Request::Accept(Box::new(listener)), config.clone())
        .unwrap();
    // This report must arrive while no initiator or opening frame exists.
    let bt = up(&mut bc).await;
    match case {
        Case::ClientDrop => {
            drop(bc);
            assert!(matches!(
                b.finish(deadline()).await,
                Err(Error::ClientDisconnected)
            ));
        }
        Case::Timeout => {
            assert_eq!(
                bc.recv(deadline()).await.unwrap().message.info,
                Payload::Info("timeout".into())
            );
            assert!(
                matches!(b.finish(deadline()).await, Err(Error::EventTimeout(state)) if state=="awaiting_open")
            );
        }
        Case::KeepRunning | Case::Stop => {
            assert!(matches!(
                b.finish(Instant::now() + Duration::from_millis(20)).await,
                Err(Error::Timeout)
            ));
            b.stop();
            assert!(matches!(b.finish(deadline()).await, Err(Error::Stopped)));
        }
        Case::Shutdown => {
            handle.request_shutdown();
            assert!(matches!(b.finish(deadline()).await, Err(Error::Runtime(_))));
        }
        Case::Rejected(..)
        | Case::Events(_)
        | Case::Attachment(_)
        | Case::Owner(_)
        | Case::Retry(_) => unreachable!(),
        Case::Pair | Case::Wildcard => {
            if matches!(case, Case::Wildcard) {
                let mut missing = setup.clone();
                missing.terms.initiator = [13; 32];
                assert!(matches!(
                    opening::connect(
                        address,
                        [8; 32],
                        missing,
                        &admission,
                        budget.clone(),
                        Default::default(),
                        deadline()
                    )
                    .await,
                    Err(opening::Error::Closed)
                ));
            }
            let (mut a, mut ac) = handle
                .start_channel_opening(
                    Request::Connect(Box::new(Connect {
                        address,
                        temporary: [9; 32],
                        setup: setup.clone(),
                        admission,
                        budget,
                        transport: Default::default(),
                    })),
                    config,
                )
                .unwrap();
            let at = up(&mut ac).await;
            let request = signing(&mut ac, Tag::Create).await;
            drop(
                a.handle
                    .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
                    .unwrap(),
            );
            let request = signing(&mut bc, Tag::FundingCreated).await;
            let both = sign(&request, network, true);
            drop(
                b.handle
                    .submit_signature(SignTag::FundingCreated, both.clone(), deadline())
                    .unwrap(),
            );
            assert_eq!(
                transaction_report(&mut ac, "funding_signed").await,
                both.encode()
            );
            assert_eq!(
                transaction_report(&mut bc, "funding_created").await,
                both.encode()
            );
            mine(handle, Kind::Micro).await;
            mine(handle, Kind::Key).await;
            let (a, b) = tokio::join!(a.finish(deadline()), b.finish(deadline()));
            let a = a.unwrap();
            let b = b.unwrap();
            history(&a, "initiator", &setup);
            history(&b, "responder", &setup);
            assert!(
                a.channel
                    .cache()
                    .authenticate(at, deadline())
                    .await
                    .unwrap()
            );
            assert!(
                b.channel
                    .cache()
                    .authenticate(bt, deadline())
                    .await
                    .unwrap()
            );
            for client in [&mut ac, &mut bc] {
                loop {
                    if matches!(
                        client.recv(deadline()).await.unwrap().message.info,
                        Payload::Signed(_)
                    ) {
                        break;
                    }
                }
            }
            let (a, b) = super::updates::run(handle, network, a, b, &mut ac, &mut bc).await;
            tokio::join!(a.shutdown(), b.shutdown());
        }
    }
}
