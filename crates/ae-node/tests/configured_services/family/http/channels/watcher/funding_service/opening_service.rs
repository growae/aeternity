use super::*;
#[path = "opening_service/attachment.rs"]
mod attachment;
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
    BadAccept,
    Events(events::Case),
    Attachment(attachment::Case),
    Retry(retry::Case),
}
impl Case {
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
    super::run(super::Case::Opening(Case::BadAccept)).await;
}

async fn up(client: &mut Receiver) -> ae_channels::cache::Token {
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

pub(super) async fn run(
    case: Case,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    input: Input,
) {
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
    if matches!(case, Case::BadAccept) {
        let (mut service, mut client) = handle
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
        up(&mut client).await;
        let mut peer = listener
            .attach(|_| async { panic!("exact initiator") })
            .await
            .unwrap();
        let frame = peer.receive().await.unwrap();
        let ae_channels::codec::Message::ChannelOpen(open) = frame.message().unwrap() else {
            panic!("channel_open")
        };
        let reply = ae_channels::codec::Message::ChannelAccept(ae_channels::codec::Accept {
            chain_hash: &[1; 32],
            temporary_channel_id: open.temporary_channel_id,
            minimum_depth: 1.into(),
            initiator_amount: open.initiator_amount,
            responder_amount: open.responder_amount,
            channel_reserve: open.channel_reserve,
            initiator: open.initiator,
            responder: open.responder,
            minimum_depth_strategy: Some(ae_channels::codec::MinimumDepthStrategy::Undefined),
        });
        peer.sender()
            .try_send(&reply, deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
        drop(frame);
        let reference: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/erlang_channel_opening_history.json"
        )))
        .unwrap();
        let reason = reference["rejected"]["reason"].as_str().unwrap();
        let error = client.recv(deadline()).await.unwrap();
        assert_eq!(error.message.tag, "error");
        assert_eq!(error.message.info, Payload::Info(reason.into()));
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Opening(opening::Error::ChainHashMismatch))
        ));
        let frame = tokio::time::timeout_at(deadline(), peer.receive())
            .await
            .unwrap()
            .unwrap();
        let ae_channels::codec::Message::Error(error) = frame.message().unwrap() else {
            panic!("peer error")
        };
        assert_eq!(error.channel_id, [9; 32]);
        assert_eq!(error.data, reason.as_bytes());
        return;
    }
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
        Case::BadAccept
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
