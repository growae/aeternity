use super::*;
use ae_channels::codec::Message;
use ae_execution::channels::state::Signed;

#[derive(Clone, Copy)]
pub(in super::super) enum Case {
    Replay,
    SlowRetry,
    EarlyLeaveAck,
    Capacity,
    PeerDisconnect,
    ClientDisconnect,
    ResponderSignature,
    ResponderKeepSignature,
}
async fn check(case: Case) {
    super::super::run(super::super::Case::Opening(super::Case::Events(case))).await;
}
#[tokio::test]
async fn opening_early_commands_and_peer_frames_survive_funding_replay() {
    check(Case::Replay).await;
}
#[tokio::test]
async fn opening_rejected_signatures_survive_a_stalled_client_before_valid_funding() {
    check(Case::SlowRetry).await;
}
#[tokio::test]
async fn opening_early_leave_ack_closes_before_funding_depth() {
    check(Case::EarlyLeaveAck).await;
}
#[tokio::test]
async fn opening_commands_and_peer_frames_share_bounded_retention() {
    check(Case::Capacity).await;
}
#[tokio::test]
async fn opening_peer_loss_retires_queued_signature_work() {
    check(Case::PeerDisconnect).await;
}
#[tokio::test]
async fn opening_client_loss_retires_queued_signature_work() {
    check(Case::ClientDisconnect).await;
}
#[tokio::test]
async fn opening_responder_rejects_signature_before_any_peer() {
    check(Case::ResponderSignature).await;
}
#[tokio::test]
async fn opening_keep_running_responder_still_rejects_early_signature() {
    check(Case::ResponderKeepSignature).await;
}

fn signed() -> Signed {
    let native: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_client_signing.json"
    )))
    .unwrap();
    Signed::decode(&hex::decode(native["cases"][0]["signed"].as_str().unwrap()).unwrap()).unwrap()
}
pub(super) async fn run(
    case: Case,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    input: super::Input,
) {
    let super::Input {
        listener,
        setup,
        admission,
        budget,
    } = input;
    let mut config = Config::default();
    config.create.fee = Some(100_000_000_000_000u64.into());
    config.reports.log_keep = 64;
    let delivery = super::super::signing_messages::OPERATION_TIMEOUT;
    if matches!(case, Case::SlowRetry) {
        config.operation_timeout = delivery;
        config.reports.log_keep = 256;
    }
    if matches!(
        case,
        Case::ResponderSignature | Case::ResponderKeepSignature
    ) {
        config.reports.keep_running = Some(matches!(case, Case::ResponderKeepSignature));
        let (mut service, mut client) = handle
            .start_channel_opening(Request::Accept(Box::new(listener)), config)
            .unwrap();
        up(&mut client).await;
        let mut ticket = service
            .handle
            .submit_signature(SignTag::Create, signed(), deadline())
            .unwrap();
        assert!(matches!(
            ticket.wait(deadline()).await,
            Err(CommandError::Protocol)
        ));
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Opening(opening::Error::Protocol))
        ));
        // Native terminate follows close(protocol_error) with died.
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ae_node::channels::client::ExitReason::Atom(
                "protocol_error".into()
            ))
        );
        assert!(client.recv(deadline()).await.is_err());
        return;
    }
    let transport = opening::Config {
        postponed_messages: if matches!(case, Case::Capacity) { 1 } else { 8 },
        ..Default::default()
    };
    let (mut service, mut client) = handle
        .start_channel_opening(
            Request::Connect(Box::new(Connect {
                address: listener.local_addr(),
                temporary: [9; 32],
                setup: setup.clone(),
                admission,
                budget,
                transport,
            })),
            config.clone(),
        )
        .unwrap();
    // Submit before yielding to the spawned owner: the command is ready while
    // TCP/Noise establishment still requires asynchronous work.
    let mut first = service
        .handle
        .submit_signature(SignTag::Create, signed(), deadline())
        .unwrap();
    up(&mut client).await;
    let mut peer = listener
        .attach(|_| async { panic!("exact initiator") })
        .await
        .unwrap();
    let frame = peer.receive().await.unwrap();
    let Message::ChannelOpen(open) = frame.message().unwrap() else {
        panic!("channel_open")
    };
    peer.check_open(&open).unwrap();
    drop(frame);
    if matches!(case, Case::PeerDisconnect) {
        drop(peer);
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::PeerClosed)
        ));
        assert!(matches!(
            first.wait(deadline()).await,
            Err(CommandError::Closed)
        ));
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ae_node::channels::client::ExitReason::Atom(
                "disconnect".into()
            ))
        );
        assert!(client.recv(deadline()).await.is_err());
        return;
    }
    if matches!(case, Case::ClientDisconnect) {
        drop(client);
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::ClientDisconnected)
        ));
        assert!(matches!(
            first.wait(deadline()).await,
            Err(CommandError::Closed)
        ));
        return;
    }
    // An adjustment lock stays postponed through both funding lock waits.
    // LeaveAck survives signing but closes the channel in awaiting_locked.
    let unexpected = if matches!(case, Case::Replay | Case::SlowRetry) {
        Message::DepositLocked(ae_channels::codec::Data {
            channel_id: &[9; 32],
            data: &[6; 32],
        })
    } else {
        Message::LeaveAck {
            channel_id: &[9; 32],
        }
    };
    peer.sender()
        .try_send(&unexpected, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    if matches!(case, Case::Capacity) {
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Capacity)
        ));
        assert!(matches!(
            first.wait(deadline()).await,
            Err(CommandError::Closed)
        ));
        return;
    }
    let mut second = service
        .handle
        .submit_signature(SignTag::Create, signed(), deadline())
        .unwrap();
    for ticket in [&mut first, &mut second] {
        assert!(matches!(
            ticket
                .wait(Instant::now() + Duration::from_millis(20))
                .await,
            Err(CommandError::Timeout)
        ));
    }
    peer.sender()
        .try_send(&peer.accept().unwrap(), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    let accepted = peer.finish().unwrap();
    let (mut other, mut other_client) = handle.start_channel_funding(accepted, config).unwrap();
    let request = signing(&mut client, Tag::Create).await;
    // Stop reading after the sign request. Two replies arrived before accept.
    // The 33rd rejection must outlive a full client queue and still leave the
    // original request available to complete funding.
    let count = if matches!(case, Case::SlowRetry) {
        33
    } else {
        2
    };
    let mut early = [first, second].into_iter();
    for index in 0..count {
        let mut ticket = early.next().unwrap_or_else(|| {
            service
                .handle
                .submit_signature(SignTag::Create, signed(), deadline())
                .unwrap()
        });
        if index == 32 {
            assert!(matches!(
                ticket.wait(Instant::now() + delivery * 2).await,
                Err(CommandError::Timeout)
            ));
            rejection(&mut client).await;
        }
        let result = ticket.wait(deadline()).await;
        assert!(
            matches!(&result,
                Err(CommandError::Signature(error)) if matches!(error.as_ref(),
                    ae_node::channels::client::Error::Signature(error) if matches!(error.as_ref(),
                        ae_channels::funding::exchange::AsyncError::Authentication(
                            ae_node::channels::authentication::Error::Verification(
                                ae_chain::channel::authentication::Error::NotCreateTransaction
                            )
                        )
                    )
                )
            ),
            "{result:?}"
        );
    }
    for _ in 0..count.min(32) {
        rejection(&mut client).await;
    }
    service
        .handle
        .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut other_client, Tag::FundingCreated).await;
    let both = sign(&request, network, true);
    other
        .handle
        .submit_signature(SignTag::FundingCreated, both.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(
        transaction_report(&mut client, "funding_signed").await,
        both.encode()
    );
    assert_eq!(
        transaction_report(&mut other_client, "funding_created").await,
        both.encode()
    );
    if matches!(case, Case::EarlyLeaveAck) {
        use ae_node::channels::client::{self, ExitReason};
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(
            died.channel,
            Some(ae_execution::channels::channel_key(&both).unwrap())
        );
        assert_eq!(died.tag, "info");
        assert_eq!(
            died.info,
            Payload::Died(ExitReason::Atom("protocol_error".into()))
        );
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Opening(opening::Error::Protocol))
        ));
        assert!(matches!(
            other.finish(deadline()).await,
            Err(Error::Funding(error)) if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed)
        ));
        assert_eq!(
            other_client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ExitReason::Atom("disconnect".into()))
        );
        return;
    }
    mine(handle, Kind::Micro).await;
    mine(handle, Kind::Key).await;
    let (a, b) = tokio::join!(service.finish(deadline()), other.finish(deadline()));
    let mut a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a.pending_inputs(), 1);
    let frame = a.take_postponed_peer().unwrap().unwrap();
    assert_eq!(
        frame.message().unwrap().encode(Default::default()).unwrap(),
        unexpected.encode(Default::default()).unwrap()
    );
    drop(frame);
    history(&a, "initiator", &setup);
    assert_eq!(
        a.reports
            .history(256, Some(&["rpt".into()]), Some(&["error".into()]))
            .len(),
        count
    );
    tokio::join!(a.shutdown(), b.shutdown());
}

async fn rejection(client: &mut Receiver) {
    let report = client.recv(deadline()).await.unwrap();
    assert_eq!(report.message.tag, "error");
    assert_eq!(report.message.info, Payload::Info("not_create_tx".into()));
}
