use super::*;
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryValue},
    funding_service::Running,
};
#[derive(Clone, Copy)]
pub(super) enum Case {
    Signing,
    Deadline,
    Broadcast,
    PeerDisconnect,
    SlowFundingSigned,
    QueuedTimeout(usize),
    QueuedDisconnect,
    PeerBeforeSignature,
    PoolRejected,
    PeerAwaitingCreated,
}
#[tokio::test]
async fn funding_exit_queue_timeout_notice_died_and_debug_fit_after_full_mailbox() {
    super::run(super::Case::FundingTermination(Case::QueuedTimeout(30))).await;
}
#[tokio::test]
async fn funding_exit_queue_died_and_debug_fit_after_last_regular_slot() {
    super::run(super::Case::FundingTermination(Case::QueuedTimeout(29))).await;
}
#[tokio::test]
async fn funding_exit_queue_debug_survives_died_in_the_last_regular_slot() {
    super::run(super::Case::FundingTermination(Case::QueuedTimeout(28))).await;
}
#[tokio::test]
async fn funding_exit_queue_disconnect_preserves_both_terminal_reports() {
    super::run(super::Case::FundingTermination(Case::QueuedDisconnect)).await;
}
#[tokio::test]
async fn funding_signature_owner_retains_transport_through_blocked_terminal_reports() {
    super::run(super::Case::FundingTermination(Case::Signing)).await;
}
#[tokio::test]
async fn funding_termination_deadline_retires_a_full_client_queue() {
    super::run(super::Case::FundingTermination(Case::Deadline)).await;
}
#[tokio::test]
async fn broadcast_funding_owner_survives_cancelled_report_until_terminal_delivery() {
    super::run(super::Case::FundingTermination(Case::Broadcast)).await;
}

#[tokio::test]
async fn rejected_channel_create_restores_half_signed_terminal_history() {
    super::run(super::Case::FundingTermination(Case::PoolRejected)).await;
}

async fn rejected_create(owner: &mut Running, client: &mut Receiver) {
    use ae_storage::pool::{Failure, worker};
    let Err(Error::Funding(error)) = owner.finish(deadline()).await else {
        panic!("expected a pool rejection")
    };
    assert!(
        matches!(
            error.as_ref(),
            ae_node::channels::funding::Error::Pool(worker::Error::Service(Failure::Policy(
                ae_mempool::pool::Error::NonceTooHigh
            )))
        ),
        "{error:?}"
    );
    let died = client.recv(deadline()).await.unwrap().message;
    assert!(died.channel.is_some());
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Exception("function_clause".into()))
    );
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, died.channel);
    let Payload::Log(entries) = &debug.info else {
        panic!("missing half_signed history")
    };
    let sent = &entries[0].entry;
    assert_eq!(
        (sent.operation.as_str(), sent.tag.as_str()),
        ("snd", "funding_created")
    );
    assert!(!entries.iter().any(|row| row.entry.tag == "funding_signed"));
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

#[tokio::test]
async fn admitted_create_waits_for_funding_signed_delivery_before_watching() {
    super::run(super::Case::FundingTermination(Case::SlowFundingSigned)).await;
}

#[tokio::test]
async fn funded_peer_disconnect_preserves_native_terminal_reason() {
    super::run(super::Case::FundingTermination(Case::PeerDisconnect)).await;
}

#[tokio::test]
async fn peer_disconnect_while_signing_keeps_the_request_in_terminal_history() {
    super::run(super::Case::FundingTermination(Case::PeerBeforeSignature)).await;
}

#[tokio::test]
async fn accepted_responder_records_disconnect_before_keep_running_is_available() {
    super::run(super::Case::FundingTermination(Case::PeerAwaitingCreated)).await;
}

async fn peer_reports(client: &mut Receiver, case: Case) {
    let died = client.recv(deadline()).await.unwrap().message;
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Atom("disconnect".into()))
    );
    assert_eq!(
        died.channel.is_some(),
        matches!(case, Case::PeerDisconnect | Case::SlowFundingSigned)
    );
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, died.channel);
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing terminal history")
    };
    let close = &entries[0].entry;
    assert_eq!(
        (close.operation.as_str(), close.tag.as_str()),
        ("evt", "close")
    );
    assert_eq!(
        close.value.as_ref(),
        &HistoryValue::Event(Event::CloseAtom("disconnect".into()))
    );
    let down = &entries[1].entry;
    assert_eq!(
        (down.operation.as_str(), down.tag.as_str()),
        ("rcv", "disconnect")
    );
    assert_eq!(
        down.value.as_ref(),
        &HistoryValue::Event(Event::PeerDisconnected)
    );
    let prior = entries[2].entry.value.as_report().unwrap();
    match case {
        Case::PeerDisconnect | Case::SlowFundingSigned => assert!(
            matches!(&prior.info, Payload::OnChain { info, .. } if info == "funding_signed")
        ),
        Case::PeerBeforeSignature => {
            assert!(matches!(&prior.info, Payload::Sign(request) if request.tag == Tag::Create))
        }
        Case::PeerAwaitingCreated => assert!(matches!(&prior.info, Payload::FsmUp(_))),
        Case::QueuedDisconnect => assert_eq!(prior.info, Payload::Info("bad_signature".into())),
        _ => unreachable!(),
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

pub(super) async fn timeout_reports(client: &mut Receiver, state: &str) {
    let timeout = client.recv(deadline()).await.unwrap().message;
    assert_eq!(timeout.tag, "info");
    assert_eq!(timeout.info, Payload::Info("timeout".into()));
    assert_eq!(timeout.channel.is_some(), state == "awaiting_locked");
    let died = client.recv(deadline()).await.unwrap().message;
    assert_eq!(died.channel, timeout.channel);
    assert_eq!(died.info, Payload::Died(ExitReason::Atom("normal".into())));
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, timeout.channel);
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing terminal history")
    };
    let notice = &entries[0].entry;
    assert_eq!(
        (notice.operation.as_str(), notice.tag.as_str()),
        ("rpt", "info")
    );
    assert_eq!(notice.value.as_report(), Some(&timeout));
    let close = &entries[1].entry;
    assert_eq!(
        (close.operation.as_str(), close.tag.as_str()),
        ("evt", "close")
    );
    assert_eq!(
        close.value.as_ref(),
        &HistoryValue::Event(Event::CloseTimeout(state.into()))
    );
    let prior = entries[2].entry.value.as_report().unwrap();
    match state {
        "accepted" => assert!(matches!(&prior.info, Payload::FsmUp(_))),
        "awaiting_locked" => assert!(
            matches!(&prior.info, Payload::OnChain { info, .. } if info == "funding_signed")
        ),
        _ => unreachable!(),
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (Running, Receiver, Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
    sender: ae_channels::noise::session::Sender,
) {
    if matches!(case, Case::PeerBeforeSignature | Case::PeerAwaitingCreated) {
        let (local, peer, client) = if matches!(case, Case::PeerAwaitingCreated) {
            assert!(matches!(
                &bc.recv(deadline()).await.unwrap().message.info,
                Payload::FsmUp(_)
            ));
            (&mut b, &mut a, &mut bc)
        } else {
            (&mut a, &mut b, &mut ac)
        };
        peer.stop();
        assert!(matches!(peer.finish(deadline()).await, Err(Error::Stopped)));
        assert!(matches!(
            local.finish(deadline()).await,
            Err(Error::PeerClosed)
        ));
        peer_reports(client, case).await;
        assert!(!sender.is_running());
        return;
    }
    let held = match case {
        Case::QueuedTimeout(count) => count,
        _ => 32,
    };
    if !matches!(case, Case::PoolRejected) {
        for _ in 0..held {
            let invalid = SignedTransaction::new(request.signed().transaction().clone(), vec![]);
            assert!(matches!(
                a.handle
                    .submit_signature(SignTag::Create, invalid, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await,
                Err(CommandError::Signature(_))
            ));
        }
    }
    if matches!(case, Case::QueuedDisconnect) {
        b.stop();
        assert!(matches!(b.finish(deadline()).await, Err(Error::Stopped)));
        assert!(matches!(a.finish(deadline()).await, Err(Error::PeerClosed)));
        assert!(!sender.is_running());
        for _ in 0..held {
            assert_eq!(
                ac.recv(deadline()).await.unwrap().message.info,
                Payload::Info("bad_signature".into())
            );
        }
        peer_reports(&mut ac, case).await;
        return;
    }
    if matches!(
        case,
        Case::Broadcast
            | Case::PeerDisconnect
            | Case::SlowFundingSigned
            | Case::PoolRejected
            | Case::QueuedTimeout(_)
    ) {
        a.handle
            .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(&mut bc, Tag::FundingCreated).await;
        let signed = sign(&request, network, true);
        let hash = signed.hash();
        b.handle
            .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        if matches!(case, Case::QueuedTimeout(_)) {
            // The two funding_signed reports use the final ordinary slots.
            // Complete retirement before making any room on the client.
            assert!(matches!(
                a.finish(Instant::now()+Duration::from_secs(3)).await,
                Err(Error::Funding(error)) if matches!(*error,ae_node::channels::funding::Error::EventTimeout {ref state} if state=="awaiting_locked")
            ));
            assert!(!sender.is_running());
            for _ in 0..held {
                assert_eq!(
                    ac.recv(deadline()).await.unwrap().message.info,
                    Payload::Info("bad_signature".into())
                );
            }
            assert_eq!(
                ac.recv(deadline()).await.unwrap().message.info,
                Payload::Info("funding_signed".into())
            );
            assert_eq!(
                transaction_report(&mut ac, "funding_signed").await,
                signed.encode()
            );
            timeout_reports(&mut ac, "awaiting_locked").await;
            b.stop();
            let _ = b.finish(deadline()).await;
            return;
        }
        if matches!(case, Case::PoolRejected) {
            rejected_create(&mut a, &mut ac).await;
            assert!(!sender.is_running());
            transaction_report(&mut bc, "funding_created").await;
            assert!(
                matches!(b.finish(deadline()).await, Err(Error::Funding(error)) if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed))
            );
            return;
        }
        let pool = handle
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .admission
            .current()
            .unwrap()
            .client;
        within(async {
            loop {
                if pool.inspect(hash).unwrap().await.is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    if matches!(case, Case::SlowFundingSigned) {
        // Pool admission has already completed. Leave the info queue full
        // across the 500 ms delivery deadline, then resume the same client.
        tokio::time::sleep(Duration::from_millis(750)).await;
    }
    if matches!(case, Case::PeerDisconnect | Case::SlowFundingSigned) {
        for _ in 0..32 {
            assert_eq!(
                ac.recv(deadline()).await.unwrap().message.info,
                Payload::Info("bad_signature".into())
            );
        }
        assert_eq!(
            ac.recv(deadline()).await.unwrap().message.info,
            Payload::Info("funding_signed".into())
        );
        transaction_report(&mut ac, "funding_signed").await;
        b.stop();
        assert!(matches!(b.finish(deadline()).await, Err(Error::Stopped)));
        assert!(
            matches!(a.finish(deadline()).await, Err(Error::Funding(error)) if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed))
        );
        peer_reports(&mut ac, case).await;
        assert!(!sender.is_running());
        return;
    }
    a.stop();
    assert!(matches!(
        a.finish(Instant::now() + Duration::from_millis(40)).await,
        Err(Error::Timeout)
    ));
    assert!(
        sender.is_running(),
        "the run-loop cancellation dropped its phase transport"
    );
    if matches!(case, Case::Deadline) {
        assert!(matches!(a.finish(deadline()).await, Err(Error::Stopped)));
    }
    for _ in 0..32 {
        assert_eq!(
            ac.recv(deadline()).await.unwrap().message.info,
            Payload::Info("bad_signature".into())
        );
    }
    if !matches!(case, Case::Deadline) {
        assert_eq!(
            ac.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ExitReason::Local("stopped".into()))
        );
        let log = ac.recv(deadline()).await.unwrap();
        let Payload::Log(entries) = &log.message.info else {
            panic!("terminal debug log")
        };
        assert!(entries.iter().all(|entry| !matches!(
            entry.entry.value.as_report().map(|r| &r.info),
            Some(Payload::Died(_) | Payload::Log(_))
        )));
        assert!(matches!(a.finish(deadline()).await, Err(Error::Stopped)));
    }
    assert!(!sender.is_running());
    assert!(matches!(
        ac.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
    b.stop();
    let _ = b.finish(deadline()).await;
}
