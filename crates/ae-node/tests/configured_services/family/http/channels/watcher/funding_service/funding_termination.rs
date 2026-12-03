use super::*;
use ae_node::channels::{client::ExitReason, funding_service::Running};
#[derive(Clone, Copy)]
pub(super) enum Case {
    Signing,
    Deadline,
    Broadcast,
    PeerDisconnect,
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
async fn funded_peer_disconnect_preserves_native_terminal_reason() {
    super::run(super::Case::FundingTermination(Case::PeerDisconnect)).await;
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (Running, Receiver, Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
    sender: ae_channels::noise::session::Sender,
) {
    for _ in 0..32 {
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
    if matches!(case, Case::Broadcast | Case::PeerDisconnect) {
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
            .submit_signature(SignTag::FundingCreated, signed, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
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
    if matches!(case, Case::PeerDisconnect) {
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
        assert_eq!(
            ac.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ExitReason::Atom("disconnect".into()))
        );
        assert!(matches!(
            ac.recv(deadline()).await.unwrap().message.info,
            Payload::Log(_)
        ));
        assert!(matches!(
            ac.recv(deadline()).await,
            Err(ae_node::channels::client::Error::Closed)
        ));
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
