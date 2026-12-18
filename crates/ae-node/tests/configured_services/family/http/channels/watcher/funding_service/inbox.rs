use super::*;
use ae_node::channels::{funding_service as funding, update_service as service, updates::Block};
#[derive(Clone, Copy)]
pub(super) enum Case {
    Mixed,
    Busy,
    Timer,
    RetainedInvalid,
    RetainedCapacity,
}
#[tokio::test]
async fn handoff_retains_original_handles_status_and_cross_api_command_order() {
    super::run(super::Case::Inbox(Case::Mixed)).await;
}
#[tokio::test]
async fn signing_handoff_retains_postponed_commands_and_replays_after_state_change() {
    super::run(super::Case::Inbox(Case::Busy)).await;
}
#[tokio::test]
async fn same_state_handoff_does_not_extend_absolute_idle_deadline() {
    super::run(super::Case::Inbox(Case::Timer)).await;
}
#[tokio::test]
async fn rejected_resume_returns_exact_event_owner_and_keeps_original_receipts() {
    super::run(super::Case::Inbox(Case::RetainedInvalid)).await;
}
#[tokio::test]
async fn full_handoff_inbox_rejects_resume_without_losing_event_or_postponed_signatures() {
    super::run(super::Case::Inbox(Case::RetainedCapacity)).await;
}
#[path = "inbox/resume.rs"]
mod resume;

fn query() -> ae_node::channels::client::HistoryQuery {
    ae_node::channels::client::HistoryQuery::new(
        64,
        Some(vec!["drop".into()]),
        Some(vec!["signed".into()]),
    )
    .unwrap()
}
async fn dropped(owner: &service::Handle) -> ae_node::channels::client::HistorySnapshot {
    let service::Reply::History(history) = owner
        .history(query(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("drop history")
    };
    assert_eq!(history.json(4096).unwrap(), b"[]");
    history
}
async fn transfer(
    network: &ae_protocol::NetworkProfile,
    a: &service::Handle,
    b: &service::Handle,
    ac: &mut Receiver,
    bc: &mut Receiver,
    request: Arc<ae_channels::signing::Request>,
) {
    a.submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(bc, Tag::UpdateAck).await;
    b.submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::update(ac, 2).await;
    update_service::update(bc, 2).await;
    update_service::open(a, 2).await;
    update_service::open(b, 2).await;
}
pub(super) async fn run(
    case: Case,
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut ac, mut bc): (
        funding::Established,
        funding::Established,
        Receiver,
        Receiver,
    ),
    funding_handle: funding::Handle,
    signed: ae_execution::channels::state::Signed,
) {
    let mut a = node.start_channel_updates(a, Default::default()).unwrap();
    let original = a.handle.clone();
    if matches!(case, Case::Timer) {
        original
            .history(query(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        original
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let mut a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        assert!(
            matches!(a.finish(Instant::now()+Duration::from_millis(250)).await,Err(service::Error::EventTimeout(state)) if state=="open")
        );
        b.shutdown().await;
        return;
    }
    let b = node.start_channel_updates(b, Default::default()).unwrap();
    if matches!(case, Case::RetainedCapacity) {
        resume::capacity(node, network, (a, b, ac, bc)).await;
        return;
    }
    if matches!(case, Case::Mixed | Case::RetainedInvalid) {
        // Both calls are admitted before yielding; the second must remain in
        // the original receiver when the first transfers its owner.
        let mut handoff = original.handoff(deadline()).unwrap();
        let mut before = original.history(query(), deadline()).unwrap();
        handoff.wait(deadline()).await.unwrap();
        let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert!(matches!(
            before
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        let mut late = funding_handle
            .submit_signature(SignTag::Create, signed, deadline())
            .unwrap();
        let mut after = original.history(query(), deadline()).unwrap();
        let handoff = if matches!(case, Case::RetainedInvalid) {
            resume::invalid(node, handoff)
        } else {
            handoff
        };
        let a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        let service::Reply::History(snapshot) = before.wait(deadline()).await.unwrap() else {
            panic!("history before signature")
        };
        assert_eq!(snapshot.entries().len(), 0);
        late.wait(deadline()).await.unwrap();
        let service::Reply::History(snapshot) = after.wait(deadline()).await.unwrap() else {
            panic!("history after signature")
        };
        assert_eq!(snapshot.entries().len(), 1);
        original
            .update(
                update_service::transfer(),
                Block::Hash(ae_types::Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(&mut ac, Tag::Update).await;
        transfer(network, &original, &b.handle, &mut ac, &mut bc, request).await;
        assert_eq!(original.status(), a.handle.status());
        update_service::finish(a, b, 2).await;
    } else {
        original
            .update(
                update_service::transfer(),
                Block::Hash(ae_types::Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(&mut ac, Tag::Update).await;
        let sent = signed.encode();
        let mut funding = funding_handle
            .submit_signature(SignTag::Create, signed, deadline())
            .unwrap();
        let mut rejection = original
            .reject_signature(Tag::Create, 42, deadline())
            .unwrap();
        assert!(matches!(
            funding
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(CommandError::Timeout)
        ));
        assert!(matches!(
            rejection
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        original
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
        assert_eq!(handoff.session.pending_inputs(), 2);
        let a = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        assert!(matches!(
            funding
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(CommandError::Timeout)
        ));
        assert!(matches!(
            rejection
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        assert!(dropped(&original).await.entries().is_empty());
        transfer(network, &original, &b.handle, &mut ac, &mut bc, request).await;
        funding.wait(deadline()).await.unwrap();
        assert!(matches!(
            rejection.wait(deadline()).await,
            Ok(service::Reply::Done)
        ));
        // The two earlier casts replay in mailbox order after entering open.
        // History returns the newest first, preserving the original payloads.
        use ae_node::channels::client::HistoryValue;
        let log = dropped(&original).await;
        assert_eq!(log.entries().len(), 2);
        assert_eq!(
            log.entries()[0].entry.value.as_ref(),
            &HistoryValue::SignatureError {
                tag: Tag::Create,
                code: 42,
            }
        );
        assert_eq!(
            log.entries()[1].entry.value.as_ref(),
            &HistoryValue::Signature {
                tag: Tag::Create,
                transaction: sent.into(),
            }
        );
        update_service::finish(a, b, 2).await;
    }
    assert!(matches!(
        original.history(query(), deadline()),
        Err(service::CommandError::Closed)
    ));
}
