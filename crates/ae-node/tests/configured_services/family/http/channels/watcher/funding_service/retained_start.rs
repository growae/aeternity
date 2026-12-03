use super::*;
use ae_node::channels::{
    funding_service as funding, update_service as updates, update_session as round,
};
#[tokio::test]
async fn invalid_update_construction_retains_funding_cache_and_pending_receipt_for_retry() {
    super::run(super::Case::RetainedStart).await;
}
pub(super) async fn run(
    node: &ae_node::runtime::Handle,
    a: funding::Established,
    b: funding::Established,
    original: funding::Handle,
    signed: ae_execution::channels::state::Signed,
) {
    let channel = a.funding.exchange().channel();
    let mut late = original
        .submit_signature(SignTag::Create, signed, deadline())
        .unwrap();
    let mut owner = Some(a);
    let mut invalid = round::Config::default();
    invalid.execution.state.max_depth = 129;
    assert!(matches!(
        funding::Established::updates_retained(&mut owner, node, invalid),
        Err(round::Error::Configuration)
    ));
    let a = owner.as_ref().unwrap();
    assert_eq!(a.funding.exchange().channel(), channel);
    assert_eq!(a.pending_inputs(), 1);
    assert_eq!(
        a.funding
            .cache()
            .unwrap()
            .fetch(deadline())
            .await
            .unwrap()
            .state
            .latest_signed()
            .unwrap()
            .0,
        1.into()
    );
    assert!(matches!(
        late.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(CommandError::Timeout)
    ));
    let session =
        funding::Established::updates_retained(&mut owner, node, Default::default()).unwrap();
    assert!(owner.is_none());
    let a = node
        .resume_channel_updates(
            updates::Handoff {
                session,
                reason: updates::Reason::Requested,
            },
            Default::default(),
        )
        .unwrap();
    let b = node.start_channel_updates(b, Default::default()).unwrap();
    late.wait(deadline()).await.unwrap();
    update_service::finish(a, b, 1).await;
}
