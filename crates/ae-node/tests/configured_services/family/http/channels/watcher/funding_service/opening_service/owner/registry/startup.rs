use super::*;
use ae_channels::startup::{Limits, Params};
use ae_node::channels::{
    client::{Attachment, Error as ClientError},
    startup::{Target, UseError},
};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Lease(Arc<AtomicUsize>);
impl Lease {
    fn new(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count.clone())
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
fn params(channel: [u8; 32], token: &ae_channels::cache::Token) -> Params {
    let query = format!(
        "protocol=json-rpc&role=initiator&host=unused.example&port=3014&existing_channel_id={}&existing_fsm_id={}",
        api::encode(ApiType::Channel, &channel),
        token.for_client().replace('+', "%2B").replace('=', "%3D")
    );
    Params::parse(query.as_bytes(), Limits::default()).unwrap()
}
async fn admitted(count: &Arc<AtomicUsize>) -> Result<Option<Lease>, &'static str> {
    Ok(Some(Lease::new(count)))
}

pub(super) async fn established(
    node: &ae_node::runtime::Handle,
    owners: (service::Running, service::Running),
    clients: (&mut Receiver, &mut Receiver),
    token: &ae_channels::cache::Token,
    channel: [u8; 32],
) {
    let (mut a, mut b) = owners;
    let (ac, _bc) = clients;
    let count = Arc::new(AtomicUsize::new(0));
    let query = params(channel, token);
    let importer = node.importer().unwrap();
    let mut held = vec![];
    while let Ok(p) = importer.service_work(1) {
        held.push(p);
        assert!(held.len() < 1024);
    }
    assert!(!held.is_empty());
    let request = node
        .prepare_channel_startup(&query, || admitted(&count), deadline())
        .await
        .unwrap();
    assert!(
        matches!(request.target(),Target::Live {channel:c,actor} if *c==channel && actor.id==a.handle.id())
    );
    assert!(!request.parsed().options.contains_key("initiator"));
    assert!(matches!(
        request.restore(deadline()).await,
        Err(UseError::Route)
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    // A live registry hit succeeded despite exhausted chain reads.
    drop(held);
    let wrong = ae_channels::cache::Token::from_bytes([42; 32]);
    let bad = node
        .prepare_channel_startup(&params(channel, &wrong), || admitted(&count), deadline())
        .await
        .unwrap();
    let (attachment, _receiver) = Attachment::new().unwrap();
    assert!(
        matches!(bad.reconnect_client(attachment,deadline()).unwrap().wait(deadline()).await,
        Err(updates::CommandError::Client(e)) if matches!(e.as_ref(),ClientError::Authentication))
    );
    drop(bad);
    let (attachment, receiver) = Attachment::new().unwrap();
    assert!(
        matches!(request.reconnect_client(attachment.clone(),deadline()).unwrap().wait(deadline()).await,
        Err(updates::CommandError::Client(e)) if matches!(e.as_ref(),ClientError::ExistingClient(id) if *id==ac.id()))
    );
    let old_client = ac.id();
    drop(std::mem::replace(ac, receiver));
    // Dropping a receiver delivers DOWN asynchronously. An authenticated
    // retry may still observe that exact old client until the actor handles it.
    tokio::time::timeout_at(deadline(), async {
        loop {
            match request.reconnect_client(attachment.clone(), deadline()).unwrap().wait(deadline()).await {
                Ok(updates::Reply::Done) => break,
                Err(updates::CommandError::Client(e)) if matches!(e.as_ref(), ClientError::ExistingClient(id) if *id == old_client) => tokio::task::yield_now().await,
                result => panic!("reattachment after client DOWN: {result:?}"),
            }
        }
    }).await.unwrap();
    assert!(up(ac).await.matches(token));
    drop(request);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    a.stop();
    b.stop();
    let _ = tokio::join!(a.finish(deadline()), b.finish(deadline()));
    tokio::time::timeout_at(deadline(), async {
        while !node
            .channel_cache_status(channel, deadline())
            .await
            .unwrap()
            .state
            .in_ram
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        node.channel_by_role(channel, Role::Initiator)
            .unwrap()
            .is_none()
    );
    let bad = node
        .prepare_channel_startup(&params(channel, &wrong), || admitted(&count), deadline())
        .await
        .unwrap();
    assert!(matches!(bad.restore(deadline()).await,
        Err(UseError::Restore(ae_node::channels::restore::Error::Cache(ae_node::channels::cache::Error::Cache(e)))) if matches!(e.as_ref(),ae_channels::cache::Error::InvalidFsmId)));
    drop(bad);
    let request = node
        .prepare_channel_startup(&query, || admitted(&count), deadline())
        .await
        .unwrap();
    assert!(
        matches!(request.target(),Target::Cached(id) if id.channel==channel && id.account==payer().public_key())
    );
    let (attachment, _receiver) = Attachment::new().unwrap();
    assert!(matches!(
        request.reconnect_client(attachment, deadline()),
        Err(UseError::Route)
    ));
    let (restored, _receiver) = request.restore(deadline()).await.unwrap();
    assert_eq!(restored.owner.id().channel, channel);
    assert_eq!(restored.state.latest_signed().unwrap().0, 1u64.into());
    assert_ne!(restored.handler.port, request.parsed().handler.port);
    assert!(
        restored
            .owner
            .authenticate(token.clone(), deadline())
            .await
            .unwrap()
    );
    drop((restored, request));
    assert_eq!(count.load(Ordering::SeqCst), 0);
}
