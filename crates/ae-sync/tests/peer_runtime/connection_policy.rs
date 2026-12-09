use super::*;
use ae_p2p::connection_policy::{Error as PolicyError, Reader, Source, Timeout};
use ae_types::Unsigned;
use std::sync::Mutex;

struct Policy {
    share: Mutex<Result<Unsigned, PolicyError>>,
    percent: Mutex<Result<u8, PolicyError>>,
    calls: Mutex<Vec<&'static str>>,
}
impl Policy {
    fn new(share: u64) -> Arc<Self> {
        Arc::new(Self {
            share: Mutex::new(Ok(share.into())),
            percent: Mutex::new(Ok(10)),
            calls: Mutex::new(vec![]),
        })
    }
    fn config(self: &Arc<Self>) -> peer::Config {
        peer::Config {
            connection_policy: Some(Reader::new(self.clone())),
            ..Default::default()
        }
    }
}
impl Source for Policy {
    fn timeout(&self, _: Timeout) -> Result<Duration, PolicyError> {
        panic!("peer lane does not read timeouts")
    }
    fn share(&self) -> Result<Unsigned, PolicyError> {
        self.calls.lock().unwrap().push("share");
        self.share.lock().unwrap().clone()
    }
    fn connected_percent(&self) -> Result<u8, PolicyError> {
        self.calls.lock().unwrap().push("percent");
        *self.percent.lock().unwrap()
    }
}

#[tokio::test]
async fn live_ping_response_overwrites_local_share_and_zero_skips_sampling_policy() {
    let node = Node::new();
    let policy = Policy::new(0);
    *policy.percent.lock().unwrap() = Err(PolicyError::Value);
    let app = start(&node, config(), policy.config()).await;
    let (remote, _events, task) = connect(&node, &app).await;
    let first = response(&remote, &ping(&node, 2, true)).await;
    assert_eq!(body(&first).fields()["share"], Value::Integer(0.into()));
    assert!(
        policy
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| *call == "share")
    );
    *policy.share.lock().unwrap() = Err(PolicyError::Value);
    let answered = response(&remote, &ping(&node, 2, true)).await;
    assert_eq!(body(&answered).fields()["share"], Value::Integer(0.into()));
    assert!(
        policy
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| *call == "share")
    );
    *policy.share.lock().unwrap() = Ok(7.into());
    *policy.percent.lock().unwrap() = Ok(42);
    let request = alter(
        &ping(&node, 2, true),
        &[("share", Value::Integer(2.into()))],
    );
    let answered = response(&remote, &request).await;
    assert_eq!(body(&answered).fields()["share"], Value::Integer(2.into()));
    assert_eq!(
        body(&answered).fields()["port"],
        body(&first).fields()["port"]
    );
    {
        let calls = policy.calls.lock().unwrap();
        assert_eq!(&calls[calls.len() - 2..], &["share", "percent"]);
    }
    *policy.percent.lock().unwrap() = Err(PolicyError::Unavailable);
    assert!(
        within(remote.request(&request, None).unwrap())
            .await
            .is_err()
    );
    within(task).await.unwrap();
    stop(app).await;
}

#[tokio::test]
async fn scheduled_ping_and_followup_probe_each_read_current_share_and_percentage() {
    let node = Node::new();
    let policy = Policy::new(1);
    let mut c = config();
    c.registry.policy.maximum_outbound = 1.into();
    let app = start(&node, c, policy.config()).await;
    let (_, remote) = identities();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = ae_p2p::discovery::Peer {
        id: remote.public_key(),
        address: Ipv4Addr::LOCALHOST,
        source: Ipv4Addr::LOCALHOST,
        host: b"127.0.0.1".to_vec(),
        port: listener.local_addr().unwrap().port(),
        trusted: false,
    };
    app.network
        .command(Command::Add(peer.clone()))
        .unwrap()
        .wait()
        .await
        .unwrap();
    app.network
        .command(Command::Connect(Some(peer.id)))
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (socket, _) = within(listener.accept()).await.unwrap();
    let (client, mut events, task) =
        establish(&node, socket, &remote, noise::Role::Responder).await;
    let first = incoming(&mut events).await;
    assert_eq!(first.message().fields()["share"], Value::Integer(1.into()));
    assert_eq!(*policy.calls.lock().unwrap(), ["share", "percent"]);
    *policy.share.lock().unwrap() = Ok(2.into());
    *policy.percent.lock().unwrap() = Ok(70);
    client
        .send(&Message::response_ok(&ping(&node, 1, true), Default::default()).unwrap())
        .unwrap()
        .await
        .unwrap();
    let probe = incoming(&mut events).await;
    assert_eq!(probe.message().version(), 2);
    assert_eq!(probe.message().fields()["share"], Value::Integer(2.into()));
    assert_eq!(
        *policy.calls.lock().unwrap(),
        ["share", "percent", "share", "percent"]
    );
    client.shutdown();
    within(task).await.unwrap();
    stop(app).await;
}

#[tokio::test]
async fn expansion_failure_is_not_hidden_by_reply_share_or_zero_sampling() {
    let node = Node::new();
    let policy = Policy::new(0);
    *policy.percent.lock().unwrap() = Err(PolicyError::Expansion);
    let app = start(&node, config(), policy.config()).await;
    let (remote, _events, task) = connect(&node, &app).await;
    let first = response(&remote, &ping(&node, 2, true)).await;
    assert_eq!(body(&first).fields()["share"], Value::Integer(0.into()));
    assert!(
        policy
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| *call == "share")
    );
    *policy.share.lock().unwrap() = Err(PolicyError::Expansion);
    assert!(
        within(remote.request(&ping(&node, 2, true), None).unwrap())
            .await
            .is_err()
    );
    assert!(
        policy
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| *call == "share")
    );
    within(task).await.unwrap();
    stop(app).await;
}
