use super::*;
use ae_p2p::connection_policy::{Error as PolicyError, Reader, Source, Timeout};
use std::sync::Mutex;

struct Policy {
    first: Mutex<Result<Duration, PolicyError>>,
    calls: Mutex<Vec<Timeout>>,
}
impl Policy {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            first: Mutex::new(Ok(Duration::from_secs(10))),
            calls: Mutex::new(vec![]),
        })
    }
}
impl Source for Policy {
    fn timeout(&self, which: Timeout) -> Result<Duration, PolicyError> {
        self.calls.lock().unwrap().push(which);
        if which == Timeout::FirstPing {
            *self.first.lock().unwrap()
        } else {
            Ok(Duration::from_secs(2))
        }
    }
    fn share(&self) -> Result<Unsigned, PolicyError> {
        panic!("transport does not construct ping")
    }
    fn connected_percent(&self) -> Result<u8, PolicyError> {
        panic!("transport does not sample")
    }
}
fn sockets(policy: &Arc<Policy>) -> Sockets {
    Sockets::with_policy(
        identity(1),
        network(),
        Settings::default(),
        Some(Reader::new(policy.clone())),
    )
    .unwrap()
}

#[tokio::test]
async fn inbound_policy_reads_first_ping_after_authentication_and_keeps_armed_deadline() {
    for first in [
        Ok(Duration::from_millis(150)),
        Err(PolicyError::Value),
        Err(PolicyError::Unavailable),
    ] {
        let policy = Policy::new();
        let mut sockets = sockets(&policy);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (local, _) = listener.accept().await.unwrap();
        sockets.inbound(tokens(1)[0], local).unwrap();
        assert!(policy.calls.lock().unwrap().is_empty());
        tokio::select! {
            _ = sockets.next() => panic!("unauthenticated"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => (),
        }
        assert_eq!(*policy.calls.lock().unwrap(), [Timeout::Handshake]);
        *policy.first.lock().unwrap() = first;
        let remote_id = identity(2);
        let network = network();
        let handshake = net::establish(
            remote,
            &remote_id,
            &network,
            noise::Role::Initiator(identity(1).public_key()),
            Default::default(),
        );
        let mut observed = None;
        let mut handshake = std::pin::pin!(handshake);
        let established = within(async {
            loop {
                tokio::select! {
                    result = &mut handshake => break result.unwrap(),
                    event = sockets.next(), if observed.is_none() => observed = Some(event.unwrap()),
                }
            }
        }).await;
        let (remote, _events, driver) = established;
        let task = tokio::spawn(driver.run());
        if observed.is_none() {
            tokio::select! {
                event = sockets.next() => observed = Some(event.unwrap()),
                _ = async {
                    while !policy.calls.lock().unwrap().contains(&Timeout::FirstPing) { tokio::task::yield_now().await; }
                } => (),
            }
        }
        assert_eq!(
            *policy.calls.lock().unwrap(),
            [Timeout::Handshake, Timeout::FirstPing]
        );
        *policy.first.lock().unwrap() = Ok(Duration::from_secs(60));
        let event = match observed {
            Some(event) => event,
            None => tokio::time::timeout(Duration::from_secs(1), sockets.next())
                .await
                .unwrap()
                .unwrap(),
        };
        let Event::Failed { error, .. } = event else {
            panic!("failed admission expected")
        };
        assert_eq!(
            error,
            match first {
                Ok(_) => Error::Timeout(Stage::FirstPing),
                Err(e) => Error::Policy(e),
            }
        );
        assert_eq!(sockets.occupied(), 0);
        within(task).await.unwrap();
        assert!(remote.is_closed());
        assert_eq!(
            *policy.calls.lock().unwrap(),
            [Timeout::Handshake, Timeout::FirstPing]
        );
        sockets.stop();
        assert!(sockets.next().await.is_none());
    }
}

#[tokio::test]
async fn outgoing_dial_and_probe_read_only_the_policy_they_consume() {
    for probe in [false, true] {
        let policy = Policy::new();
        *policy.first.lock().unwrap() = Err(PolicyError::Unavailable);
        let mut sockets = sockets(&policy);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        sockets
            .dial(
                tokens(1)[0],
                peer(identity(2).public_key(), &listener),
                probe,
            )
            .unwrap();
        assert!(policy.calls.lock().unwrap().is_empty());
        if probe {
            let (event, accepted) =
                within(async { tokio::join!(sockets.next(), listener.accept()) }).await;
            assert!(matches!(event, Some(Event::Probe { result: Ok(()), .. })));
            eof(&accepted.unwrap().0).await;
            assert_eq!(*policy.calls.lock().unwrap(), [Timeout::Connect]);
        } else {
            let remote_id = identity(2);
            let network = network();
            let (event, remote) = within(async {
                tokio::join!(sockets.next(), async {
                    let (socket, _) = listener.accept().await.unwrap();
                    net::establish(
                        socket,
                        &remote_id,
                        &network,
                        noise::Role::Responder,
                        Default::default(),
                    )
                    .await
                    .unwrap()
                })
            })
            .await;
            let Some(Event::Ready(ready)) = event else {
                panic!("ready outgoing")
            };
            assert!(!ready.inbound);
            assert_eq!(
                *policy.calls.lock().unwrap(),
                [Timeout::Connect, Timeout::Handshake]
            );
            let (_client, _events, driver) = remote;
            let task = tokio::spawn(driver.run());
            drop(ready);
            assert!(matches!(
                within(sockets.next()).await,
                Some(Event::Closed { .. })
            ));
            within(task).await.unwrap();
        }
        assert_eq!(sockets.occupied(), 0);
        sockets.stop();
        assert!(sockets.next().await.is_none());
    }
}
