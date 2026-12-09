use super::*;
use ae_p2p::connection_policy::{Error as PolicyError, Reader, Source, Timeout, Wait};
use std::sync::Mutex;

#[derive(Default)]
struct Policy(Mutex<Vec<Timeout>>);
impl Source for Policy {
    fn timeout(&self, _: Timeout) -> Result<Duration, PolicyError> {
        panic!("no finite reader selected before handshake completes")
    }
    fn wait(&self, which: Timeout) -> Result<Wait, PolicyError> {
        self.0.lock().unwrap().push(which);
        assert!(matches!(which, Timeout::Connect | Timeout::Handshake));
        Ok(Wait::Infinity)
    }
    fn share(&self) -> Result<Unsigned, PolicyError> {
        unreachable!()
    }
    fn connected_percent(&self) -> Result<u8, PolicyError> {
        unreachable!()
    }
}
#[tokio::test]
async fn infinity_dial_and_probe_use_selected_wait_and_keep_terminal_ownership() {
    for use_policy in [false, true] {
        for probe in [false, true] {
            let policy = Arc::new(Policy::default());
            let mut sockets = Sockets::with_policy(
                identity(1),
                network(),
                Settings {
                    connect_timeout: Wait::Infinity,
                    runtime: net::Config {
                        handshake_timeout: Wait::Infinity,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                use_policy.then(|| Reader::new(policy.clone())),
            )
            .unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let token = tokens(1)[0];
            sockets
                .dial(token, peer(identity(2).public_key(), &listener), probe)
                .unwrap();
            if probe {
                let (event, accepted) =
                    within(async { tokio::join!(sockets.next(), listener.accept()) }).await;
                assert!(
                    matches!(event, Some(Event::Probe { token: got, result: Ok(()), .. }) if got == token)
                );
                eof(&accepted.unwrap().0).await;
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
                            net::Config::default(),
                        )
                        .await
                        .unwrap()
                    })
                })
                .await;
                let Some(Event::Ready(ready)) = event else {
                    panic!("ordinary outgoing handshake")
                };
                let (_other, _events, driver) = remote;
                let task = tokio::spawn(driver.run());
                assert_eq!(sockets.occupied(), 1);
                sockets.stop();
                // A handed-off driver retains its slot until actual terminal completion.
                assert_eq!(sockets.occupied(), 1);
                drop(ready);
                assert!(
                    matches!(within(sockets.next()).await, Some(Event::Closed { token: got, .. }) if got == token)
                );
                within(task).await.unwrap();
            }
            let expected = if !use_policy {
                vec![]
            } else if probe {
                vec![Timeout::Connect]
            } else {
                vec![Timeout::Connect, Timeout::Handshake]
            };
            assert_eq!(*policy.0.lock().unwrap(), expected);
            assert_eq!(sockets.occupied(), 0);
            sockets.stop();
            assert!(sockets.next().await.is_none());
        }
    }
}
#[tokio::test]
async fn infinity_pending_handshake_cancel_and_stop_drop_owned_socket_work() {
    for cancel in [false, true] {
        let policy = Arc::new(Policy::default());
        let mut sockets = Sockets::with_policy(
            identity(1),
            network(),
            Settings::default(),
            Some(Reader::new(policy.clone())),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (local, _) = listener.accept().await.unwrap();
        let token = tokens(1)[0];
        sockets.inbound(token, local).unwrap();
        within(async {
            loop {
                tokio::select! {
                    _ = sockets.next() => panic!("held peer cannot complete handshake"),
                    _ = tokio::task::yield_now() => (),
                }
                if !policy.0.lock().unwrap().is_empty() {
                    break;
                }
            }
        })
        .await;
        assert_eq!(*policy.0.lock().unwrap(), [Timeout::Handshake]);
        assert_eq!(sockets.occupied(), 1);
        if cancel {
            assert!(sockets.cancel(token));
            assert!(!sockets.cancel(token));
        } else {
            sockets.stop();
        }
        assert_eq!(sockets.occupied(), 0);
        eof(&remote).await;
        sockets.stop();
        assert!(sockets.next().await.is_none());
    }
}
