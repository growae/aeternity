use super::*;
use crate::connection_policy::{Error as PolicyError, Reader, Source, Timeout, Wait};
use std::{future::Future, sync::Mutex, task::Poll};

struct Legacy;
impl Source for Legacy {
    fn timeout(&self, which: Timeout) -> Result<Duration, PolicyError> {
        if which == Timeout::Connect {
            Err(PolicyError::Unavailable)
        } else {
            Ok(Duration::from_millis(7))
        }
    }
    fn share(&self) -> Result<ae_types::Unsigned, PolicyError> {
        unreachable!()
    }
    fn connected_percent(&self) -> Result<u8, PolicyError> {
        unreachable!()
    }
}
#[test]
fn additive_wait_preserves_legacy_sources_and_explicit_finite_refusal() {
    let reader = Reader::new(Arc::new(Legacy));
    assert_eq!(
        reader.wait(Timeout::Handshake),
        Ok(Wait::Finite(Duration::from_millis(7)))
    );
    assert_eq!(reader.wait(Timeout::Connect), Err(PolicyError::Unavailable));
    assert_eq!(Wait::Infinity.finite(), Err(PolicyError::Value));
    assert_eq!(Wait::Finite(Duration::ZERO).finite(), Ok(Duration::ZERO));
    assert!(
        Config {
            handshake_timeout: Wait::Infinity,
            ..Default::default()
        }
        .validate()
        .is_ok()
    );
    assert!(
        Config {
            handshake_timeout: Duration::MAX.into(),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
}
struct Selected {
    value: Mutex<Result<Wait, PolicyError>>,
    calls: Mutex<Vec<Timeout>>,
}
impl Source for Selected {
    fn timeout(&self, _: Timeout) -> Result<Duration, PolicyError> {
        panic!("socket must select wait")
    }
    fn wait(&self, which: Timeout) -> Result<Wait, PolicyError> {
        self.calls.lock().unwrap().push(which);
        *self.value.lock().unwrap()
    }
    fn share(&self) -> Result<ae_types::Unsigned, PolicyError> {
        unreachable!()
    }
    fn connected_percent(&self) -> Result<u8, PolicyError> {
        unreachable!()
    }
}
#[tokio::test]
async fn infinity_handshake_survives_elapsed_finite_boundary_then_resumes_or_drops() {
    // Source-derived Connect/Noise infinity support, not a new native capture.
    // Exactly four owned pairs; virtual time is resumed before bounded IO/join.
    for policy in [false, true] {
        for complete in [false, true] {
            let (local, remote) = within(sockets()).await;
            let local_id = noise::Identity::from_secret([21; 32]);
            let remote_id = noise::Identity::from_secret([22; 32]);
            let network = network();
            let selected = Arc::new(Selected {
                value: Mutex::new(Ok(Wait::Infinity)),
                calls: Mutex::new(vec![]),
            });
            let source = policy.then(|| Reader::new(selected.clone()));
            let mut pending = Box::pin(establish_with_policy(
                local,
                &local_id,
                &network,
                noise::Role::Responder,
                Config {
                    handshake_timeout: Wait::Infinity,
                    ..Default::default()
                },
                source,
            ));
            tokio::time::pause();
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            tokio::time::advance(Duration::from_secs(60)).await;
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert_eq!(
                *selected.calls.lock().unwrap(),
                if policy {
                    vec![Timeout::Handshake]
                } else {
                    vec![]
                }
            );
            *selected.value.lock().unwrap() = Err(PolicyError::Unavailable);
            tokio::time::resume();
            if complete {
                let (a, b) = within(async {
                    tokio::join!(
                        pending,
                        establish(
                            remote,
                            &remote_id,
                            &network,
                            noise::Role::Initiator(local_id.public_key()),
                            Config {
                                handshake_timeout: Wait::Infinity,
                                ..Default::default()
                            }
                        )
                    )
                })
                .await;
                let (client, _, driver) = a.unwrap();
                let (other, _, other_driver) = b.unwrap();
                assert_eq!(client.peer(), remote_id.public_key());
                drop(driver);
                drop(other_driver);
                assert_eq!(
                    within(client.monitor().wait()).await.reason,
                    Error::Cancelled
                );
                assert!(other.is_closed());
            } else {
                drop(pending);
                let mut byte = [0];
                assert_eq!(
                    within(wire::read(&remote, &mut byte)).await,
                    Err(Error::Io(io::ErrorKind::UnexpectedEof))
                );
            }
            assert_eq!(
                *selected.calls.lock().unwrap(),
                if policy {
                    vec![Timeout::Handshake]
                } else {
                    vec![]
                }
            );
        }
    }
}
