use super::*;
use crate::connection_policy::{Error as PolicyError, Reader, Source, Timeout};
use std::sync::Mutex;

struct Policy {
    handshake: Mutex<Result<Duration, PolicyError>>,
    close: Mutex<Result<Duration, PolicyError>>,
    calls: Mutex<Vec<Timeout>>,
}
impl Policy {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            handshake: Mutex::new(Ok(Duration::from_secs(2))),
            close: Mutex::new(Ok(Duration::from_secs(10))),
            calls: Mutex::new(vec![]),
        })
    }
}
impl Source for Policy {
    fn timeout(&self, which: Timeout) -> Result<Duration, PolicyError> {
        self.calls.lock().unwrap().push(which);
        match which {
            Timeout::Handshake => *self.handshake.lock().unwrap(),
            Timeout::Close => *self.close.lock().unwrap(),
            _ => panic!("unexpected read {which:?}"),
        }
    }
    fn share(&self) -> Result<ae_types::Unsigned, PolicyError> {
        panic!("driver does not construct pings")
    }
    fn connected_percent(&self) -> Result<u8, PolicyError> {
        panic!("driver does not sample peers")
    }
}
async fn pair(policy: &Arc<Policy>) -> (Client, Events, Driver, Raw) {
    let (a, b) = sockets().await;
    let ka = noise::Identity::from_secret([1; 32]);
    let kb = noise::Identity::from_secret([2; 32]);
    let network = network();
    let (local, remote) = tokio::join!(
        establish_with_policy(
            a,
            &ka,
            &network,
            noise::Role::Initiator(kb.public_key()),
            Config {
                defer_pings: true,
                ..Default::default()
            },
            Some(Reader::new(policy.clone()))
        ),
        wire::handshake(
            &b,
            &kb,
            &network,
            noise::Role::Responder,
            Ok(Duration::from_secs(2).into())
        )
    );
    let (client, events, driver) = local.unwrap();
    (
        client,
        events,
        driver,
        Raw {
            socket: b,
            crypto: remote.unwrap(),
        },
    )
}

#[tokio::test]
async fn close_reads_current_policy_after_write_and_never_rearms_an_existing_timer() {
    for value in [
        Ok(Duration::ZERO),
        Ok(Duration::from_millis(150)),
        Err(PolicyError::Value),
        Err(PolicyError::Unavailable),
    ] {
        let policy = Policy::new();
        let (client, _events, driver, mut raw) = pair(&policy).await;
        assert_eq!(*policy.calls.lock().unwrap(), [Timeout::Handshake]);
        *policy.close.lock().unwrap() = value;
        client.disconnect();
        let task = tokio::spawn(driver.run());
        assert_eq!(within(raw.receive()).await.kind(), Kind::Close);
        // The packet is delivered even when the post-send timeout read fails.
        assert_eq!(
            *policy.calls.lock().unwrap(),
            [Timeout::Handshake, Timeout::Close]
        );
        *policy.close.lock().unwrap() = Ok(Duration::from_secs(60));
        client.disconnect();
        let exit = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            exit.reason,
            match value {
                Ok(_) => Error::LocalClose,
                Err(e) => Error::Policy(e),
            }
        );
        assert_eq!(
            *policy.calls.lock().unwrap(),
            [Timeout::Handshake, Timeout::Close]
        );
        assert!(client.is_closed());
    }
}

async fn record(socket: &TcpStream) -> Vec<u8> {
    let mut prefix = [0; 2];
    within(wire::read(socket, &mut prefix)).await.unwrap();
    let mut bytes = vec![0; usize::from(u16::from_be_bytes(prefix))];
    within(wire::read(socket, &mut bytes)).await.unwrap();
    bytes
}

#[tokio::test]
async fn noise_captures_policy_once_and_resets_receive_timeout_between_messages() {
    let policy = Policy::new();
    *policy.handshake.lock().unwrap() = Ok(Duration::from_secs(1));
    let (a, b) = sockets().await;
    let ka = noise::Identity::from_secret([1; 32]);
    let kb = noise::Identity::from_secret([2; 32]);
    let network = network();
    let mut remote =
        noise::Handshake::new(&kb, &network, noise::Role::Initiator(ka.public_key())).unwrap();
    let source = Reader::new(policy.clone());
    let start = Instant::now();
    let (established, ()) = tokio::join!(
        establish_with_policy(
            a,
            &ka,
            &network,
            noise::Role::Responder,
            Config::default(),
            Some(source)
        ),
        async {
            tokio::time::sleep(Duration::from_millis(650)).await;
            wire::write(
                &b,
                &noise::record::encode(&remote.write().unwrap()).unwrap(),
            )
            .await
            .unwrap();
            remote.read(&record(&b).await).unwrap();
            *policy.handshake.lock().unwrap() = Err(PolicyError::Unavailable);
            tokio::time::sleep(Duration::from_millis(650)).await;
            wire::write(
                &b,
                &noise::record::encode(&remote.write().unwrap()).unwrap(),
            )
            .await
            .unwrap();
        }
    );
    assert!(start.elapsed() > Duration::from_secs(1));
    let (client, _events, driver) = established.unwrap();
    assert_eq!(client.peer(), kb.public_key());
    assert_eq!(*policy.calls.lock().unwrap(), [Timeout::Handshake]);
    drop(driver);
    assert!(client.is_closed());
}

#[tokio::test]
async fn noise_invalid_receive_timeout_is_consumed_after_the_initiator_first_write() {
    for timeout in [
        Err(PolicyError::Value),
        Ok(Duration::from_millis(u64::from(u32::MAX) + 1)),
    ] {
        let policy = Policy::new();
        *policy.handshake.lock().unwrap() = timeout;
        let (a, b) = sockets().await;
        let ka = noise::Identity::from_secret([1; 32]);
        let kb = noise::Identity::from_secret([2; 32]);
        let network = network();
        let mut remote = noise::Handshake::new(&kb, &network, noise::Role::Responder).unwrap();
        let (result, bytes) = tokio::join!(
            establish_with_policy(
                a,
                &ka,
                &network,
                noise::Role::Initiator(kb.public_key()),
                Config::default(),
                Some(Reader::new(policy.clone()))
            ),
            record(&b)
        );
        assert!(matches!(result, Err(Error::Policy(PolicyError::Value))));
        remote.read(&bytes).unwrap();
        assert!(remote.is_my_turn());
        assert_eq!(*policy.calls.lock().unwrap(), [Timeout::Handshake]);
    }
}

#[tokio::test]
async fn noise_partial_payload_activity_resets_idle_timeout_but_idle_peer_expires() {
    let (a, b) = sockets().await;
    let ka = noise::Identity::from_secret([1; 32]);
    let kb = noise::Identity::from_secret([2; 32]);
    let network = network();
    let mut remote =
        noise::Handshake::new(&kb, &network, noise::Role::Initiator(ka.public_key())).unwrap();
    let first = noise::record::encode(&remote.write().unwrap()).unwrap();
    let (result, ()) = tokio::join!(
        wire::handshake(
            &a,
            &ka,
            &network,
            noise::Role::Responder,
            Ok(Duration::from_millis(400).into())
        ),
        async {
            // Each chunk arrives inside the idle bound; their total exceeds it.
            for chunk in [&first[..4], &first[4..8], &first[8..]] {
                tokio::time::sleep(Duration::from_millis(250)).await;
                wire::write(&b, chunk).await.unwrap();
            }
            remote.read(&record(&b).await).unwrap();
            // Do not send the final message: that distinct receive must expire.
        }
    );
    assert!(matches!(result, Err(Error::Timeout)));
}

#[tokio::test]
async fn noise_expansion_failure_precedes_handshake_output() {
    let policy = Policy::new();
    *policy.handshake.lock().unwrap() = Err(PolicyError::Expansion);
    let (a, b) = sockets().await;
    let ka = noise::Identity::from_secret([1; 32]);
    let kb = noise::Identity::from_secret([2; 32]);
    let network = network();
    let result = within(establish_with_policy(
        a,
        &ka,
        &network,
        noise::Role::Initiator(kb.public_key()),
        Config::default(),
        Some(Reader::new(policy.clone())),
    ))
    .await;
    assert!(matches!(result, Err(Error::Policy(PolicyError::Expansion))));
    within(b.readable()).await.unwrap();
    assert_eq!(b.try_read(&mut [0u8; 1]).unwrap(), 0);
    assert_eq!(*policy.calls.lock().unwrap(), [Timeout::Handshake]);
}
