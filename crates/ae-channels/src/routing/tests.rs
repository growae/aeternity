use super::*;
use crate::{
    codec::{Data, Limits, Open, Reestablish},
    noise::{
        Role,
        connection::Connection,
        session::{Budget, Config as SessionConfig},
    },
};
use serde_json::Value;
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};

const MEMORY: usize = 8 * 1024 * 1024;
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn key() -> Key {
    Key::Open {
        responder: [2; 32],
        initiator: Initiator::Exact([1; 32]),
        port: 3000,
    }
}
fn wild() -> Key {
    Key::Open {
        responder: [2; 32],
        initiator: Initiator::Any,
        port: 3000,
    }
}
fn open(n: u8) -> Message<'static> {
    Message::ChannelOpen(Open {
        chain_hash: &[5; 32],
        temporary_channel_id: &[9; 32],
        lock_period: n.into(),
        push_amount: 0.into(),
        initiator_amount: 10.into(),
        responder_amount: 20.into(),
        channel_reserve: 1.into(),
        initiator: &[1; 32],
        responder: &[2; 32],
    })
}
async fn incoming(budget: &Budget, message: &Message<'_>) -> (Session, Received, Connection) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (a, b) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let (a, b) = tokio::join!(
        Connection::handshake(
            a.unwrap(),
            Role::Initiator,
            b"",
            Limits::default(),
            deadline()
        ),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            b"",
            Limits::default(),
            deadline()
        )
    );
    let mut peer = a.unwrap();
    let mut session = Session::spawn(b.unwrap(), budget.clone(), SessionConfig::default()).unwrap();
    peer.send(message, deadline()).await.unwrap();
    let first = timeout(Duration::from_secs(5), session.receive())
        .await
        .unwrap()
        .unwrap();
    (session, first, peer)
}
async fn released(budget: &Budget) {
    timeout(Duration::from_secs(5), async {
        while budget.available() != (MEMORY, MEMORY) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn start(
    router: &Router,
    session: Session,
    first: Received,
) -> tokio::task::JoinHandle<Result<(), Error>> {
    let r = router.clone();
    tokio::spawn(async move { r.route(session, first, 3000, deadline()).await })
}
fn fixture_key(v: &Value) -> Key {
    let byte = |key: &str| [v[key].as_u64().unwrap() as u8; 32];
    let port = v["port"].as_u64().unwrap() as u16;
    if v["kind"] == "open" {
        Key::Open {
            responder: byte("responder"),
            initiator: if v["initiator"] == "any" {
                Initiator::Any
            } else {
                Initiator::Exact(byte("initiator"))
            },
            port,
        }
    } else {
        Key::Reestablish {
            chain: byte("chain"),
            channel: byte("channel"),
            port,
        }
    }
}
fn fixture_query(v: &Value) -> Query {
    match fixture_key(v) {
        Key::Open {
            responder,
            initiator: Initiator::Exact(initiator),
            port,
        } => Query::Open {
            chain: [77; 32],
            responder,
            initiator,
            port,
        },
        Key::Reestablish {
            chain,
            channel,
            port,
        } => Query::Reestablish {
            chain,
            channel,
            port,
        },
        _ => unreachable!(),
    }
}

#[test]
fn native_gproc_candidates_match_exact_wildcard_reestablishment_order_and_owner_death() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_routing.json"
    ))
    .unwrap();
    let router = Router::new(Config::default()).unwrap();
    let mut owners: Vec<_> = fixture["registrations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| Some(router.register(fixture_key(v)).unwrap()))
        .collect();
    let mut count = 0;
    for stage in fixture["stages"].as_array().unwrap() {
        for id in stage["removed"].as_array().unwrap() {
            owners[id.as_u64().unwrap() as usize] = None;
        }
        for row in stage["rows"].as_array().unwrap() {
            let ids: Vec<_> = router
                .candidates(fixture_query(&row["query"]))
                .unwrap()
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            let expected: Vec<_> = row["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .collect();
            assert_eq!(ids, expected, "{row}");
            count += 1;
        }
    }
    assert_eq!(count, 156);
}

#[tokio::test]
async fn exact_actor_rejection_falls_back_to_wildcard_with_owned_first_frame_and_live_transport() {
    let router = Router::new(Config::default()).unwrap();
    let mut fallback = router.register(wild()).unwrap();
    let mut exact = router.register(key()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let original = open(4);
    let (session, first, mut peer) = incoming(&budget, &original).await;
    let generation = session.generation().clone();
    let task = start(&router, session, first);
    let request = exact.receive().await.unwrap();
    assert_eq!(
        request.query(),
        Query::Open {
            chain: [5; 32],
            initiator: [1; 32],
            responder: [2; 32],
            port: 3000
        }
    );
    assert!(fallback.requests.as_mut().unwrap().try_recv().is_err());
    request.reject(Rejection::InvalidAttach);
    let request = fallback.receive().await.unwrap();
    let mut attached = fallback.accept(request).unwrap().wait().await.unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
    assert_eq!(attached.first.message().unwrap(), original);
    assert_eq!(attached.first.generation(), &generation);
    assert!(fallback.receive().await.is_none());
    assert_eq!(router.0.slots.available_permits(), 64);
    let next = Message::Error(Data {
        channel_id: &[9; 32],
        data: b"next frame",
    });
    peer.send(&next, deadline()).await.unwrap();
    assert_eq!(
        attached.session.receive().await.unwrap().message().unwrap(),
        next
    );
    attached
        .session
        .sender()
        .try_send(&next, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        peer.receive(deadline()).await.unwrap().message().unwrap(),
        next
    );
    drop(attached);
    drop(peer);
    released(&budget).await;
}

#[tokio::test]
async fn competing_connections_claim_each_registration_once_and_retry_stale_candidates() {
    let router = Router::new(Config::default()).unwrap();
    let mut wildcard = router.register(wild()).unwrap();
    let mut exact = router.register(key()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let (a, fa, pa) = incoming(&budget, &open(1)).await;
    let (b, fb, pb) = incoming(&budget, &open(2)).await;
    let ta = start(&router, a, fa);
    let tb = start(&router, b, fb);
    let req = exact.receive().await.unwrap();
    // Let the competing route enqueue against the same candidate before claim.
    tokio::task::yield_now().await;
    let a = exact.accept(req).unwrap().wait().await.unwrap();
    let req = wildcard.receive().await.unwrap();
    let b = wildcard.accept(req).unwrap().wait().await.unwrap();
    assert_eq!(ta.await.unwrap(), Ok(()));
    assert_eq!(tb.await.unwrap(), Ok(()));
    let rounds: Vec<_> = [&a, &b]
        .into_iter()
        .map(|a| match a.first.message().unwrap() {
            Message::ChannelOpen(m) => m.lock_period,
            _ => unreachable!(),
        })
        .collect();
    assert!(rounds.contains(&1.into()) && rounds.contains(&2.into()));
    assert!(router.0.state.lock().unwrap().entries.is_empty());
    drop((a, b, pa, pb));
    released(&budget).await;
}

#[tokio::test]
async fn stale_timed_out_requests_preserve_registration_and_cross_registry_owners_cannot_claim() {
    let router = Router::new(Config {
        attach_timeout: Duration::from_millis(20),
        ..Config::default()
    })
    .unwrap();
    let other = Router::new(Config::default()).unwrap();
    let mut registered = router.register(key()).unwrap();
    let mut wrong = other.register(key()).unwrap();
    assert_eq!(registered.id, wrong.id);
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let (s, f, p) = incoming(&budget, &open(1)).await;
    let task = start(&router, s, f);
    let request = registered.receive().await.unwrap();
    assert_eq!(task.await.unwrap(), Err(Error::Timeout));
    assert!(matches!(registered.accept(request), Err(Error::Closed)));
    assert_eq!(router.0.state.lock().unwrap().entries.len(), 1);
    drop(p);
    released(&budget).await;
    let (s, f, p) = incoming(&budget, &open(2)).await;
    let task = start(&router, s, f);
    let request = registered.receive().await.unwrap();
    assert!(matches!(wrong.accept(request), Err(Error::WrongOwner)));
    assert_eq!(other.0.state.lock().unwrap().entries.len(), 1);
    let request = registered.receive().await.unwrap();
    let attached = registered.accept(request).unwrap().wait().await.unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
    drop((attached, p));
    released(&budget).await;
}

#[tokio::test]
async fn abandoned_handoff_and_cancelled_route_drop_the_connection_and_release_retained_frame_credit()
 {
    let router = Router::new(Config::default()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let k = Key::Reestablish {
        chain: [5; 32],
        channel: [6; 32],
        port: 3000,
    };
    let message = Message::ChannelReestablish(Reestablish {
        chain_hash: &[5; 32],
        channel_id: &[6; 32],
        tx: &[8; 4096],
    });
    for cancel_route in [false, true] {
        let mut registration = router.register(k).unwrap();
        let (s, f, p) = incoming(&budget, &message).await;
        let task = start(&router, s, f);
        let request = registration.receive().await.unwrap();
        assert!(budget.available().0 < MEMORY);
        let pending = registration.accept(request).unwrap();
        if cancel_route {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert!(matches!(pending.wait().await, Err(Error::Closed)));
        } else {
            drop(pending);
            assert_eq!(task.await.unwrap(), Err(Error::Closed));
        }
        drop(p);
        released(&budget).await;
        assert_eq!(router.0.slots.available_permits(), 64);
    }
}

#[tokio::test]
async fn registration_and_route_capacity_close_and_replacement_generations_are_fenced() {
    let config = Config {
        registrations: 1,
        pending_routes: 1,
        ..Config::default()
    };
    let router = Router::new(config).unwrap();
    let mut registered = router.register(key()).unwrap();
    assert!(matches!(router.register(wild()), Err(Error::Capacity)));
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let (s, f, p) = incoming(&budget, &open(1)).await;
    let task = start(&router, s, f);
    let request = registered.receive().await.unwrap();
    let (s, f, p2) = incoming(&budget, &open(2)).await;
    assert_eq!(
        router.route(s, f, 3000, deadline()).await,
        Err(Error::Capacity)
    );
    router.close();
    assert_eq!(task.await.unwrap(), Err(Error::Closed));
    assert!(matches!(registered.accept(request), Err(Error::Closed)));
    assert!(matches!(router.register(key()), Err(Error::Closed)));
    let replacement = Router::new(config).unwrap();
    let _new = replacement.register(key()).unwrap();
    drop(registered);
    assert_eq!(replacement.0.state.lock().unwrap().entries.len(), 1);
    drop((p, p2));
    released(&budget).await;
}

#[tokio::test]
async fn first_message_protocol_generation_and_expired_deadline_rejections_retire_the_owned_input()
{
    let router = Router::new(Config::default()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let error = Message::Error(Data {
        channel_id: &[9; 32],
        data: b"wrong first message",
    });
    let (s, f, p) = incoming(&budget, &error).await;
    assert_eq!(
        router.route(s, f, 3000, deadline()).await,
        Err(Error::Protocol)
    );
    drop(p);
    released(&budget).await;
    let (a, fa, pa) = incoming(&budget, &open(1)).await;
    let (b, fb, pb) = incoming(&budget, &open(2)).await;
    assert_eq!(
        router.route(a, fb, 3000, deadline()).await,
        Err(Error::Protocol)
    );
    drop((b, fa, pa, pb));
    released(&budget).await;
    let (s, f, p) = incoming(&budget, &open(3)).await;
    assert_eq!(
        router.route(s, f, 3000, Instant::now()).await,
        Err(Error::Timeout)
    );
    drop(p);
    released(&budget).await;
}

#[tokio::test]
async fn exhausted_candidates_retry_five_times_and_invalid_attach_does_not_consume_registration() {
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    for invalid in [false, true] {
        let router = Router::new(Config::default()).unwrap();
        let mut registration = invalid.then(|| router.register(key()).unwrap());
        let (s, f, p) = incoming(&budget, &open(1)).await;
        tokio::time::pause();
        let now = Instant::now();
        let owner = async {
            if let Some(r) = &mut registration {
                for _ in 0..6 {
                    r.receive().await.unwrap().reject(Rejection::InvalidAttach);
                }
            }
        };
        let (result, ()) = tokio::join!(router.route(s, f, 3000, deadline()), owner);
        assert_eq!(result, Err(Error::CannotLocate));
        // Five 100 ms waits; Tokio rounds each timer to its millisecond tick.
        let elapsed = Instant::now() - now;
        assert!((Duration::from_millis(500)..=Duration::from_millis(510)).contains(&elapsed));
        tokio::time::resume();
        assert_eq!(
            router.0.state.lock().unwrap().entries.len(),
            usize::from(invalid)
        );
        drop(p);
        released(&budget).await;
    }
}
