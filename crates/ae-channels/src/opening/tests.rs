use super::*;
use crate::listener::{Intake, manager::Manager};
use serde_json::{Value as J, json};
use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicUsize, Ordering},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    time::timeout,
};
mod admitted;
mod attachment;
mod binding;
mod closing;
mod connection_options;
mod receive_timeout;
mod reconnect;
mod retry;

static NATIVE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_opening.json"
    ))
    .unwrap()
});
const MEMORY: usize = 8 * 1024 * 1024;
fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}
fn setup() -> Setup {
    Setup {
        chain_hash: key(7),
        minimum_depth: Preference::default(),
        terms: Terms {
            initiator: key(1),
            responder: key(2),
            initiator_amount: 100.into(),
            responder_amount: 50.into(),
            push_amount: 7.into(),
            channel_reserve: 7.into(),
            lock_period: 10.into(),
        },
    }
}
fn preference(r: &J) -> Preference {
    Preference {
        strategy: match r["strategy"].as_str() {
            Some("plain") => Some(Strategy::Plain),
            Some("txfee") => Some(Strategy::TxFee),
            _ => None,
        },
        value: r["value"]
            .as_str()
            .map(|s| Unsigned::from_decimal(s).unwrap()),
    }
}
fn decimal(n: &Unsigned) -> String {
    num_bigint::BigUint::from_bytes_be(n.as_bytes()).to_string()
}
fn depth(d: Option<&Depth>) -> J {
    match d {
        None => json!({"strategy":null,"value":null}),
        Some(d) => {
            json!({"strategy":match d.strategy {Strategy::Plain=>"plain",Strategy::TxFee=>"txfee"},"value":decimal(&d.value)})
        }
    }
}
fn snapshot(n: &Negotiation, connected: bool) -> J {
    let t = n.terms().unwrap();
    json!({"depth":depth(n.depth()),"initiator":hex::encode(t.initiator),"responder":hex::encode(t.responder),"initiator_amount":decimal(&t.initiator_amount),"responder_amount":t.responder_amount.to_string(),"push":decimal(&t.push_amount),"reserve":decimal(&t.channel_reserve),"lock":decimal(&t.lock_period),"temporary":hex::encode(n.temporary_id().unwrap()),"peer_connected":connected,"state_hash":hex::encode(n.ledger().hash().0)})
}
fn result(r: Result<(), Error>) -> &'static str {
    match r {
        Ok(()) => "ok",
        Err(Error::ChainHashMismatch) => "error:chain_hash_mismatch",
        Err(Error::WrongTemporaryId) => "native:function_clause",
        e => panic!("unexpected {e:?}"),
    }
}

#[test]
fn native_minimum_depth_preferences_and_wire_opening_checks() {
    assert_eq!(NATIVE["depth"].as_array().unwrap().len(), 30);
    for r in NATIVE["depth"].as_array().unwrap() {
        let role = if r["role"] == "initiator" {
            noise::Role::Initiator
        } else {
            noise::Role::Responder
        };
        assert_eq!(
            depth(preference(r).normalize(role).as_ref()),
            r["normalized"]
        );
    }
    for section in ["open", "accept"] {
        assert_eq!(
            NATIVE[section].as_array().unwrap().len(),
            if section == "open" { 11 } else { 132 }
        );
        for r in NATIVE[section].as_array().unwrap() {
            let mut s = setup();
            if section == "accept" {
                s.minimum_depth = preference(r);
            }
            let mut n = Negotiation::new(
                s,
                if section == "open" {
                    noise::Role::Responder
                } else {
                    noise::Role::Initiator
                },
            )
            .unwrap();
            n.open(key(9)).unwrap();
            assert_eq!(snapshot(&n, false), r["before"]);
            let bytes = hex::decode(r["wire"].as_str().unwrap()).unwrap();
            let response = match codec::decode(&bytes, Default::default()).unwrap() {
                Message::ChannelOpen(m) => n.receive_open(&m),
                Message::ChannelAccept(m) => n.receive_accept(&m),
                _ => panic!(),
            };
            let ok = response.is_ok();
            assert_eq!(result(response), r["result"]);
            assert_eq!(snapshot(&n, ok), r["after_state"]);
        }
    }
}

#[test]
fn native_plain_accept_preserves_sent_history_before_wire_conversion() {
    let mut config = setup();
    config.minimum_depth = Preference {
        strategy: Some(Strategy::Plain),
        value: Some(23.into()),
    };
    let mut responder = Negotiation::new(config, noise::Role::Responder).unwrap();
    let mut initiator = Negotiation::new(setup(), noise::Role::Initiator).unwrap();
    let Message::ChannelOpen(open) = initiator.open(key(9)).unwrap() else {
        unreachable!()
    };
    responder.receive_open(&open).unwrap();
    let sent = responder.accept().unwrap();
    let saved = codec::OwnedMessage::capture(&sent, Default::default(), 4096).unwrap();
    let Message::ChannelAccept(local) = saved.message() else {
        unreachable!()
    };
    assert_eq!(
        local.minimum_depth_strategy.as_ref().unwrap().as_str(),
        "plain"
    );
    let mut direct = Negotiation::new(setup(), noise::Role::Initiator).unwrap();
    direct.open(key(9)).unwrap();
    direct.receive_accept(&local).unwrap();
    assert_eq!(direct.depth(), responder.depth());

    let bytes = sent.encode(Default::default()).unwrap();
    let Message::ChannelAccept(received) = codec::decode(&bytes, Default::default()).unwrap()
    else {
        unreachable!()
    };
    assert_eq!(
        received.minimum_depth_strategy,
        Some(codec::MinimumDepthStrategy::Undefined)
    );
    initiator.receive_accept(&received).unwrap();
    assert_eq!(
        initiator.depth(),
        Some(&Depth::default_for(Strategy::TxFee))
    );
}

#[test]
fn native_attachment_key_order_and_wildcard_account_requirement() {
    let bytes = |r: &J, k: &str| -> [u8; 32] {
        hex::decode(r[k].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap()
    };
    assert_eq!(NATIVE["attach"].as_array().unwrap().len(), 24);
    for r in NATIVE["attach"].as_array().unwrap() {
        let i = if r["initiator"].is_null() {
            routing::Initiator::Any
        } else {
            routing::Initiator::Exact(bytes(r, "initiator"))
        };
        let check = check_attachment(
            i,
            bytes(r, "responder"),
            routing::Query::Open {
                chain: key(99),
                initiator: bytes(r, "peer_initiator"),
                responder: bytes(r, "peer_responder"),
                port: 1,
            },
        );
        let status = match check {
            Ok(Attachment::Accepted) => "ok",
            Ok(Attachment::CheckAccount(k)) => {
                assert_eq!(k, bytes(r, "peer_initiator"));
                if r["account_kind"] == "missing" {
                    "error:initiator_not_found"
                } else {
                    "ok"
                }
            }
            Err(AttachmentError::ResponderKeyMismatch) => "error:responder_key_mismatch",
            Err(AttachmentError::InitiatorKeyMismatch) => "error:initiator_key_mismatch",
            e => panic!("unexpected {e:?}"),
        };
        assert_eq!(status, r["result"]);
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn address() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
fn resources() -> (admission::Admission, routing::Router, Manager, Budget) {
    let admission = admission::Admission::new(8, 8);
    let router = routing::Router::new(Default::default()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    (admission, router, manager, budget)
}
async fn eventually(mut f: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !f() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn listen(
    a: &admission::Admission,
    r: &routing::Router,
    m: &Manager,
    s: Setup,
    i: routing::Initiator,
) -> Responder {
    Responder::listen(address(), i, s, a, &m.handle(), r, Config::default()).unwrap()
}
async fn no_lookup(_: [u8; 32]) -> Result<bool, Error> {
    panic!("exact initiators do not read current accounts at attachment")
}

#[tokio::test]
async fn opening_keeps_local_ledgers_while_negotiating_real_sessions_and_ownership() {
    let (a, r, m, b) = resources();
    let mut remote = setup();
    remote.terms.initiator_amount = 200.into();
    let expected = Negotiation::new(remote.clone(), noise::Role::Responder)
        .unwrap()
        .ledger()
        .hash();
    let responder = listen(&a, &r, &m, remote, routing::Initiator::Exact(key(1)));
    let addr = responder.local_addr();
    let (initiator, peer) = tokio::join!(
        connect(
            addr,
            key(9),
            setup(),
            &a,
            b.clone(),
            Config::default(),
            deadline()
        ),
        responder.wait(no_lookup, deadline())
    );
    let (initiator, mut peer) = (initiator.unwrap(), peer.unwrap());
    assert_eq!(a.admitted().unwrap(), 2);
    assert_eq!(m.snapshot().unwrap().owned_leases, 1);
    assert_eq!(peer.negotiation().ledger().hash(), expected);
    assert_ne!(initiator.negotiation().ledger().hash(), expected);
    assert_eq!(peer.negotiation().terms(), initiator.negotiation().terms());
    assert_eq!(
        initiator.negotiation().depth(),
        Some(&Depth {
            strategy: Strategy::TxFee,
            value: 10.into()
        })
    );
    assert_eq!(initiator.role(), noise::Role::Initiator);
    assert_eq!(peer.role(), noise::Role::Responder);
    let context = crate::funding::Context {
        current_height: 41.into(),
        current_protocol: ae_protocol::Protocol::Ceres,
        pinned_height: 34.into(),
        pinned_protocol: ae_protocol::Protocol::Ceres,
        block_hash: key(34),
        minimum_miner_gas_price: 1_000_000.into(),
    };
    let options = crate::funding::Options::default();
    let request = initiator
        .create_request(
            &options,
            &context,
            |_| Ok(crate::funding::NextNonce::Basic(8.into())),
            crate::funding::Limits::default(),
        )
        .unwrap();
    assert!(request.transaction().signatures().is_empty());
    assert_eq!(request.block_hash(), &key(34));
    assert!(matches!(
        peer.create_request(
            &options,
            &context,
            |_| panic!("responder cannot create"),
            crate::funding::Limits::default()
        ),
        Err(crate::funding::Error::WrongRole)
    ));
    m.shutdown().await;
    initiator
        .sender()
        .try_send(
            &Message::Leave {
                channel_id: &key(9),
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let received = peer.receive().await.unwrap();
    assert!(matches!(received.message().unwrap(), Message::Leave { .. }));
    drop(received);
    initiator.shutdown().await;
    peer.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn wildcard_rejects_missing_accounts_then_initializes_only_the_accepted_initiator() {
    let (a, r, m, b) = resources();
    let mut remote = setup();
    remote.terms.initiator = key(0);
    remote.terms.initiator_amount = 200.into();
    let responder = listen(&a, &r, &m, remote, routing::Initiator::Any);
    let addr = responder.local_addr();
    let rejected = Arc::new(Notify::new());
    let signal = rejected.clone();
    let checks = Arc::new(AtomicUsize::new(0));
    let count = checks.clone();
    let waiter = tokio::spawn(responder.wait(
        move |key| {
            let signal = signal.clone();
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::Relaxed);
                if key == super::tests::key(1) {
                    signal.notify_one();
                    Ok(false)
                } else {
                    Ok(true)
                }
            }
        },
        deadline(),
    ));
    let a1 = a.clone();
    let b1 = b.clone();
    let first = tokio::spawn(async move {
        connect(
            addr,
            key(9),
            setup(),
            &a1,
            b1,
            Config::default(),
            deadline(),
        )
        .await
    });
    timeout(Duration::from_secs(5), rejected.notified())
        .await
        .unwrap();
    let mut valid = setup();
    valid.terms.initiator = key(3);
    let client = connect(
        addr,
        key(10),
        valid,
        &a,
        b.clone(),
        Config::default(),
        deadline(),
    )
    .await
    .unwrap();
    let server = waiter.await.unwrap().unwrap();
    assert_eq!(
        server
            .negotiation()
            .ledger()
            .balance(AccountPublicKey(key(3)))
            .unwrap(),
        Some(193.into())
    );
    assert_eq!(
        server
            .negotiation()
            .ledger()
            .balance(AccountPublicKey(key(1)))
            .unwrap(),
        None
    );
    assert!(checks.load(Ordering::Relaxed) >= 2);
    assert!(first.await.unwrap().is_err());
    client.shutdown().await;
    server.shutdown().await;
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn cancelling_opening_and_closing_listener_roots_release_admission_and_ports() {
    let (a, r, m, b) = resources();
    let responder = listen(&a, &r, &m, setup(), routing::Initiator::Any);
    let task = tokio::spawn(responder.wait(|_| async { Ok(true) }, deadline()));
    assert_eq!(a.admitted().unwrap(), 1);
    task.abort();
    assert!(matches!(task.await,Err(e) if e.is_cancelled()));
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| m.snapshot().unwrap().bindings.is_empty()).await;
    let responder = listen(&a, &r, &m, setup(), routing::Initiator::Any);
    let task = tokio::spawn(responder.wait(|_| async { Ok(true) }, deadline()));
    m.close();
    assert!(matches!(task.await.unwrap(), Err(Error::Closed)));
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn cancelling_a_connect_during_noise_handshake_closes_the_owned_socket() {
    use tokio::io::AsyncReadExt;
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let listener = TcpListener::bind(address()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let admission = a.clone();
    let task = tokio::spawn(async move {
        connect(
            addr,
            key(9),
            setup(),
            &admission,
            b,
            Config::default(),
            deadline(),
        )
        .await
    });
    let (mut socket, _) = listener.accept().await.unwrap();
    assert_eq!(a.admitted().unwrap(), 1);
    task.abort();
    assert!(matches!(task.await,Err(e) if e.is_cancelled()));
    let mut bytes = vec![];
    timeout(Duration::from_secs(5), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.admitted().unwrap(), 0);
}

#[tokio::test]
async fn genesis_rejection_retires_both_opening_owners_without_changing_local_state() {
    let (a, r, m, b) = resources();
    let responder = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)));
    let addr = responder.local_addr();
    let mut wrong = setup();
    wrong.chain_hash = key(8);
    let (client, server) = tokio::join!(
        connect(
            addr,
            key(9),
            wrong,
            &a,
            b.clone(),
            Config::default(),
            deadline()
        ),
        responder.wait(no_lookup, deadline())
    );
    assert!(matches!(server, Err(Error::ChainHashMismatch)));
    assert!(client.is_err());
    assert_eq!(a.admitted().unwrap(), 0);
    m.shutdown().await;
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

async fn peer(listener: TcpListener) -> Connection {
    let (socket, _) = listener.accept().await.unwrap();
    Connection::handshake(
        socket,
        noise::Role::Responder,
        b"",
        Default::default(),
        deadline(),
    )
    .await
    .unwrap()
}
fn accept_message<'a>(temporary: &'a [u8; 32], chain: &'a [u8; 32]) -> Message<'a> {
    Message::ChannelAccept(codec::Accept {
        chain_hash: chain,
        temporary_channel_id: temporary,
        minimum_depth: 23.into(),
        minimum_depth_strategy: Some(codec::MinimumDepthStrategy::TxFee),
        initiator_amount: 0.into(),
        responder_amount: 0.into(),
        channel_reserve: 999.into(),
        initiator: &[99; 32],
        responder: &[98; 32],
    })
}

#[tokio::test]
async fn early_messages_are_retained_in_order_and_inband_is_ignored_until_onchain_id_exists() {
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let listener = TcpListener::bind(address()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut peer = peer(listener).await;
        peer.receive(deadline()).await.unwrap();
        peer.send(
            &Message::Error(codec::Data {
                channel_id: &key(9),
                data: b"first",
            }),
            deadline(),
        )
        .await
        .unwrap();
        peer.send(
            &Message::Inband {
                channel_id: &key(9),
                from: &key(2),
                to: &key(1),
                info: b"ignored",
            },
            deadline(),
        )
        .await
        .unwrap();
        peer.send(
            &Message::Leave {
                channel_id: &key(9),
            },
            deadline(),
        )
        .await
        .unwrap();
        peer.send(&accept_message(&key(9), &key(7)), deadline())
            .await
            .unwrap();
        let _ = stopped.await;
    });
    let mut opened = connect(
        addr,
        key(9),
        setup(),
        &a,
        b.clone(),
        Config::default(),
        deadline(),
    )
    .await
    .unwrap();
    assert_eq!(opened.negotiation().depth().unwrap().value, 23.into());
    assert_eq!(opened.negotiation().terms(), Some(&setup().terms));
    let first = opened.receive().await.unwrap();
    assert!(matches!(first.message().unwrap(),Message::Error(m) if m.data==b"first"));
    drop(first);
    let next = opened.receive().await.unwrap();
    assert!(matches!(next.message().unwrap(), Message::Leave { .. }));
    drop(next);
    opened.shutdown().await;
    stop.send(()).unwrap();
    task.await.unwrap();
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn postponed_frame_capacity_closes_the_phase_and_releases_shared_credits() {
    let a = admission::Admission::new(1, 1);
    let b = Budget::new(MEMORY, MEMORY).unwrap();
    let listener = TcpListener::bind(address()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut peer = peer(listener).await;
        peer.receive(deadline()).await.unwrap();
        for _ in 0..2 {
            peer.send(
                &Message::Leave {
                    channel_id: &key(9),
                },
                deadline(),
            )
            .await
            .unwrap();
        }
        assert!(peer.receive(deadline()).await.is_err());
    });
    let result = connect(
        addr,
        key(9),
        setup(),
        &a,
        b.clone(),
        Config {
            postponed_messages: 1,
            ..Default::default()
        },
        deadline(),
    )
    .await;
    assert!(matches!(result, Err(Error::Capacity)));
    task.await.unwrap();
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn rejected_accept_preserves_native_error_precedence_and_wire_error_behavior() {
    for wrong_id in [false, true] {
        let a = admission::Admission::new(1, 1);
        let b = Budget::new(MEMORY, MEMORY).unwrap();
        let listener = TcpListener::bind(address()).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut peer = peer(listener).await;
            peer.receive(deadline()).await.unwrap();
            peer.send(
                &accept_message(&key(if wrong_id { 99 } else { 9 }), &key(8)),
                deadline(),
            )
            .await
            .unwrap();
            let response = peer.receive(deadline()).await;
            if wrong_id {
                assert!(response.is_err());
            } else {
                let response = response.unwrap();
                assert!(
                    matches!(response.message().unwrap(),Message::Error(m) if m.channel_id==key(9) && m.data==b"chain_hash_mismatch")
                );
            }
        });
        let result = connect(
            addr,
            key(9),
            setup(),
            &a,
            b.clone(),
            Config::default(),
            deadline(),
        )
        .await;
        assert!(if wrong_id {
            matches!(result, Err(Error::WrongTemporaryId))
        } else {
            matches!(result, Err(Error::ChainHashMismatch))
        });
        task.await.unwrap();
        assert_eq!(a.admitted().unwrap(), 0);
        eventually(|| b.available() == (MEMORY, MEMORY)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn responder_idle_timeout_and_keep_running_obey_the_separate_overall_deadline() {
    for keep in [false, true] {
        let (a, r, m, _) = resources();
        let now = Instant::now();
        let responder = Responder::listen(
            address(),
            routing::Initiator::Any,
            setup(),
            &a,
            &m.handle(),
            &r,
            Config {
                idle_timeout: Duration::from_millis(10),
                keep_running: keep,
                ..Default::default()
            },
        )
        .unwrap();
        let result = responder
            .wait(|_| async { Ok(true) }, now + Duration::from_millis(40))
            .await;
        assert!(matches!(result, Err(Error::Timeout)));
        assert_eq!(
            Instant::now() - now,
            Duration::from_millis(if keep { 40 } else { 10 })
        );
        assert_eq!(a.admitted().unwrap(), 0);
        m.shutdown().await;
    }
}

#[tokio::test]
async fn cancelling_wildcard_account_lookup_releases_the_routed_connection() {
    let (a, r, m, b) = resources();
    let waiting = listen(&a, &r, &m, setup(), routing::Initiator::Any);
    let address = waiting.local_addr();
    let entered = Arc::new(Notify::new());
    let notify = entered.clone();
    let task = tokio::spawn(waiting.wait(
        move |_| {
            let notify = notify.clone();
            async move {
                notify.notify_one();
                std::future::pending().await
            }
        },
        deadline(),
    ));
    let socket = TcpStream::connect(address).await.unwrap();
    let mut peer = Connection::handshake(
        socket,
        noise::Role::Initiator,
        b"",
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    let mut data = Negotiation::new(setup(), noise::Role::Initiator).unwrap();
    peer.send(&data.open(key(9)).unwrap(), deadline())
        .await
        .unwrap();
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    task.abort();
    assert!(matches!(task.await,Err(e)if e.is_cancelled()));
    assert_eq!(a.admitted().unwrap(), 0);
    assert!(peer.receive(deadline()).await.is_err());
    m.shutdown().await;
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
}
