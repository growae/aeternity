use super::*;
use crate::channels::update_service::{CommandError, Reply, Ticket};
use ae_channels::query;
use ae_mempool::pool::Location;
use std::task::{Context, Wake, Waker};

struct Arrival {
    send: tokio::sync::mpsc::UnboundedSender<&'static str>,
    name: &'static str,
}

impl Wake for Arrival {
    fn wake(self: Arc<Self>) {
        let _ = self.send.send(self.name);
    }
}

// Arm both pending receivers before the peer refuses. Waiting on one ticket
// first would impose the order we are trying to observe.
pub(super) fn observe(tickets: &mut [Ticket; 2], until: Instant) -> impl Future<Output = ()> + '_ {
    let (send, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
    let [lookup, leave] = tickets;
    let [lookup, leave] = [(lookup, "lookup"), (leave, "leave")].map(|(ticket, name)| {
        let waker = Waker::from(Arc::new(Arrival {
            send: send.clone(),
            name,
        }));
        let mut wait = Box::pin(tokio::task::unconstrained(ticket.wait(until)));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        wait
    });
    async move {
        for name in ["lookup", "leave"] {
            assert_eq!(
                timeout_at(until, arrivals.recv()).await.unwrap(),
                Some(name)
            );
        }
        // Neither receiver may have been woken by its deadline.
        assert!(Instant::now() < until);
        assert!(matches!(
            lookup.await,
            Err(CommandError::Query(query::Error::CallNotFound))
        ));
        assert!(matches!(leave.await, Ok(Reply::Done)));
    }
}

async fn diagnostics(world: &Established, role: Role) -> J {
    let query = client::HistoryQuery::new(
        8,
        Some(vec!["rpt".into(), "rcv".into(), "snd".into()]),
        Some(vec![
            "shutdown_error".into(),
            "deposit_error".into(),
            "conflict".into(),
        ]),
    )
    .unwrap();
    let owner = world.owner(role);
    let commands = owner.handle().updates().unwrap();
    let Reply::History(history) = commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("expected diagnostic history")
    };
    let mut rows: Vec<J> = serde_json::from_slice(&history.json(8192).unwrap()).unwrap();
    for row in &mut rows {
        assert!(
            row.as_object_mut()
                .unwrap()
                .remove("time")
                .unwrap()
                .is_string()
        );
    }
    J::Array(rows)
}

async fn check(abi: u64, other: u64, initiator: bool, code: u16, removed: bool) {
    let (mut world, state) = Box::pin(restored(abi, other)).await;
    let before = cached(&world, &state, Phase::Open).await;
    let ledger_before = ledger(&world, None);
    let half = close_offer(&mut world, initiator).await;
    let database = world.world.fixture.database();
    let location = || {
        database
            .pool_view()
            .unwrap()
            .client_location(half.hash())
            .unwrap()
    };
    assert_eq!(location(), Location::Unknown);
    if removed {
        // Give the local fixture a retained transaction record without
        // including it in a block. This is the original 'none' location.
        let pool = world
            .world
            .fixture
            .node
            .handle
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .admission
            .current()
            .unwrap()
            .client;
        pool.force_push(Arc::new(half.clone()))
            .unwrap()
            .await
            .unwrap();
        assert_eq!(location(), Location::Pool);
        pool.delete(half.hash()).unwrap().await.unwrap();
        assert_eq!(location(), Location::Deleted);
    }
    let peer = socket(&mut world, !initiator);
    assert_eq!(
        request(peer, "channels.shutdown_sign_ack", json!({"error":code})).await["result"],
        "ok"
    );
    info(peer, "aborted_update").await;
    let conflict = notification(socket(&mut world, initiator), "channels.conflict").await;
    assert_eq!(conflict["params"]["channel_id"], world.channel);
    assert_eq!(conflict["params"]["data"]["round"], 2);
    assert_eq!(conflict["params"]["data"]["error_code"], code);
    assert_eq!(cached(&world, &state, Phase::Open).await, before);
    let roles = if initiator {
        [Role::Initiator, Role::Responder]
    } else {
        [Role::Responder, Role::Initiator]
    };
    let local = diagnostics(&world, roles[0]).await;
    let remote = diagnostics(&world, roles[1]).await;
    // The original history formatter encodes the channel ID a second time.
    let channel = api::encode(ApiType::Channel, world.channel.as_bytes());
    let fields = json!({"channel_id":channel,"round":2,"error_code":code});
    let mut reason = fields.clone();
    let text = if code == 5 {
        "rejected on-chain"
    } else {
        "unknown"
    };
    reason["error_msg"] = json!(api::encode(ApiType::Bytearray, text.as_bytes()));
    let report = json!({"tag":"conflict","type":"report","info":reason});
    let refusal = json!({"tag":"shutdown_error","type":"send","info":fields});
    assert_eq!(remote, json!([refusal]));
    // The history window reads newest first. A removed offer records the
    // received error before the conflict. An unknown offer logs only the conflict.
    let expected = if code == 5 {
        json!([{"type":"send","tag":"deposit_error","info":fields},report])
    } else if removed {
        json!([report,{"type":"receive","tag":"shutdown_error","info":fields}])
    } else {
        json!([report])
    };
    assert_eq!(local, expected);
    assert_eq!(ledger(&world, None).root, ledger_before.root);
    assert_eq!(
        location(),
        if removed {
            Location::Deleted
        } else {
            Location::Unknown
        }
    );
    assert_eq!(close_offer(&mut world, initiator).await, half);
    world.stop().await;
}

#[tokio::test]
async fn restored_mixed_ga_shutdown_history_distinguishes_removed_proposals() {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            for (code, removed) in [(42, false), (42, true), (5, false)] {
                Box::pin(check(abi, other, initiator, code, removed)).await;
            }
        }
    }
}
