use super::clients::FollowUp;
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
pub(super) fn observe(
    tickets: &mut [Ticket; 2],
    until: Instant,
    follow_up: FollowUp,
) -> impl Future<Output = ()> + '_ {
    let (send, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
    let [lookup, second] = tickets;
    let [lookup, second] = [(lookup, "lookup"), (second, "second")].map(|(ticket, name)| {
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
        for name in ["lookup", "second"] {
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
        match follow_up {
            FollowUp::Leave => assert!(matches!(second.await, Ok(Reply::Done))),
            FollowUp::EarlierLookup => assert!(matches!(
                second.await,
                Err(CommandError::Query(query::Error::CallNotFound))
            )),
        }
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

pub(super) fn location(world: &Established, half: &Signed) -> Location {
    world
        .world
        .fixture
        .database()
        .pool_view()
        .unwrap()
        .client_location(half.hash())
        .unwrap()
}

// Error 42 checks the proposal location. Error 5 takes the on-chain
// rejection path without consulting the pool.
pub(super) const CASES: [(u16, bool); 3] = [(42, false), (42, true), (5, false)];

pub(super) async fn prepare_location(
    world: &Established,
    half: &Signed,
    removed: bool,
) -> Location {
    assert_eq!(location(world, half), Location::Unknown);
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
        assert_eq!(location(world, half), Location::Pool);
        pool.delete(half.hash()).unwrap().await.unwrap();
        assert_eq!(location(world, half), Location::Deleted);
        Location::Deleted
    } else {
        Location::Unknown
    }
}

// The public API allows "conflict" as a tag but accepts peer errors
// only through direction filters. Check both the replies and the rejected
// filters, including the original request echoed by the error response.
async fn check_history_replies(socket: &mut Socket, channel_id: &str, conflicts: J, latest: &J) {
    for (params, result) in [
        (
            json!({"type":["rpt"],"tag":["conflict"],"n":"0"}),
            Some(conflicts),
        ),
        (json!({"type":["rcv","snd"],"n":1}), Some(json!([latest]))),
        (json!({"tag":["shutdown_error"]}), None),
        (json!({"tag":["deposit_error"]}), None),
    ] {
        check_reply(socket, channel_id, params, result).await;
    }
}

async fn check_reply(socket: &mut Socket, channel_id: &str, params: J, result: Option<J>) {
    let request =
        json!({"jsonrpc":"2.0","id":33,"method":"channels.history.fetch","params":params});
    send(socket, request.clone()).await;
    let mut reply = next(socket).await;
    let mut expected = json!({"channel_id":channel_id,"jsonrpc":"2.0","version":1,"id":33});
    if let Some(rows) = result {
        if rows.is_array() {
            for row in reply["result"].as_array_mut().expect("history rows") {
                assert!(
                    row.as_object_mut()
                        .unwrap()
                        .remove("time")
                        .unwrap()
                        .is_string()
                );
            }
        }
        expected["result"] = rows;
    } else {
        expected["error"] = json!({"code":-32603,"message":"Internal error","request":request});
    }
    assert_eq!(reply, expected);
}

pub(super) fn twice(kind: ApiType, bytes: &[u8]) -> String {
    // Peer entries pass through encode_info twice, including nested tx bytes.
    api::encode(kind, api::encode(kind, bytes).as_bytes())
}

pub(super) fn sent_shutdown(channel: &str, half: &Signed, tip: Hash256) -> J {
    json!({
        "type":"send","tag":"shutdown",
        "info":{
            "channel_id":channel,
            "block_hash":twice(ApiType::MicroBlockHash, &tip.0),
            "data":{"tx":twice(ApiType::Transaction, &half.encode())}
        }
    })
}

// The first received row is the opaque reconnect request. The original
// formatter falls back to "ok" for it. A direction filter can still read
// the last peer message before and after the refusal.
pub(super) async fn replacement_history(socket: &mut Socket, id: &str, sent: J, conflicts: J) {
    for (params, expected) in [
        (json!({"type":["rcv"],"n":1}), Some(json!("ok"))),
        (json!({"type":["snd","rcv"],"tag":["shutdown"],"n":1}), None),
        (
            json!({"type":["rpt"],"tag":["conflict"],"n":"0"}),
            Some(conflicts),
        ),
        (json!({"type":["snd"],"n":1}), Some(json!([sent]))),
    ] {
        check_reply(socket, id, params, expected).await;
    }
}

fn history_entries(id: &str, code: u16) -> (J, J, J) {
    // The original history formatter encodes the channel ID a second time.
    let channel = api::encode(ApiType::Channel, id.as_bytes());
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
    (fields, report, refusal)
}

pub(super) async fn after_replacement(
    world: &mut Established,
    initiator: bool,
    code: u16,
    half: &Signed,
) {
    let id = world.channel.clone();
    let (fields, report, refusal) = history_entries(&id, code);
    // On-chain rejection records a sent deposit_error in the original
    // shutdown path. Other refusals leave the proposal as the last send.
    let sent = if code == 5 {
        json!({"type":"send","tag":"deposit_error","info":fields})
    } else {
        let channel = api::encode(ApiType::Channel, id.as_bytes());
        sent_shutdown(&channel, half, world.world.fixture.top())
    };
    replacement_history(socket(world, initiator), &id, sent, json!([report])).await;
    replacement_history(socket(world, !initiator), &id, refusal, json!([])).await;
}

async fn check(abi: u64, other: u64, initiator: bool, code: u16, removed: bool) {
    let (mut world, state) = Box::pin(restored(abi, other)).await;
    let before = cached(&world, &state, Phase::Open).await;
    let ledger_before = ledger(&world, None);
    let half = close_offer(&mut world, initiator).await;
    let expected_location = prepare_location(&world, &half, removed).await;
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
    let channel = api::encode(ApiType::Channel, world.channel.as_bytes());
    let (fields, report, refusal) = history_entries(&world.channel, code);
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
    let latest = if code == 5 {
        &local[0]
    } else if removed {
        &local[1]
    } else {
        &sent_shutdown(&channel, &half, world.world.fixture.top())
    };
    let id = world.channel.clone();
    check_history_replies(socket(&mut world, initiator), &id, json!([report]), latest).await;
    check_history_replies(socket(&mut world, !initiator), &id, json!([]), &refusal).await;
    assert_eq!(ledger(&world, None).root, ledger_before.root);
    assert_eq!(location(&world, &half), expected_location);
    assert_eq!(close_offer(&mut world, initiator).await, half);
    world.stop().await;
}

#[tokio::test]
async fn restored_mixed_ga_shutdown_history_distinguishes_removed_proposals() {
    for (abi, other) in [(1, 3), (3, 1)] {
        for initiator in [true, false] {
            for (code, removed) in CASES {
                Box::pin(check(abi, other, initiator, code, removed)).await;
            }
        }
    }
}
