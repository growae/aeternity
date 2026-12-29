use super::super::*;
use super::{check_replay, key_bytes, signed_pair};
use ae_chain::repository::{self as repo, Read};

fn cached(world: &Established, channel: [u8; 32]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let fixture = &world.world.fixture;
    let owners = fixture.node.handle.channels().unwrap();
    assert_eq!((owners.admitted, owners.websockets), (0, 0));
    fixture
        .database()
        .view()
        .unwrap()
        .source()
        .prefix(&repo::key(26, channel), 3)
        .unwrap()
}

pub(in super::super::super) async fn offline_pair(
    world: &Established,
    row: &J,
    pair: &[Signed; 2],
) {
    let channel = key_bytes(row["channel_key"].as_str().unwrap());
    let handle = &world.world.fixture.node.handle;
    timeout_at(deadline(), async {
        loop {
            let status = handle
                .channel_cache_status(channel, deadline())
                .await
                .unwrap();
            assert!(status.last_failure.is_none(), "{status:?}");
            if status.state.in_ram.is_empty() && status.state.on_disk.len() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let saved = cached(world, channel);
    assert_eq!(saved.len(), 2);
    let anchor = world.world.fixture.database().view().unwrap().status();
    for (i, signed) in pair.iter().enumerate() {
        let before = accounts(world);
        handle
            .worker_bindings()
            .unwrap()
            .admission
            .current()
            .unwrap()
            .client
            .push(
                Arc::new(signed.clone()),
                ae_mempool::pool::Event::Created,
                false,
            )
            .unwrap()
            .await
            .unwrap();
        included(world, signed).await;
        check_ledger(world, &before, signed, &row["steps"][i], false);
        assert_eq!(cached(world, channel), saved);
    }
    check_replay(world, row, anchor);
}

async fn returning(world: &Established, responder: bool, replay: &[Signed]) -> (Socket, String) {
    let mut socket = recovery::returning(world, responder).await;
    for signed in replay {
        let report = next(&mut socket).await;
        assert_eq!(report["method"], "channels.on_chain_tx", "{report}");
        let data = &report["params"]["data"];
        assert_eq!(data["info"], "channel_changed", "{report}");
        assert_eq!(
            data["tx"],
            api::encode(ApiType::Transaction, &signed.encode())
        );
    }
    let fresh = token(&next(&mut socket).await);
    let old = if responder {
        &world.world.b_token
    } else {
        &world.world.a_token
    };
    assert_ne!(&fresh, old);
    (socket, fresh)
}

async fn reconnect(world: &mut Established, row: &J, replay: &[Signed], state: &J) {
    (world.world.b, world.world.b_token) = returning(world, true, replay).await;
    (world.world.a, world.world.a_token) = returning(world, false, replay).await;
    for socket in [&mut world.world.a, &mut world.world.b] {
        restored_update(socket, &state["client"]).await;
    }
    state_and_receipts(world, row, state).await;
}

pub(in super::super::super) async fn restored_update(socket: &mut Socket, client: &J) -> J {
    restored_update_in_phase(socket, client, "open").await
}

pub(in super::super::super) async fn restored_update_in_phase(
    socket: &mut Socket,
    client: &J,
    phase: &str,
) -> J {
    for expected in ["channel_reestablished", phase] {
        let report = next(socket).await;
        assert_eq!(report["method"], "channels.info", "{report}");
        assert_eq!(report["params"]["data"]["event"], expected, "{report}");
    }
    let report = next(socket).await;
    assert_eq!(report["method"], "channels.update", "{report}");
    assert_eq!(report["params"]["data"]["state"], client["signed_tx"]);
    report
}

pub(in super::super::super) async fn state_and_receipts(
    world: &mut Established,
    row: &J,
    state: &J,
) {
    contracts::state_matches(world, state).await;
    contracts::receipt_matches(world, &row["create"]).await;
    for step in row["steps"].as_array().unwrap() {
        let receipt = json!({"round":step["round"], "call_client":step["offchain_call_client"]});
        contracts::receipt_matches(world, &receipt).await;
    }
}

async fn sequences(mixed: bool) {
    let native = open_cases();
    let mut count = 0;
    for row in native["cases"].as_array().unwrap() {
        if (row["initiator_abi"] != row["responder_abi"]) != mixed {
            continue;
        }
        eprintln!(
            "Offline GA pair with ABI {}/{}, first owner {}",
            row["initiator_abi"], row["responder_abi"], row["first_owner"]
        );
        let mut world = Established::with_row(
            Established::row_for_pair(
                row["initiator_abi"].as_u64().unwrap(),
                row["responder_abi"].as_u64().unwrap(),
                true,
            ),
            Duration::from_secs(10),
            false,
        )
        .await;
        contracts::state_matches(&mut world, &row["initial"]).await;
        contracts::update(&mut world, &row["create"]).await;
        recovery::leave(&mut world).await;
        let pair = signed_pair(row);
        offline_pair(&world, row, &pair).await;
        let record = world.world.fixture.record();
        reconnect(&mut world, row, &pair, &row["steps"][1]["state"]).await;
        cooperate(&mut world, &row["continuation"]).await;

        // No further blocks. The saved replay position must survive a
        // cooperative update and another retirement of both owners.
        recovery::leave(&mut world).await;
        reconnect(&mut world, row, &[], &row["continuation"]["state"]).await;
        assert_eq!(world.world.fixture.record(), record);
        world.stop().await;
        count += 1;
    }
    assert_eq!(count, 4);
}

#[tokio::test]
async fn dual_ga_reconnect_replays_two_missed_forced_updates_once_per_owner() {
    sequences(false).await;
}

#[tokio::test]
async fn mixed_ga_reconnect_replays_two_missed_forced_updates_once_per_owner() {
    sequences(true).await;
}

mod registration;
