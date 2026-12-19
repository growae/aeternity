use super::*;

async fn commit(world: &Established, row: &J, signed: &Signed, index: usize) {
    let before = accounts(world);
    world
        .world
        .fixture
        .node
        .handle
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
    check_ledger(world, &before, signed, &row["steps"][index], false);
}

async fn notifications(socket: &mut Socket, row: &J, pair: &[Signed; 2]) {
    restored_update(socket, &row["create"]["state"]["client"]).await;
    for transaction in pair {
        let report = next(socket).await;
        assert_eq!(report["method"], "channels.on_chain_tx", "{report}");
        let data = &report["params"]["data"];
        assert_eq!(data["info"], "consumed_forced_progress", "{report}");
        assert_eq!(
            data["tx"],
            api::encode(ApiType::Transaction, &transaction.encode())
        );
    }
}

async fn run(mixed: bool) {
    let native = open_cases();
    let mut cases = 0;
    for row in native["cases"].as_array().unwrap() {
        if (row["initiator_abi"] != row["responder_abi"]) != mixed {
            continue;
        }
        let channel = key_bytes(row["channel_key"].as_str().unwrap());
        let pair = signed_pair(row);
        for split in [false, true] {
            eprintln!(
                "Rejoining ABI {}/{}, first owner {}, split {split}",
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
            contracts::update(&mut world, &row["create"]).await;
            recovery::leave(&mut world).await;
            let anchor = world.world.fixture.database().view().unwrap().status();
            let handle = world.world.fixture.node.handle.clone();
            let (responder, release_b) = handle.hold_next_channel_watch(channel);
            (world.world.b, world.world.b_token) = returning(&world, true, &[]).await;
            (world.world.a, world.world.a_token) = returning(&world, false, &[]).await;
            // The responder registers before sending its acknowledgement.
            // Both clients have now restored round two. Neither is watching.
            timeout_at(deadline(), responder).await.unwrap().unwrap();
            commit(&world, row, &pair[0], 0).await;
            if !split {
                commit(&world, row, &pair[1], 1).await;
            }
            let (initiator, release_a) = handle.hold_next_channel_watch(channel);
            release_b.send(()).unwrap();
            timeout_at(deadline(), initiator).await.unwrap().unwrap();
            // The responder now receives changes live. The initiator must
            // recover them from the registration checkpoint.
            if split {
                commit(&world, row, &pair[1], 1).await;
            }
            release_a.send(()).unwrap();
            check_replay(&world, row, anchor);
            notifications(&mut world.world.a, row, &pair).await;
            notifications(&mut world.world.b, row, &pair).await;
            state_and_receipts(&mut world, row, &row["steps"][1]["state"]).await;
            let record = world.world.fixture.record();
            cooperate(&mut world, &row["continuation"]).await;
            recovery::leave(&mut world).await;
            reconnect(&mut world, row, &[], &row["continuation"]["state"]).await;
            assert_eq!(world.world.fixture.record(), record);
            world.stop().await;
            cases += 1;
        }
    }
    assert_eq!(cases, 8);
}

#[tokio::test]
async fn dual_ga_reconnect_orders_updates_before_and_between_watch_registrations() {
    run(false).await;
}
#[tokio::test]
async fn mixed_ga_reconnect_orders_updates_before_and_between_watch_registrations() {
    run(true).await;
}
