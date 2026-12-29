use super::*;
use unilateral::{accounts, info, key, ledger, pooled, reports, sign, socket};

pub(super) fn locked_balance(world: &Established) -> ae_types::Unsigned {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    view.trees(world.world.fixture.top(), Default::default())
        .unwrap()
        .accounts
        .lookup(AccountPublicKey::ZERO)
        .unwrap()
        .map(|account| account.balance().clone())
        .unwrap_or_else(|| 0.into())
}

pub(super) async fn start(row: &J) -> Established {
    start_with_depth(row, ("plain", 1)).await
}

pub(super) async fn start_with_depth(row: &J, depth: (&str, u64)) -> Established {
    let mut world = prepare_with_depth(row, depth).await;
    close_prepared(&mut world, row).await;
    world
}

pub(super) async fn prepare_with_depth(row: &J, depth: (&str, u64)) -> Established {
    let mut world = Established::with_amounts_depth(
        Established::row_for_pair(
            row["initiator_abi"].as_u64().unwrap(),
            row["responder_abi"].as_u64().unwrap(),
            true,
        ),
        Duration::from_secs(10),
        false,
        [1000, 2000],
        depth,
    )
    .await;
    contracts::state_matches(&mut world, &row["initial"]).await;
    contracts::update(&mut world, &row["create"]).await;
    world
}

pub(super) async fn close_prepared(world: &mut Established, row: &J) {
    let steps = row["steps"].as_array().unwrap();
    let before = accounts(world);
    let close = sign(world, &steps[0]).await;
    force_progress::included(world, &close).await;
    ledger(world, &before, &close, &steps[0], &row["payouts"]);
    reports(world, "solo_closing", &close).await;
    for owner in [1, 2] {
        info(world, owner, "closing").await;
    }
    contracts::state_matches(world, &row["create"]["state"]).await;
}

pub(super) async fn finish(world: &mut Established, row: &J, settle: &Signed) {
    let before = accounts(world);
    let locked_before = locked_balance(world);
    assert!(!pooled(world, settle).await);
    for _ in 0..4 {
        key(world).await;
    }
    // Height 8 is past the original close deadline (7), but before the
    // second forced call's extended deadline (9).
    assert!(!pooled(world, settle).await);
    for _ in 0..2 {
        key(world).await;
    }
    finish_unlocked(world, row, settle, &before, locked_before).await;
}

pub(super) async fn finish_unlocked(
    world: &mut Established,
    row: &J,
    settle: &Signed,
    before: &[ae_state::accounts::Account; 2],
    locked_before: ae_types::Unsigned,
) {
    let steps = row["steps"].as_array().unwrap();
    force_progress::included(world, settle).await;
    ledger(world, before, settle, &steps[3], &row["payouts"]);
    assert_eq!(
        locked_balance(world),
        locked_before.add(&row["locked_amount"].as_u64().unwrap().into())
    );
    reports(world, "channel_closed", settle).await;
    let closing_block = world.world.fixture.top();
    key(world).await;
    let channel = ae_execution::channels::channel_key(settle).unwrap();
    let observation = force_progress::observation(world, channel).await;
    assert!(observation.status.is_none());
    let closing_report = observation.closed.unwrap();
    assert_eq!(
        closing_report.fields.transaction_type,
        ae_tx::TransactionKind::ChannelSettle
    );
    assert_eq!(closing_report.fields.block, closing_block);
    assert_eq!(closing_report.fields.height, 10.into());
    assert_eq!(closing_report.transaction.encode(), settle.encode());
    for owner in [1, 2] {
        info(world, owner, "closed_confirmed").await;
        closed(socket(world, owner)).await;
    }
    recovery::refused_after_removal(world).await;
}

async fn sequence(row: &J) {
    let mut world = start(row).await;
    let steps = row["steps"].as_array().unwrap();
    for step in &steps[1..3] {
        key(&world).await;
        force_progress::force(&mut world, step, force_progress::Phase::Closing).await;
    }
    let settle = sign(&mut world, &steps[3]).await;
    finish(&mut world, row, &settle).await;
    world.stop().await;
}

async fn sequences(mixed: bool) {
    let native: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_ga_closing_force.json"
    )))
    .unwrap();
    assert_eq!(native["cases"].as_array().unwrap().len(), 8);
    let mut count = 0;
    for row in native["cases"].as_array().unwrap() {
        if (row["initiator_abi"] != row["responder_abi"]) == mixed {
            eprintln!(
                "GA closing force case: ABI {}/{}, first owner {}",
                row["initiator_abi"], row["responder_abi"], row["first_owner"]
            );
            sequence(row).await;
            count += 1;
        }
    }
    assert_eq!(count, 4);
}

#[tokio::test]
async fn dual_ga_closing_force_progress_extends_deadline_and_settles_native_payouts() {
    sequences(false).await;
}

#[tokio::test]
async fn mixed_ga_closing_force_progress_extends_deadline_and_settles_native_payouts() {
    sequences(true).await;
}

#[tokio::test]
async fn closing_ga_reestablish_acks_the_forced_round_without_publishing_it() {
    let native: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_ga_closing_force.json"
    )))
    .unwrap();
    for row in native["cases"].as_array().unwrap() {
        let mut world = start(row).await;
        key(&world).await;
        let step = &row["steps"][1];
        force_progress::force(&mut world, step, force_progress::Phase::Closing).await;
        let responder = world.owner(Role::Responder).handle().updates().unwrap();
        let before = responder.inspect_pending(deadline()).await.unwrap();
        assert_eq!(json!(before.cached_state), row["create"]["state"]["client"]);
        assert_ne!(json!(before.cached_state), step["state"]["client"]);

        // Keep the responder running. Drive the original initiator transport
        // directly to exercise reestablishment without restarting the channel.
        let mut owner = world.owner(Role::Initiator);
        let until = deadline();
        owner
            .handle()
            .updates()
            .unwrap()
            .handoff(until)
            .unwrap()
            .wait(until)
            .await
            .unwrap();
        while matches!(owner.status(), registry::Status::Running) {
            owner.changed(until).await.unwrap();
        }
        let mut initiator = owner.take_handoff().unwrap().session;
        for _ in 0..2 {
            initiator.request_live_reestablish(deadline()).await;
            let report = next(&mut world.world.b).await;
            assert_eq!(report["method"], "channels.info");
            assert_eq!(report["params"]["data"]["event"], "channel_reestablished");
            // The ordered reply must follow immediately, with no channels.update.
            assert_eq!(
                request(&mut world.world.b, "channels.get.offchain_state", json!({})).await["result"],
                step["state"]["client"]
            );
            let after = responder.inspect_pending(deadline()).await.unwrap();
            assert_eq!(after.phase, crate::channels::update_session::Phase::Closing);
            assert_eq!(after.cached_state, before.cached_state);
        }
        initiator.shutdown().await;
        world.stop().await;
    }
}
