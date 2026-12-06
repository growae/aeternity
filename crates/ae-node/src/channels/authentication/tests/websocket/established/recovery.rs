use super::*;

async fn returning(world: &Established, responder: bool) -> Socket {
    let (role, token) = if responder {
        ("responder", &world.world.b_token)
    } else {
        ("initiator", &world.world.a_token)
    };
    let token = token.replace('+', "%2B").replace('=', "%3D");
    // Both a live reattachment and cached restoration retain the original
    // connection options; these replacement host/port values are unused.
    let query = format!(
        "protocol=json-rpc&role={role}&host=invalid.invalid&port=1&existing_channel_id={}&existing_fsm_id={token}",
        world.channel
    );
    let address = world.world.address;
    let stream = TcpStream::connect(address).await.unwrap();
    tokio_tungstenite::client_async(format!("ws://{address}/channel?{query}"), stream)
        .await
        .unwrap()
        .0
}
async fn leave(world: &mut Established) {
    assert_eq!(
        request(&mut world.world.a, "channels.leave", json!({})).await["result"],
        "ok"
    );
    event(&mut world.world.a, "channels.leave").await;
    event(&mut world.world.b, "channels.leave").await;
    closed(&mut world.world.a).await;
    closed(&mut world.world.b).await;
    let parent = &world.world.fixture.node.handle;
    timeout_at(deadline(), async {
        loop {
            let state = parent.channels().unwrap();
            if state.admitted == 0 && state.websockets == 0 && state.jobs.active == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn transfer(world: &mut Established, round: u64) {
    let signed = world.begin().await;
    signature(&mut world.world.a, "channels.update", &signed).await;
    let committed = world.complete().await;
    let TransactionLeaf::Channel(tx) = committed.transaction().leaf() else {
        panic!()
    };
    assert_eq!(*tx.nonce(), round.into());
}

#[tokio::test]
async fn ga_live_client_replacement_preserves_pending_signature_and_owner_at_both_roles() {
    for abi in [1, 3] {
        for responder in [false, true] {
            let mut world = Established::new(abi).await;
            let record = world.world.fixture.record();
            let before = world.state().await;
            let signed = faults::stage(&mut world, responder).await;
            let role = if responder {
                Role::Responder
            } else {
                Role::Initiator
            };
            let owner = world.owner(role);
            let mut replacement = returning(&world, responder).await;
            let current_token = if responder {
                &world.world.b_token
            } else {
                &world.world.a_token
            };
            assert_eq!(&token(&next(&mut replacement).await), current_token);
            let old = if responder {
                &mut world.world.b
            } else {
                &mut world.world.a
            };
            closed(old).await;
            *old = replacement;
            assert_eq!(world.owner(role).id(), owner.id());
            assert!(matches!(owner.status(), registry::Status::Running));
            // The captured signing request remains valid after normal client
            // replacement; the actor keeps its pending operation and state.
            faults::finish(&mut world, responder, &signed).await;
            assert_ne!(world.state().await, before);
            assert_eq!(world.world.fixture.record(), record);
            transfer(&mut world, 3).await;
            world.stop().await;
        }
    }
}

#[tokio::test]
async fn ga_cached_channels_restore_exact_signed_state_and_continue_across_repeated_restarts() {
    for abi in [1, 3] {
        let mut world = Established::new(abi).await;
        let record = world.world.fixture.record();
        transfer(&mut world, 2).await;
        for round in [3, 4] {
            let stable = world.state().await;
            leave(&mut world).await;
            let old_b = world.world.b_token.clone();
            world.world.b = returning(&world, true).await;
            world.world.b_token = token(&next(&mut world.world.b).await);
            assert_ne!(world.world.b_token, old_b);
            let old_a = world.world.a_token.clone();
            world.world.a = returning(&world, false).await;
            world.world.a_token = token(&next(&mut world.world.a).await);
            assert_ne!(world.world.a_token, old_a);
            let a = event(&mut world.world.a, "channels.update").await;
            let b = event(&mut world.world.b, "channels.update").await;
            assert_eq!(a["params"]["data"], b["params"]["data"]);
            assert_eq!(world.state().await, stable);
            transfer(&mut world, round).await;
            assert_eq!(world.world.fixture.record(), record);
        }
        world.stop().await;
    }
}
