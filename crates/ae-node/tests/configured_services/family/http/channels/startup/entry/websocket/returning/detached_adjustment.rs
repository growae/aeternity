use super::onchain::{request, state};
use super::*;
use ae_node::channels::{
    adjustment, client, update_service as service, update_session, updates::Block,
};

async fn history(commands: &service::Commands) -> client::HistorySnapshot {
    let query = client::HistoryQuery::new(3, None, None).unwrap();
    let service::Reply::History(log) = commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("history")
    };
    log
}

#[tokio::test]
async fn detached_deposit_and_withdraw_preserve_the_live_owner_and_signed_state() {
    for role in [Role::Initiator, Role::Responder] {
        let mut world = World::with_options(true, "&ttl=0").await;
        let node = world.running.handle();
        let key = api::decode_as(ApiType::Channel, &world.channel)
            .unwrap()
            .try_into()
            .unwrap();
        let owner = node.channel_by_role(key, role).unwrap().unwrap();
        let (socket, name, id) = match role {
            Role::Initiator => (&mut world.a, "initiator", &world.a_token),
            Role::Responder => (&mut world.b, "responder", &world.b_token),
        };
        let before = state(socket).await;
        for method in ["channels.deposit", "channels.withdraw"] {
            for (params, code) in [
                (json!({"amount":"100"}), 1008),
                (json!({"amount":1,"meta":42}), 1014),
            ] {
                let response = request(socket, method, params).await;
                assert_eq!(response["error"]["data"][0]["code"], code, "{response}");
            }
        }

        socket.close(None).await.unwrap();
        // The socket can retire before the owner consumes its monitor event.
        let lost =
            timeout_at(deadline(), async {
                loop {
                    let log = history(&owner.commands).await;
                    if log.entries().first().is_some_and(|e| {
                        e.entry.operation == "disconnect" && e.entry.tag == "error"
                    }) {
                        break log;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();

        for kind in [adjustment::Kind::Deposit, adjustment::Kind::Withdraw] {
            for notes in [vec![], vec![b"note".to_vec()]] {
                let command = adjustment::Command {
                    kind,
                    account: None,
                    amount: 1.into(),
                    metadata: notes.into(),
                    options: Default::default(),
                    block: Block::Hash(ae_types::Hash256::ZERO),
                };
                let result = owner
                    .commands
                    .adjustment(command, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await;
                assert!(
                    matches!(&result,Err(service::CommandError::Round(error))
                    if matches!(error.as_ref(),update_session::Error::Client(e)
                        if matches!(e.as_ref(),client::Error::Signing(ae_channels::signing::Error::ClientDisconnected)))),
                    "{kind:?} {result:?}"
                );
                assert_eq!(history(&owner.commands).await.entries(), lost.entries());
            }
        }

        *socket = connect(world.address, &returning(&world.channel, name, id)).await;
        assert_eq!(&token(&next(socket).await), id);
        assert_eq!(
            node.channel_by_role(key, role).unwrap().unwrap().id,
            owner.id
        );
        assert_eq!(state(socket).await, before);
        world.update().await;
        world.stop().await;
    }
}
