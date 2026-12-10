use super::*;
use std::collections::BTreeMap;

async fn connect_as(
    node: &Node,
    app: &App,
    seed: u8,
) -> (
    PeerPublicKey,
    net::Client,
    net::Events,
    JoinHandle<net::Exit>,
) {
    let identity = noise::Identity::from_secret([seed; 32]);
    let peer = identity.public_key();
    assert_ne!(peer, app.identity.public_key());
    let socket = TcpStream::connect(app.network.status().listening.unwrap())
        .await
        .unwrap();
    let (client, events, driver) = establish(
        node,
        socket,
        &identity,
        noise::Role::Initiator(app.identity.public_key()),
    )
    .await;
    (peer, client, events, driver)
}

async fn entries(app: &App) -> BTreeMap<PeerPublicKey, (net::Generation, message::ChainPoi)> {
    app.application
        .peers_with_capability(CHAIN_POI)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| {
            let Capability::ChainPoi(records) = entry.value else {
                panic!("typed chain POI expected")
            };
            assert_eq!(records.len(), 1);
            (entry.peer, (entry.generation, records[0].clone()))
        })
        .collect()
}

async fn count(app: &App, expected: usize) {
    within(async {
        loop {
            assert!(app.application.status().running);
            if app.application.status().connections == expected
                && entries(app).await.len() == expected
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn simultaneous_peers_keep_independent_advertisements_through_updates_and_reconnect() {
    let node = Node::new();
    let initial = node.db.view().unwrap().status();
    let app = start(&node, config(), Default::default()).await;
    let (first_id, first, _first_events, first_task) = connect_as(&node, &app, 71).await;
    let (second_id, second, _second_events, second_task) = connect_as(&node, &app, 72).await;
    assert_ne!(first_id, second_id);
    // Neither initial v2 negotiation registers its advertisement.
    for (client, values) in [
        (&first, vec![cap(1), cap(2)]),
        (&second, vec![cap(3), cap(4)]),
    ] {
        assert!(advertised(&response(client, &announce(&node, &values)).await).is_empty());
    }
    assert!(entries(&app).await.is_empty());
    response(&first, &announce(&node, &[cap(1), cap(2)])).await;
    response(&second, &announce(&node, &[cap(3), cap(4)])).await;
    count(&app, 2).await;
    let mut expected = entries(&app).await;
    assert_eq!(expected[&first_id].1, cap(2));
    assert_eq!(expected[&second_id].1, cap(4));
    let first_generation = expected[&first_id].0.clone();
    response(&first, &announce(&node, &[cap(5)])).await;
    expected.get_mut(&first_id).unwrap().1 = cap(5);
    assert_eq!(entries(&app).await, expected);
    response(&first, &announce(&node, &[])).await;
    assert_eq!(entries(&app).await, expected);
    app.application
        .set_capability(CHAIN_POI, &Capability::ChainPoi(vec![cap(7)]))
        .await
        .unwrap();
    for client in [&first, &second] {
        assert_eq!(
            advertised(&response(client, &announce(&node, &[])).await),
            vec![cap(7)]
        );
    }
    first.shutdown();
    within(first_task).await.unwrap();
    count(&app, 1).await;
    expected.remove(&first_id);
    assert_eq!(entries(&app).await, expected);
    assert!(!second.is_closed());
    response(&second, &announce(&node, &[cap(6)])).await;
    expected.get_mut(&second_id).unwrap().1 = cap(6);
    assert_eq!(entries(&app).await, expected);

    let (returned_id, returned, _returned_events, returned_task) =
        connect_as(&node, &app, 71).await;
    assert_eq!(returned_id, first_id);
    response(&returned, &announce(&node, &[cap(9)])).await;
    assert_eq!(entries(&app).await, expected);
    response(&returned, &announce(&node, &[cap(8)])).await;
    let restored = entries(&app).await;
    assert_eq!(restored.len(), 2);
    assert_ne!(restored[&first_id].0, first_generation);
    assert_eq!(restored[&first_id].1, cap(8));
    assert_eq!(restored[&second_id], expected[&second_id]);
    app.application.delete_capability(CHAIN_POI).await.unwrap();
    for client in [&returned, &second] {
        assert!(advertised(&response(client, &announce(&node, &[])).await).is_empty());
    }
    assert_eq!(entries(&app).await, restored);
    returned.shutdown();
    second.shutdown();
    within(returned_task).await.unwrap();
    within(second_task).await.unwrap();
    count(&app, 0).await;
    assert_eq!(node.db.view().unwrap().status(), initial);
    stop(app).await;
    println!(
        "Capability composition: two simultaneous peers, independent updates, one reconnect, unchanged canonical state and joined cleanup"
    );
}
