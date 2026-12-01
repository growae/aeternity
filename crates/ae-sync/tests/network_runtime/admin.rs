use super::*;
use ae_p2p::{
    address::{Address, Port},
    discovery::Target,
    registry::Direction,
};
use network::admin::{Query, Selection, Snapshot};

fn query(selection: Selection) -> Query {
    Query {
        selection,
        count: false,
        entries: 16,
        bytes: 8192,
    }
}
async fn read(h: &network::Handle, selection: Selection) -> Snapshot {
    within(h.admin_peers(query(selection)).unwrap().wait())
        .await
        .unwrap()
        .snapshot
        .value
        .clone()
}
fn raw() -> Address {
    Address {
        id: PeerPublicKey([9; 32]),
        host: b"::1".to_vec(),
        port: Some(Port::from_decimal("999999999999999999999999999999").unwrap()),
    }
}
#[tokio::test]
async fn retained_query_quotas_do_not_starve_owner_refresh_or_shutdown() {
    let node = Node::new();
    let (local, _) = identities();
    let mut c = config();
    c.worker.requests = 1;
    c.commands = 2;
    let (mut h, _events, _incoming, task) = start(&node, local, c).await;
    command(&h, Command::BlockAddress(raw())).await;
    let held = within(h.admin_peers(query(Selection::Blocked)).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(held.snapshot.value, Snapshot::Peers(vec![raw()]));
    // The reply owns one result reservation, but no work reservation.
    // Exhaustion rejects only the new query and must leave the owner live.
    assert!(matches!(
        within(h.admin_peers(query(Selection::Blocked)).unwrap().wait()).await,
        Err(network::Error::Registry(_))
    ));
    command(&h, Command::Unblock(raw().id)).await;
    status(&mut h, |s| {
        s.policy.as_ref().is_some_and(|p| p.counts.blocked == 0)
    })
    .await;
    stop(&h, task).await;
    assert_eq!(held.snapshot.value, Snapshot::Peers(vec![raw()]));
    assert!(matches!(
        h.admin_peers(query(Selection::Blocked)),
        Err(network::Error::Closed)
    ));
    drop(held);
}
#[tokio::test]
async fn query_retains_network_byte_and_request_limits_until_dropped() {
    let node = Node::new();
    let (local, _) = identities();
    for by_bytes in [false, true] {
        let mut c = config();
        c.commands = if by_bytes { 4 } else { 1 };
        if by_bytes {
            c.command_bytes = 8192 + 256;
        }
        let (h, _events, _incoming, task) = start(&node, local.clone(), c).await;
        let held = within(h.admin_peers(query(Selection::Blocked)).unwrap().wait())
            .await
            .unwrap();
        assert!(matches!(
            h.command(Command::Unblock(raw().id)),
            Err(network::Error::Busy)
        ));
        drop(held);
        command(&h, Command::BlockAddress(raw())).await;
        let q = Query {
            count: true,
            bytes: usize::MAX,
            entries: usize::MAX,
            ..query(Selection::Blocked)
        };
        let count = within(h.admin_peers(q).unwrap().wait()).await.unwrap();
        assert_eq!(count.snapshot.value, Snapshot::Count(1));
        drop(count);
        let bad = Query {
            entries: 0,
            ..query(Selection::Blocked)
        };
        assert!(matches!(
            within(h.admin_peers(bad).unwrap().wait()).await,
            Err(network::Error::Registry(_))
        ));
        assert_eq!(
            read(&h, Selection::Blocked).await,
            Snapshot::Peers(vec![raw()])
        );
        stop(&h, task).await;
    }
}
#[tokio::test]
async fn exact_peer_queries_and_raw_blocking_follow_owned_loopback_lifecycle() {
    let node = Node::new();
    let (local, remote) = identities();
    let mut c = config();
    c.registry.policy.maximum_inbound = 0.into();
    let (mut h, _events, mut incoming_events, task) = start(&node, local.clone(), c).await;
    let (client, _remote_events, remote_task) =
        incoming(&node, &h, local.public_key(), &remote).await;
    // A bodyless error reply uses its v1 envelope to select the pending
    // request slot, so match that version before testing the block/close.
    let first_ping = Message::new(
        Kind::Ping,
        1,
        ping(&node, 4321).fields().clone(),
        Default::default(),
    )
    .unwrap();
    let request = client.request(&first_ping, None).unwrap();
    let (accepted, received) = forwarded(&h, &mut incoming_events).await;
    let s = status(&mut h, |s| {
        s.policy.as_ref().is_some_and(|p| p.counts.temporary == 1)
    })
    .await;
    let revision = s.policy.unwrap().policy_revision;
    let expected = Address {
        id: remote.public_key(),
        host: b"127.0.0.1".to_vec(),
        port: Some(4321u16.into()),
    };
    for select in [
        Selection::Connected(None),
        Selection::Connected(Some(Direction::Inbound)),
    ] {
        assert_eq!(
            read(&h, select).await,
            Snapshot::Peers(vec![expected.clone()])
        );
    }
    for select in [
        Selection::Connected(Some(Direction::Outbound)),
        Selection::Available(Target::Verified),
        Selection::Available(Target::Unverified),
    ] {
        assert_eq!(read(&h, select).await, Snapshot::Peers(vec![]));
    }
    for direction in [None, Some(Direction::Inbound), Some(Direction::Outbound)] {
        assert_eq!(
            read(&h, Selection::ConnectedWithKeys(direction)).await,
            Snapshot::Connected {
                keys: vec![remote.public_key()],
                peers: if direction == Some(Direction::Outbound) {
                    vec![]
                } else {
                    vec![expected.clone()]
                }
            }
        );
    }
    assert_eq!(h.status().policy.unwrap().policy_revision, revision);
    // An unknown raw address is representable without DNS or a transport port.
    command(&h, Command::BlockAddress(raw())).await;
    command(
        &h,
        Command::BlockAddress(Address {
            id: remote.public_key(),
            ..raw()
        }),
    )
    .await;
    // A pending first ping fences graceful disconnect until its response is
    // written. Complete that callback before joining the remote driver.
    let response =
        Message::response_error(Kind::Ping, b"blocked".to_vec(), Default::default()).unwrap();
    within(accepted.finish_ping(&received, Some(&response)).unwrap())
        .await
        .unwrap();
    let net::Reply::Response(reply) = within(request).await.unwrap() else {
        panic!()
    };
    assert_eq!(reply.message(), &response);
    within(remote_task).await.unwrap();
    drop(received);
    status(&mut h, |s| {
        s.sockets == 0
            && s.policy
                .as_ref()
                .is_some_and(|p| p.counts.temporary == 0 && p.counts.blocked == 2)
    })
    .await;
    assert_eq!(
        read(&h, Selection::Connected(None)).await,
        Snapshot::Peers(vec![])
    );
    let Snapshot::Peers(blocked) = read(&h, Selection::Blocked).await else {
        panic!()
    };
    assert!(blocked.contains(&expected) && blocked.contains(&raw()));
    command(&h, Command::Unblock(remote.public_key())).await;
    command(&h, Command::Unblock(raw().id)).await;
    let exit = stop(&h, task).await;
    assert_eq!(exit.registry.unwrap().saved_peers().count(), 0);
    let (h, _events, _incoming, task) = start(&node, local, config()).await;
    assert_eq!(read(&h, Selection::Blocked).await, Snapshot::Peers(vec![]));
    assert_eq!(
        read(&h, Selection::Available(Target::Both)).await,
        Snapshot::Peers(vec![])
    );
    stop(&h, task).await;
}
