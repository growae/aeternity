use super::*;
use crate::channels::cache::{Id, Token};
use ae_channels::options::{Cached, Connection, Value as Term, term_map};
use num_traits::ToPrimitive;
use tokio::io::AsyncReadExt;

#[test]
fn mixed_aevm_fate_zero_linger_restores_closing_state_in_two_new_processes() {
    closing::run_with_linger(1, 3, 1, Some(0));
}

#[test]
fn mixed_aevm_fate_positive_linger_restores_closing_state_in_two_new_processes() {
    closing::run_with_linger(1, 3, 1, Some(1));
}

#[test]
fn dual_fate_zero_linger_restores_closing_state_in_two_new_processes() {
    closing::run_with_linger(3, 3, 2, Some(0));
}

#[test]
fn dual_fate_positive_linger_restores_closing_state_in_two_new_processes() {
    closing::run_with_linger(3, 3, 2, Some(1));
}

fn channel_key(channel: &str) -> [u8; 32] {
    api::decode_as(ApiType::Channel, channel)
        .unwrap()
        .try_into()
        .unwrap()
}

async fn persisted(
    parent: &crate::runtime::Handle,
    channel: [u8; 32],
    mut accounts: [AccountPublicKey; 2],
) {
    accounts.sort();
    timeout_at(deadline(), async {
        loop {
            let status = parent
                .channel_cache_status(channel, deadline())
                .await
                .unwrap();
            assert!(status.last_failure.is_none(), "{status:?}");
            if status.state.in_ram.is_empty() {
                let mut on_disk = status.state.on_disk;
                on_disk.sort();
                if on_disk == accounts {
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

pub(super) async fn cleanup(parent: &crate::runtime::Handle, active: usize) {
    timeout_at(deadline(), async {
        loop {
            let status = parent.channels().unwrap().socket_cleanup;
            assert!(!status.failed, "{status:?}");
            if status.active == active && status.retiring == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn named(value: &Term, name: &str) -> bool {
    match value {
        Term::Atom(key) => key == name,
        Term::Tuple(fields) => fields.first() == Some(&Term::atom(name)),
        _ => false,
    }
}

fn additions(value: u64) -> [Term; 2] {
    assert!(value <= 1);
    [
        Term::Tuple(vec![Term::atom("timeout"), Term::integer(1000)]),
        Term::Tuple(vec![
            Term::atom("tcp"),
            Term::List(vec![
                Term::Tuple(vec![
                    Term::atom("linger"),
                    Term::Tuple(vec![Term::atom("true"), Term::integer(5)]),
                ]),
                Term::Tuple(vec![
                    Term::atom("linger"),
                    Term::Tuple(vec![
                        Term::atom("true"),
                        Term::integer((1u64 << 32) + value),
                    ]),
                ]),
            ]),
        ]),
    ]
}

fn check_options(connection: &Connection, value: u64) {
    let Some(Term::List(properties)) = &connection.noise else {
        panic!("saved Noise properties")
    };
    let split = properties.len().checked_sub(2).unwrap();
    assert!(
        properties[..split]
            .iter()
            .all(|p| !named(p, "timeout") && !named(p, "tcp"))
    );
    assert_eq!(&properties[split..], &additions(value));
}

// Reading a saved record creates a temporary cache owner. Release it and wait
// for its exact participants to return to disk before any WebSocket startup.
async fn connections(
    parent: &crate::runtime::Handle,
    channel: [u8; 32],
    participants: [(AccountPublicKey, &str); 2],
    expected_state: &J,
    value: Option<u64>,
    expected: Option<&J>,
) -> J {
    let accounts = participants.map(|(account, _)| account);
    persisted(parent, channel, accounts).await;
    let mut raw_connections = Vec::new();
    let mut port = None;
    for (index, (account, token)) in participants.into_iter().enumerate() {
        let (lease, fetched) = parent
            .restore_channel(
                Id { channel, account },
                Token::from_client(token).unwrap(),
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(
            fetched.state.latest_signed().unwrap().1.encode(),
            transaction(&expected_state["signed_tx"]).encode()
        );
        assert_eq!(
            serde_json::to_value(
                fetched
                    .state
                    .serialize_for_client(Default::default())
                    .unwrap()
            )
            .unwrap(),
            *expected_state
        );
        let raw = fetched.options.get("connection").unwrap();
        // Compare the actual stored bytes before decoding/re-encoding them.
        if let Some(expected) = expected {
            assert_eq!(raw, &super::raw(&expected["raw"][index]));
        }
        raw_connections.push(hex::encode(raw));
        let cached = Cached::from_cache(&fetched.options).unwrap();
        assert_eq!(
            cached.role,
            if index == 0 {
                Role::Initiator
            } else {
                Role::Responder
            }
        );
        if index == 0 {
            if let Some(value) = value {
                check_options(&cached.connection, value);
            }
            let Some(Term::Integer(number)) = &cached.connection.port else {
                panic!("saved port")
            };
            port = Some(number.to_u16().unwrap());
        }
        drop(fetched);
        drop(lease);
        persisted(parent, channel, accounts).await;
    }
    let result = json!({"raw":raw_connections,"port":port.unwrap()});
    if let Some(expected) = expected {
        assert_eq!(&result, expected);
    }
    result
}

pub(super) async fn ready(world: &mut Established) {
    let parent = world.world.fixture.node.handle.clone();
    let channel = channel_key(&world.channel);
    timeout_at(deadline(), async {
        loop {
            let mut complete = true;
            for (role, account) in [
                (Role::Initiator, world.initiator),
                (Role::Responder, world.responder),
            ] {
                let Some(found) = parent.channel_owner_by_role(channel, role).unwrap() else {
                    complete = false;
                    continue;
                };
                let Some(by_account) = parent.channel_owner_by_account(channel, account.0).unwrap()
                else {
                    complete = false;
                    continue;
                };
                assert_eq!(found.id, by_account.id);
                let owner = parent
                    .information
                    .channel_registry
                    .resident(found.id)
                    .unwrap()
                    .unwrap();
                complete &= matches!(owner.status(), registry::Status::Running)
                    && owner.handle().phase() == service::Phase::Updates
                    && owner.handle().updates().is_some_and(|updates| {
                        let status = updates.status();
                        status.connected && status.peer_connected
                    });
            }
            if complete {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    world.world.owner = world.owner(Role::Initiator);
    cleanup(&parent, 1).await;
}

pub(super) async fn install(world: &mut Established, value: u64) -> J {
    let stable = world.state().await;
    let old_owner = world.world.owner.id();
    leave(world).await;
    let parent = world.world.fixture.node.handle.clone();
    let channel = channel_key(&world.channel);
    let accounts = [world.initiator, world.responder];
    let participants = [
        (world.initiator, world.world.a_token.as_str()),
        (world.responder, world.world.b_token.as_str()),
    ];
    let before = connections(&parent, channel, participants, &stable, None, None).await;
    timeout_at(deadline(), async {
        while !parent.channels().unwrap().listeners.bindings.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    cleanup(&parent, 0).await;
    let (lease, fetched) = parent
        .restore_channel(
            Id {
                channel,
                account: world.initiator,
            },
            Token::from_client(&world.world.a_token).unwrap(),
            deadline(),
        )
        .await
        .unwrap();
    let mut cached = Cached::from_cache(&fetched.options).unwrap();
    let Some(Term::List(properties)) = &mut cached.connection.noise else {
        panic!("saved Noise properties")
    };
    assert!(
        properties
            .iter()
            .all(|p| !named(p, "timeout") && !named(p, "tcp"))
    );
    properties.extend(additions(value));
    let mut options = fetched.options;
    options.insert(
        "connection".into(),
        term_map(&cached.connection.terms()).encode().unwrap(),
    );
    lease
        .update_options_if_current(fetched.state, options, deadline())
        .await
        .unwrap();
    drop(lease);
    persisted(&parent, channel, accounts).await;
    let saved = connections(&parent, channel, participants, &stable, Some(value), None).await;
    assert_ne!(saved["raw"][0], before["raw"][0]);
    assert_eq!(saved["raw"][1], before["raw"][1]);

    let old_b = world.world.b_token.clone();
    world.world.b = returning(world, true).await;
    world.world.b_token = token(&next(&mut world.world.b).await);
    assert_ne!(world.world.b_token, old_b);
    let old_a = world.world.a_token.clone();
    world.world.a = returning(world, false).await;
    world.world.a_token = token(&next(&mut world.world.a).await);
    assert_ne!(world.world.a_token, old_a);
    let a = event(&mut world.world.a, "channels.update").await;
    let b = event(&mut world.world.b, "channels.update").await;
    assert_eq!(a["params"]["data"], b["params"]["data"]);
    for socket in [&mut world.world.a, &mut world.world.b] {
        assert_eq!(
            request(socket, "channels.get.offchain_state", json!({})).await["result"],
            stable
        );
    }
    ready(world).await;
    assert_ne!(world.world.owner.id(), old_owner);
    println!(
        "GA linger installed while Open: value={value}, exact saved bytes read back, both fresh residents connected"
    );
    saved
}

pub(super) async fn inspect(parent: &crate::runtime::Handle, saved: &J, value: u64) -> u16 {
    let actual = connections(
        parent,
        channel_key(saved["channel"].as_str().unwrap()),
        [
            (
                account(&saved["initiator"]),
                saved["a_token"].as_str().unwrap(),
            ),
            (
                account(&saved["responder"]),
                saved["b_token"].as_str().unwrap(),
            ),
        ],
        &saved["expected_cached_state"],
        Some(value),
        Some(&saved["connections"]),
    )
    .await;
    println!(
        "GA linger disk restore: exact state and both raw connection records verified, temporary leases retired"
    );
    actual["port"].as_u64().unwrap().try_into().unwrap()
}

// A delayed, ordinary local peer lets the saved receive timeout complete one
// attempt. Retain this initiator WebSocket for the real responder's retry.
pub(super) async fn delayed_initiator(
    parent: &crate::runtime::Handle,
    address: std::net::SocketAddr,
    saved: &J,
    replay: &[Signed],
    port: u16,
) -> (Socket, String) {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let mut a = connect_returning(
        address,
        saved["channel"].as_str().unwrap(),
        "initiator",
        saved["a_token"].as_str().unwrap(),
    )
    .await;
    let a_token = checkpoint::restored_token(&mut a, replay, "initiator").await;
    assert_ne!(a_token, saved["a_token"].as_str().unwrap());
    let (mut delayed, _) = timeout_at(deadline(), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut packet = [0; 34];
    timeout_at(deadline(), delayed.read_exact(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&packet[..2], &[0, 32]);
    cleanup(parent, 1).await;
    let ended = tokio::time::timeout(Duration::from_secs(3), delayed.read(&mut [0; 1]))
        .await
        .unwrap();
    assert!(
        matches!(ended, Ok(0))
            || matches!(ended, Err(ref e) if e.kind() == std::io::ErrorKind::ConnectionReset)
    );
    drop(delayed);
    drop(listener);
    cleanup(parent, 0).await;
    assert_eq!(parent.channels().unwrap().admitted, 1);
    println!(
        "GA linger delayed peer: real Noise attempt retired by saved receive timeout; same initiator retained for retry"
    );
    (a, a_token)
}
