use super::super::super::linger as cached;
use super::*;
use ae_channels::options::{Cached, Value as Term, term_map};
use ae_node::channels::cache::{Id, Token};

#[test]
fn live_positive_linger_recovers_in_two_successive_new_processes() {
    run_processes(false, Some(1));
}

#[test]
fn retired_positive_linger_recovers_in_two_successive_new_processes() {
    run_processes(true, Some(1));
}

#[test]
fn live_zero_linger_recovers_in_two_successive_new_processes() {
    run_processes(false, Some(0));
}

#[test]
fn retired_zero_linger_recovers_in_two_successive_new_processes() {
    run_processes(true, Some(0));
}

pub(super) async fn connection(
    handle: &node::Handle,
    channel: [u8; 32],
    token: &str,
    value: u64,
) -> Vec<u8> {
    let (owner, fetched) = handle
        .restore_channel(
            Id {
                channel,
                account: payer().public_key(),
            },
            Token::from_client(token).unwrap(),
            deadline(),
        )
        .await
        .unwrap();
    let saved = Cached::from_cache(&fetched.options).unwrap().connection;
    let Some(Term::List(properties)) = &saved.noise else {
        panic!("saved Noise properties")
    };
    assert_eq!(
        properties.last(),
        Some(&Term::Tuple(vec![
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
        ]))
    );
    let bytes = term_map(&saved.terms()).encode().unwrap();
    drop(owner);
    cached::persisted(handle, channel).await;
    bytes
}

pub(super) async fn checkpoint(
    world: &mut World,
    value: u64,
    stage: u64,
    expected: &Value,
) -> Vec<u8> {
    assert!(value <= 1);
    // Query parameters do not expose TCP properties. Install the same saved
    // native-shaped options as the cached-linger test, after retiring owners.
    world.leave().await;
    let handle = world.running.handle();
    let channel = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    if stage == 0 {
        cached::configure(world, value).await;
    } else {
        cached::persisted(&handle, channel).await;
    }
    let bytes = connection(&handle, channel, &world.a_token, value).await;
    cached::reconnect(world, false).await;
    assert_eq!(state(&mut world.a).await, *expected);
    assert_eq!(state(&mut world.b).await, *expected);
    messages::exchange(world).await;
    bytes
}
