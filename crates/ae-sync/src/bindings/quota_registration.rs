use super::*;
use crate::test_support::{Node, transaction};
#[test]
fn live_tail_registration_keeps_one_incarnation_and_retained_between_poll_events() {
    let mut node = Node::new();
    let client = node.client();
    let mut replacement = Node::new();
    let next = replacement.client();
    let (owner, binding) = Owner::new(&node.db);
    owner.install(Pool::new(client.clone()), 1);
    client
        .force_push(transaction())
        .unwrap()
        .wait_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    let (snapshot, after) = binding.live_snapshot().unwrap();
    assert_eq!(snapshot.generation, 1);
    assert!(client.events_after(&after, 4).unwrap().events.is_empty());
    client
        .force_push(transaction())
        .unwrap()
        .wait_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    assert_eq!(
        client
            .wait_for_events(&after, 4, std::time::Duration::ZERO)
            .unwrap()
            .events
            .len(),
        1
    );
    let mut calls = 0;
    let (snapshot, cursor) = binding
        .live_snapshot_using(|c| {
            calls += 1;
            let cursor = c.event_cursor();
            if calls == 1 {
                owner.install(Pool::new(next.clone()), 2);
            }
            cursor
        })
        .unwrap();
    assert_eq!((calls, snapshot.generation), (2, 2));
    let selected = snapshot.value.unwrap().client;
    assert!(selected.same_worker(&next));
    assert_eq!(cursor, selected.event_cursor());
    assert!(selected.events_after(&cursor, 4).unwrap().events.is_empty());
    assert!(matches!(
        client.events_after(&cursor, 4),
        Err(ae_storage::pool::worker::events::ReadError::WrongStream)
    ));
    let mut changes = 0;
    assert!(matches!(
        binding.live_snapshot_using(|c| {
            changes += 1;
            let cursor = c.event_cursor();
            owner.install(
                Pool::new(if changes % 2 == 0 {
                    client.clone()
                } else {
                    next.clone()
                }),
                changes + 2,
            );
            cursor
        }),
        Err(RegistrationError::Changed)
    ));
    assert_eq!(changes, 4);
    owner.withdraw();
    assert!(matches!(
        binding.live_snapshot(),
        Err(RegistrationError::Unavailable)
    ));
    drop(owner);
    node.stop_worker();
    replacement.stop_worker();
}
