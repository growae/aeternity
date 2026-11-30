use super::*;
use ae_p2p::{
    address::Address,
    registry::admin::{Query, Selection, Snapshot},
};

fn query() -> Query {
    Query {
        selection: Selection::Blocked,
        count: false,
        entries: 1,
        bytes: 1024,
    }
}
fn address(n: u64) -> Address {
    Address {
        id: peer(n, false).id,
        host: b"::1".to_vec(),
        port: None,
    }
}
#[test]
fn retained_results_have_separate_bounded_credit_and_survive_worker_shutdown() {
    let temp = Temp::new();
    let worker = Worker::start(
        service(db(&temp), config()),
        Settings {
            requests: 1,
            bytes: 1280,
            single_request_bytes: 1280,
            maximum_sample: 1,
        },
    )
    .unwrap();
    let client = worker.client();
    let rt = runtime();
    rt.block_on(client.apply(1, Command::BlockAddress(address(20))).unwrap())
        .unwrap();
    let before = rt.block_on(client.inspect().unwrap()).unwrap();
    let held = rt.block_on(client.admin_peers(query()).unwrap()).unwrap();
    assert_eq!(held.value, Snapshot::Peers(vec![address(20)]));
    assert_eq!(client.outstanding(), (0, 0));
    assert_eq!(client.admin_outstanding(), (1, 1280));
    assert!(matches!(client.admin_peers(query()), Err(Error::Saturated)));
    // Retained output must not starve refresh/effects/control work even with
    // exactly one work slot and a fully occupied result-byte allowance.
    assert_eq!(rt.block_on(client.inspect().unwrap()).unwrap(), before);
    rt.block_on(client.apply(2, Command::Unblock(address(20).id)).unwrap())
        .unwrap();
    worker.shutdown().unwrap();
    assert_eq!(held.value, Snapshot::Peers(vec![address(20)]));
    assert_eq!(client.admin_outstanding(), (1, 1280));
    drop(held);
    assert_eq!(client.admin_outstanding(), (0, 0));
    assert!(matches!(client.admin_peers(query()), Err(Error::Stopped)));
}
#[test]
fn query_errors_abandoned_replies_and_failed_admission_release_result_credit() {
    let temp = Temp::new();
    let worker = Worker::start(
        service(db(&temp), config()),
        Settings {
            requests: 1,
            maximum_sample: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let client = worker.client();
    let rt = runtime();
    for n in [20, 21] {
        rt.block_on(client.apply(n, Command::BlockAddress(address(n))).unwrap())
            .unwrap();
    }
    let before = rt.block_on(client.inspect().unwrap()).unwrap();
    assert!(matches!(
        rt.block_on(client.admin_peers(query()).unwrap()),
        Err(Error::Service(crate::registry::Error::Policy(
            ae_p2p::registry::Error::ResourceLimit
        )))
    ));
    assert_eq!(client.admin_outstanding(), (0, 0));
    assert!(matches!(
        client.admin_peers(Query {
            entries: 2,
            ..query()
        }),
        Err(Error::RequestTooLarge)
    ));
    assert!(matches!(
        client.admin_peers(Query {
            bytes: usize::MAX,
            ..query()
        }),
        Err(Error::RequestTooLarge)
    ));
    let count = rt
        .block_on(
            client
                .admin_peers(Query {
                    count: true,
                    entries: usize::MAX,
                    bytes: usize::MAX,
                    ..query()
                })
                .unwrap(),
        )
        .unwrap();
    assert_eq!(count.value, Snapshot::Count(2));
    drop(count);
    let pending = client.inspect().unwrap();
    assert!(matches!(client.admin_peers(query()), Err(Error::Saturated)));
    assert_eq!(client.admin_outstanding(), (0, 0));
    assert_eq!(rt.block_on(pending).unwrap(), before);
    let abandoned = client
        .admin_peers(Query {
            count: true,
            ..query()
        })
        .unwrap();
    drop(abandoned);
    wait(|| client.outstanding() == (0, 0) && client.admin_outstanding() == (0, 0));
    assert_eq!(rt.block_on(client.inspect().unwrap()).unwrap(), before);
    worker.shutdown().unwrap();
}
