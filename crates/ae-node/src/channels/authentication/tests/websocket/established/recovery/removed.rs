use super::*;
use ae_chain::repository::{self as repo, Read};

const AMOUNTS: [u64; 2] = [1_000_000_000_000_000, 2_000_000_000_000_000];
const FEE: u64 = 100_000_000_000_000;

fn channel_key(channel: &str) -> [u8; 32] {
    api::decode_as(ApiType::Channel, channel)
        .unwrap()
        .try_into()
        .unwrap()
}

// Compare the actual durable cache bytes without restoring a record, rotating
// a token, or changing its close watch just to inspect it.
fn persisted(parent: &crate::runtime::Handle, channel: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let database = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap();
    database
        .view()
        .unwrap()
        .source()
        .prefix(&repo::key(26, channel_key(channel)), 3)
        .unwrap()
}

async fn retired(parent: &crate::runtime::Handle, channel: &str) {
    timeout_at(deadline(), async {
        loop {
            let status = parent.channels().unwrap();
            if status.admitted == 0 && status.websockets == 0 && status.jobs.active == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for role in [Role::Initiator, Role::Responder] {
        assert!(
            parent
                .channel_by_role(channel_key(channel), role)
                .unwrap()
                .is_none()
        );
    }
}

async fn cached(parent: &crate::runtime::Handle, channel: &str, count: usize, watching: bool) {
    timeout_at(deadline(), async {
        loop {
            let status = parent
                .channel_cache_status(channel_key(channel), deadline())
                .await
                .unwrap();
            assert!(status.last_failure.is_none(), "{status:?}");
            if status.state.in_ram.is_empty()
                && status.state.on_disk.len() == count
                && status.close_watch_registered == watching
                && status.close_watch_pending == watching
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

// The close watcher can still own a read when the resident retires.
// Sampling spare slots at that instant can mistake a temporary reservation
// for the pool size and then time out when every slot has been returned.
// Node::launch_in prepares both the initial and reopened fixtures with
// the default importer limits.
async fn wait_for_importer(parent: &crate::runtime::Handle) {
    let importer = parent.importer().unwrap();
    let limits = crate::runtime::Preparation::default().pow.importer;
    let full = (limits.jobs, limits.bytes);
    timeout_at(deadline(), async {
        while importer.available() != full {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "importer capacity {:?}, expected {full:?}",
            importer.available()
        )
    });
}

async fn refused(
    parent: &crate::runtime::Handle,
    address: std::net::SocketAddr,
    channel: &str,
    tokens: [&str; 2],
) {
    retired(parent, channel).await;
    let before = persisted(parent, channel);
    wait_for_importer(parent).await;
    for (role, token) in ["initiator", "responder"].into_iter().zip(tokens) {
        let mut client = connect_returning(address, channel, role, token).await;
        let reports = closed(&mut client).await;
        // Native locate_on_chain returns not_found before cache restoration.
        // It is an unhandled parsing error: no fsm_up or JSON-RPC error report.
        assert!(reports.is_empty(), "removed channel {role}: {reports:?}");
    }
    retired(parent, channel).await;
    wait_for_importer(parent).await;
    assert_eq!(persisted(parent, channel), before);
}

pub(super) async fn refused_after_removal(world: &Established) {
    let parent = &world.world.fixture.node.handle;
    retired(parent, &world.channel).await;
    cached(parent, &world.channel, 2, true).await;
    refused(
        parent,
        world.world.address,
        &world.channel,
        [&world.world.a_token, &world.world.b_token],
    )
    .await;
}

pub(super) async fn replace_closing_clients(world: &mut Established) {
    let database = world.world.fixture.database();
    let view = database.view().unwrap();
    let channel = channel_key(&world.channel);
    let trees = view
        .trees(view.status().tip.unwrap(), Default::default())
        .unwrap();
    assert!(trees.channels.lookup(channel).unwrap().is_none());
    drop(trees);
    drop(view);
    drop(database);
    for responder in [false, true] {
        let role = if responder {
            Role::Responder
        } else {
            Role::Initiator
        };
        let owner = world.owner(role);
        let phase = owner.handle().updates().unwrap().status().phase;
        let expected = if responder {
            world.world.b_token.clone()
        } else {
            world.world.a_token.clone()
        };
        let mut replacement = returning(world, responder).await;
        assert_eq!(token(&next(&mut replacement).await), expected);
        let old = if responder {
            &mut world.world.b
        } else {
            &mut world.world.a
        };
        assert!(closed(old).await.is_empty());
        *old = replacement;
        let current = world.owner(role);
        assert_eq!(current.id(), owner.id());
        assert!(matches!(current.status(), registry::Status::Running));
        assert_eq!(current.handle().updates().unwrap().status().phase, phase);
    }
}

fn closing(world: &Established) -> Signed {
    let transaction = ae_tx::ChannelTransaction::new(
        Operation::CloseMutual {
            channel: channel_key(&world.channel),
            from: ae_types::Id::new(ae_types::IdTag::Account, world.initiator.0),
            initiator_amount: (AMOUNTS[0] - FEE / 2).into(),
            responder_amount: (AMOUNTS[1] - FEE / 2).into(),
        },
        0.into(),
        FEE.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let unsigned = Signed::new(
        Transaction::new(TransactionLeaf::Channel(Box::new(transaction))),
        vec![],
    );
    dual::signed(&world.world, &unsigned, world.initiator, true)
}

async fn reopen(world: Established, row: &J, expected: Vec<(Vec<u8>, Vec<u8>)>) {
    let Established { world, channel, .. } = world;
    let World {
        fixture,
        a,
        b,
        owner,
        a_token,
        b_token,
        ..
    } = world;
    let Fixture {
        node,
        clock,
        signed,
        channel: fixture_channel,
        creation,
        key,
    } = fixture;
    let before = node
        .handle
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap()
        .view()
        .unwrap()
        .status();
    let path = node.preserve((a, b, owner)).await;
    let mut node = Node::reopen(path, Fixture::initial(row), clock.clone()).await;
    let address = node
        .running
        .as_mut()
        .unwrap()
        .listen_configured_http(
            crate::http::ConfiguredLimits {
                timeout: Duration::from_secs(10),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap()[4]
        .status()
        .address;
    let fixture = Fixture {
        node,
        clock,
        signed,
        channel: fixture_channel,
        creation,
        key,
    };
    assert_eq!(fixture.database().view().unwrap().status(), before);
    cached(&fixture.node.handle, &channel, 2, false).await;
    assert_eq!(persisted(&fixture.node.handle, &channel), expected);
    refused(
        &fixture.node.handle,
        address,
        &channel,
        [&a_token, &b_token],
    )
    .await;
    // Native state-cache init does not reconstruct close-watch processes from
    // disk records. A clean reopen preserves those records without reopening
    // a removed channel or silently altering their retention policy.
    fixture.clock.0.fetch_add(10_000, Ordering::Release);
    fixture.mine(Kind::Key).await;
    cached(&fixture.node.handle, &channel, 2, false).await;
    assert_eq!(persisted(&fixture.node.handle, &channel), expected);
    refused(
        &fixture.node.handle,
        address,
        &channel,
        [&a_token, &b_token],
    )
    .await;
    fixture.node.stop().await;
}

async fn sequence(abi: u64, responder_abi: u64, restart: bool) {
    let row = Established::row_for_pair(abi, responder_abi, true);
    let mut world =
        Established::with_amounts(row.clone(), Duration::from_secs(10), false, AMOUNTS).await;
    let close = closing(&world);
    leave(&mut world).await;
    cached(&world.world.fixture.node.handle, &world.channel, 2, true).await;
    let stored = persisted(&world.world.fixture.node.handle, &world.channel);
    assert_eq!(stored.len(), 2);
    let pool = world
        .world
        .fixture
        .node
        .handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap();
    pool.client
        .push(
            Arc::new(close.clone()),
            ae_mempool::pool::Event::Created,
            false,
        )
        .unwrap()
        .await
        .unwrap();
    drop(pool);
    world
        .world
        .fixture
        .clock
        .0
        .fetch_add(10_000, Ordering::Release);
    world.world.fixture.mine(Kind::Micro).await;
    {
        let database = world.world.fixture.database();
        let view = database.view().unwrap();
        assert_eq!(view.location(close.hash()).unwrap(), view.status().tip);
        assert!(
            view.trees(view.status().tip.unwrap(), Default::default())
                .unwrap()
                .channels
                .lookup(channel_key(&world.channel))
                .unwrap()
                .is_none()
        );
        let effects = view
            .channel_events(view.status().tip.unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(effects.len(), 1);
        assert_eq!(effects[0].transaction, close.hash());
    }
    refused_after_removal(&world).await;
    assert_eq!(
        persisted(&world.world.fixture.node.handle, &world.channel),
        stored
    );
    if restart {
        reopen(world, &row, stored).await;
        return;
    }
    for _ in 0..3 {
        unilateral::key(&world).await;
        cached(&world.world.fixture.node.handle, &world.channel, 2, true).await;
        assert_eq!(
            persisted(&world.world.fixture.node.handle, &world.channel),
            stored
        );
    }
    unilateral::key(&world).await;
    cached(&world.world.fixture.node.handle, &world.channel, 0, false).await;
    assert!(persisted(&world.world.fixture.node.handle, &world.channel).is_empty());
    refused(
        &world.world.fixture.node.handle,
        world.world.address,
        &world.channel,
        [&world.world.a_token, &world.world.b_token],
    )
    .await;
    world.stop().await;
}

#[tokio::test]
async fn dual_ga_removed_channels_preserve_terminal_cache_rules_and_refuse_restart() {
    for abi in [1, 3] {
        for restart in [false, true] {
            sequence(abi, abi, restart).await;
        }
    }
}

#[tokio::test]
async fn mixed_ga_removed_channels_preserve_terminal_cache_rules_and_refuse_restart() {
    for (abi, responder) in [(1, 3), (3, 1)] {
        for restart in [false, true] {
            sequence(abi, responder, restart).await;
        }
    }
}
