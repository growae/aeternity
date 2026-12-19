use super::*;
use crate::channels::supervision::tests::{Node, deadline, native};
use std::collections::VecDeque;
mod forks;
mod unlock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Point {
    BeforePoll,
    AfterBegin,
    AfterDelivery,
    AfterRequest,
    BeforeCommit,
}
pub(super) struct Snapshot {
    revision: u64,
    rows: usize,
}
struct Gate {
    point: Point,
    crash: bool,
    entered: oneshot::Sender<Snapshot>,
    release: oneshot::Receiver<()>,
}
#[derive(Default)]
pub(in crate::channels::watcher) struct Probes {
    gates: Mutex<VecDeque<Gate>>,
    read_fault: AtomicU64,
    registration: Mutex<Option<PendingWatch>>,
}
impl Probes {
    fn panic_reads(&self, count: u64) {
        assert_eq!(self.read_fault.swap(count, Ordering::AcqRel), 0);
    }
    pub(in crate::channels::watcher) fn read(&self) {
        assert!(
            self.read_fault
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                .is_err(),
            "isolated watcher blocking read fault"
        );
    }
    fn arm(&self, point: Point) -> (oneshot::Receiver<Snapshot>, oneshot::Sender<()>) {
        self.gate(point, true)
    }
    fn gate(
        &self,
        point: Point,
        crash: bool,
    ) -> (oneshot::Receiver<Snapshot>, oneshot::Sender<()>) {
        let (entered, ready) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        self.gates.lock().unwrap().push_back(Gate {
            point,
            crash,
            entered,
            release: wait,
        });
        (ready, release)
    }
}
impl Worker {
    pub(super) async fn probe(&self, point: Point) {
        let gate = {
            let mut gates = self
                .parent
                .information
                .channel_watches
                .hub
                .probes
                .gates
                .lock()
                .unwrap();
            if gates.front().is_some_and(|g| g.point == point) {
                gates.pop_front()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(Snapshot {
                revision: self.cursor.revision(),
                rows: self.requests.rows().count(),
            });
            tokio::time::timeout_at(deadline(), gate.release)
                .await
                .unwrap()
                .unwrap();
            assert!(!gate.crash, "isolated watcher fault at {point:?}");
        }
    }
}
async fn inspect<T: Send + 'static>(
    parent: &runtime::Handle,
    work: impl FnOnce(&mut Worker) -> T + Send + 'static,
) -> T {
    let sender = parent
        .information
        .channel_watches
        .hub
        .connect(parent.clone())
        .unwrap();
    let (send, receive) = oneshot::channel();
    sender
        .send(Command::Probe(Box::new(move |worker| {
            let _ = send.send(work(worker));
        })))
        .await
        .unwrap();
    tokio::time::timeout_at(deadline(), receive)
        .await
        .unwrap()
        .unwrap()
}
async fn fault(parent: &runtime::Handle) {
    let sender = parent
        .information
        .channel_watches
        .hub
        .connect(parent.clone())
        .unwrap();
    let (send, receive) = oneshot::channel::<()>();
    sender
        .send(Command::Probe(Box::new(move |_| {
            let _owned = send;
            panic!("isolated watcher invocation fault");
        })))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout_at(deadline(), receive)
            .await
            .unwrap()
            .is_err()
    );
}
async fn mine(parent: &runtime::Handle) {
    mine_kind(parent, ae_sync::chain::on_demand::control::Kind::Key).await;
}
async fn mine_kind(parent: &runtime::Handle, kind: ae_sync::chain::on_demand::control::Kind) {
    use ae_sync::chain::on_demand::control::Command;
    tokio::time::timeout_at(deadline(), async {
        loop {
            while parent.try_output().is_some() {}
            match parent.commands().unwrap().client.submit(Command::Blocks {
                count: 1,
                kind: kind.clone(),
            }) {
                Ok(ticket) => {
                    let done = ticket.wait().await.unwrap();
                    let report = done.result.as_ref().unwrap();
                    if matches!(
                        &report.command.result,
                        Err(ae_sync::chain::on_demand::control::Error::Host(
                            ae_sync::chain::on_demand::runtime::Error::AdmissionStart(
                                ae_sync::chain::Error::Busy
                            )
                        ))
                    ) {
                        assert!(report.command.produced.is_empty());
                        tokio::task::yield_now().await;
                        continue;
                    }
                    assert!(report.command.result.is_ok(), "{done:?}");
                    break;
                }
                Err(rejected)
                    if rejected.error == ae_sync::chain::on_demand::service::Error::Busy =>
                {
                    tokio::task::yield_now().await
                }
                Err(rejected) => panic!("{rejected:?}"),
            }
        }
    })
    .await
    .unwrap();
}
async fn minimum(client: &mut Client, channel: [u8; 32]) {
    assert!(
        matches!(client.recv(deadline()).await.unwrap(), Notification::MinimumDepth { channel: got, transaction: None, ref tag } if got == channel && tag == "close")
    );
}
async fn silence(client: &mut Client) {
    client.barrier(deadline()).await.unwrap();
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
}

#[tokio::test]
async fn watcher_faults_preserve_requests_history_ownership_and_disconnect_cleanup() {
    let expected = native();
    assert_eq!(expected["first_restart"]["tables_preserved"], true);
    let node = Node::start().await;
    let parent = &node.handle;
    let mut first = parent.watch_channels(deadline()).await.unwrap();
    let mut second = parent.watch_channels(deadline()).await.unwrap();
    first
        .register_requests(
            [1; 32],
            vec![Request::Close {
                minimum_depth: 0.into(),
            }],
            deadline(),
        )
        .await
        .unwrap();
    second
        .register_requests(
            [2; 32],
            vec![Request::Close {
                minimum_depth: 0.into(),
            }],
            deadline(),
        )
        .await
        .unwrap();
    mine(parent).await;
    first.barrier(deadline()).await.unwrap();
    let original = inspect(parent, |worker| {
        worker
            .index
            .record([1; 32], 1.into(), Hash256([7; 32]), &[Hash256([8; 32])])
            .unwrap();
        worker.heights.insert([1; 32], 1);
        worker.requests.rows().cloned().collect::<Vec<_>>()
    })
    .await;
    let importer = parent.importer().unwrap();
    for _ in 0..expected["policy"]["limit"].as_u64().unwrap() {
        fault(parent).await;
        let rows = inspect(parent, |worker| {
            assert_eq!(worker.clients.len(), 2);
            assert_eq!(worker.index.len(), 1);
            assert_eq!(worker.heights.get(&[1; 32]), Some(&1));
            assert!(worker.last_top.is_none());
            assert_eq!(worker.log.events(), 0);
            worker.requests.rows().cloned().collect::<Vec<_>>()
        })
        .await;
        assert_eq!(rows, original);
        assert!(Arc::ptr_eq(&importer, &parent.importer().unwrap()));
        assert!(matches!(
            first.register([1; 32], deadline()).await,
            Err(Error::AlreadyRegistered)
        ));
        second.barrier(deadline()).await.unwrap();
    }
    drop(first);
    inspect(parent, |worker| {
        assert_eq!(worker.clients.len(), 1);
        assert!(worker.index.is_empty());
        assert!(!worker.heights.contains_key(&[1; 32]));
        assert_eq!(worker.requests.len(), 1);
    })
    .await;
    mine(parent).await;
    minimum(&mut second, [2; 32]).await;
    silence(&mut second).await;
    drop(second);
    node.stop().await;
}

#[tokio::test]
async fn partial_publication_recovers_removed_deadline_and_does_not_repeat_completed_callbacks() {
    let node = Node::start().await;
    let parent = &node.handle;
    let mut client = parent.watch_channels(deadline()).await.unwrap();
    for channel in [[1; 32], [2; 32]] {
        client
            .register_requests(
                channel,
                vec![Request::Close {
                    minimum_depth: 0.into(),
                }],
                deadline(),
            )
            .await
            .unwrap();
    }
    let before = client.barrier(deadline()).await.unwrap();
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::AfterBegin);
    mine(parent).await;
    let snapshot = tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.revision, before);
    assert_eq!(snapshot.rows, 1);
    assert!(matches!(
        client
            .barrier(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
    release.send(()).unwrap();
    let scheduled = client.barrier(deadline()).await.unwrap();
    assert!(scheduled > before);
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::AfterRequest);
    mine(parent).await;
    let snapshot = tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.revision, scheduled);
    minimum(&mut client, [1; 32]).await;
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
    let (commit, finish) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::BeforeCommit);
    release.send(()).unwrap();
    let snapshot = tokio::time::timeout_at(deadline(), commit)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.revision, scheduled);
    minimum(&mut client, [2; 32]).await;
    assert!(matches!(
        client
            .barrier(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
    finish.send(()).unwrap();
    assert!(client.barrier(deadline()).await.unwrap() > scheduled);
    silence(&mut client).await;
    drop(client);
    node.stop().await;
}

#[tokio::test]
async fn actual_cache_and_watcher_faults_share_exhaustion_and_release_all_owners() {
    use crate::channels::cache;
    let mut node = Node::start().await;
    let parent = node.handle.clone();
    let mut watcher = parent.watch_channels(deadline()).await.unwrap();
    watcher.register([1; 32], deadline()).await.unwrap();
    let state = Arc::new(
        ae_execution::channels::state::State::new(&ae_execution::channels::state::Initial {
            initiator: ae_types::AccountPublicKey([1; 32]),
            responder: ae_types::AccountPublicKey([2; 32]),
            initiator_amount: 100.into(),
            responder_amount: 50.into(),
            push_amount: 0.into(),
        })
        .unwrap(),
    );
    let id = cache::Id {
        channel: [1; 32],
        account: ae_types::AccountPublicKey([1; 32]),
    };
    let token = cache::Token::from_bytes([2; 32]);
    let lease = parent
        .cache_channel(
            id,
            state.clone(),
            Default::default(),
            token.clone(),
            deadline(),
        )
        .await
        .unwrap();
    let db = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap();
    for child in native()["cache_restart"]["restart_children"]
        .as_array()
        .unwrap()
    {
        match child.as_str().unwrap() {
            "state_cache" => cache::fault(&parent).await,
            "chain_watcher" => fault(&parent).await,
            _ => unreachable!(),
        }
        watcher.barrier(deadline()).await.unwrap();
        assert!(Arc::ptr_eq(
            &lease.fetch(deadline()).await.unwrap().state,
            &state
        ));
    }
    fault(&parent).await;
    let exit = tokio::time::timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        exit.status().failure,
        Some(runtime::Error::Channels(
            crate::channels::application::Error::RestartIntensity
        ))
    ));
    assert!(watcher.recv(deadline()).await.is_err());
    assert_eq!(parent.channel_watch_count(), 0);
    assert!(lease.fetch(deadline()).await.is_err());
    let writer = ae_storage::channel_cache::Writer::start(db, Default::default()).unwrap();
    let mut stored = ae_channels::cache::Cache::new(writer, Default::default());
    assert_eq!(
        stored
            .reestablish(id, token)
            .unwrap()
            .state
            .serialize(Default::default())
            .unwrap(),
        state.serialize(Default::default()).unwrap()
    );
}

#[tokio::test]
async fn source_identity_failure_remains_terminal_for_the_importer_generation() {
    let node = Node::start().await;
    let parent = &node.handle;
    let mut watcher = parent.watch_channels(deadline()).await.unwrap();
    watcher.register([1; 32], deadline()).await.unwrap();
    let original = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap();
    let foreign = ae_storage::Database::open_in_memory(
        original.view().unwrap().identity().clone(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let cursor = foreign.events().cursor();
    inspect(parent, move |worker| worker.cursor = cursor).await;
    assert!(matches!(
        watcher.recv(deadline()).await,
        Err(Error::Source(events::Error::WrongSource))
    ));
    assert!(parent.watch_channels(deadline()).await.is_err());
    assert!(parent.status().ready);
    assert!(parent.channels().unwrap().failure.is_none());
    node.stop().await;
}

#[tokio::test]
async fn command_waiting_on_publication_keeps_its_original_reply_and_registration_fence() {
    use std::{future::Future, task::Poll};
    let node = Node::start().await;
    let parent = &node.handle;
    let mut first = parent.watch_channels(deadline()).await.unwrap();
    first
        .register_requests(
            [1; 32],
            vec![Request::Close {
                minimum_depth: 0.into(),
            }],
            deadline(),
        )
        .await
        .unwrap();
    let mut joining = parent.watch_channels(deadline()).await.unwrap();
    let (held, go) = parent
        .information
        .channel_watches
        .hub
        .probes
        .gate(Point::BeforePoll, false);
    tokio::time::timeout_at(deadline(), held)
        .await
        .unwrap()
        .unwrap();
    let mut registering =
        Box::pin(joining.register_checkpoint([9; 32], vec![Request::Watch], deadline()));
    std::future::poll_fn(|cx| {
        assert!(registering.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    mine(parent).await;
    let expected = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap()
        .view()
        .unwrap()
        .status();
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::AfterBegin);
    go.send(()).unwrap();
    tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut registering)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    let checkpoint = tokio::time::timeout_at(deadline(), registering)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.revision(), expected.revision);
    assert_eq!(checkpoint.tip(), expected.tip.unwrap());
    assert_eq!(parent.channel_watch_count(), 2);
    assert!(matches!(
        joining.register([9; 32], deadline()).await,
        Err(Error::AlreadyRegistered)
    ));
    drop((first, joining));
    node.stop().await;
}

#[tokio::test]
async fn recovery_after_real_channel_notification_resumes_remaining_delivery_once() {
    use ae_codec::api::{self, ApiType};
    use ae_crypto::Ed25519SecretKey;
    use ae_state::channels::{Nonce, channel_id};
    use ae_tx::{
        CanonicalTransaction, ChannelTransaction, SignedTransaction, Transaction, TransactionLeaf,
        channels::{CreateDelegates, Operation},
    };
    let payer = Ed25519SecretKey::from_seed(&[41; 32]);
    let responder = Ed25519SecretKey::from_seed(&[42; 32]);
    let node = Node::with_allocations(serde_json::json!({
        api::encode(ApiType::AccountPubkey,payer.public_key().as_ref()): 1_000_000_000_000_000_000u64,
        api::encode(ApiType::AccountPubkey,responder.public_key().as_ref()): 1_000_000_000_000_000_000u64,
    })).await;
    let parent = &node.handle;
    mine(parent).await;
    let mut client = parent.watch_channels(deadline()).await.unwrap();
    let mut hashes = vec![];
    for nonce in [1u64, 2] {
        let channel = channel_id(
            payer.public_key(),
            Nonce::Number(&nonce.into()),
            responder.public_key(),
        )
        .0;
        client.register(channel, deadline()).await.unwrap();
        let tx = ChannelTransaction::new(
            Operation::Create {
                initiator: payer.public_key(),
                responder: responder.public_key(),
                initiator_amount: 1_000_000_000_000_000u64.into(),
                responder_amount: 2_000_000_000_000_000u64.into(),
                reserve: 10.into(),
                lock_period: 2.into(),
                delegates: CreateDelegates::Separate {
                    initiator: vec![],
                    responder: vec![],
                },
                state_hash: [nonce as u8; 32],
            },
            nonce.into(),
            100_000_000_000_000u64.into(),
            0.into(),
            Default::default(),
        )
        .unwrap();
        let mut bytes = parent.information.network.signing_prefix(false);
        bytes.extend(tx.encode());
        let tx = Arc::new(SignedTransaction::new(
            Transaction::new(TransactionLeaf::Channel(Box::new(tx))),
            vec![payer.sign(&bytes), responder.sign(&bytes)],
        ));
        hashes.push(tx.hash());
        parent
            .worker_bindings()
            .unwrap()
            .admission
            .current()
            .unwrap()
            .client
            .push(tx, ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
    }
    let before = client.barrier(deadline()).await.unwrap();
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::AfterDelivery);
    mine_kind(parent, ae_sync::chain::on_demand::control::Kind::Micro).await;
    let snapshot = tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.revision, before);
    let Notification::Change(first) = client.recv(deadline()).await.unwrap() else {
        panic!("first real channel report")
    };
    assert!(hashes.contains(&first.transaction_hash()));
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
    release.send(()).unwrap();
    let Notification::Change(second) = client.recv(deadline()).await.unwrap() else {
        panic!("second real channel report")
    };
    assert!(hashes.contains(&second.transaction_hash()));
    assert_ne!(first.transaction_hash(), second.transaction_hash());
    let expected = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap()
        .view()
        .unwrap()
        .status()
        .revision;
    assert_eq!(client.barrier(deadline()).await.unwrap(), expected);
    silence(&mut client).await;
    drop(client);
    node.stop().await;
}

struct PendingWatch {
    channel: [u8; 32],
    ready: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

impl runtime::Handle {
    pub(in crate::channels) fn hold_next_channel_watch(
        &self,
        channel: [u8; 32],
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (ready, entered) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let slot = &self.information.channel_watches.hub.probes.registration;
        assert!(
            slot.lock()
                .unwrap()
                .replace(PendingWatch {
                    channel,
                    ready,
                    resume
                })
                .is_none()
        );
        (entered, release)
    }
}

impl Probes {
    pub(in crate::channels::watcher) async fn before_watch(&self, channel: [u8; 32]) {
        let pending = self
            .registration
            .lock()
            .unwrap()
            .take_if(|p| p.channel == channel);
        if let Some(pending) = pending {
            pending.ready.send(()).unwrap();
            timeout_at(deadline(), pending.resume)
                .await
                .unwrap()
                .unwrap();
        }
    }
}
