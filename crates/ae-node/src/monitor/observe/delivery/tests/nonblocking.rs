use super::*;
use crate::monitor::{
    publisher_owner::RestartBudget,
    statistics_owner::{self, Acquisition, Query as Request},
    test_support::{StatisticsPoint, StatisticsProbe},
};
use ae_chain::repository::Read as _;
use std::{
    sync::{
        Condvar,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

struct ReaderQueue {
    id: usize,
    serial: Mutex<()>,
    gate: Option<Arc<ReadGate>>,
}
struct ReadGate {
    key: Vec<u8>,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    released: Mutex<bool>,
    changed: Condvar,
}
struct Release(Arc<ReadGate>);
impl Drop for Release {
    fn drop(&mut self) {
        *self.0.released.lock().unwrap() = true;
        self.0.changed.notify_all();
    }
}
struct Audit {
    parent: std::thread::ThreadId,
    protected: Mutex<Vec<usize>>,
    old_parent_calls: AtomicUsize,
    parent_queues: Mutex<Vec<usize>>,
}
#[derive(Clone)]
struct Queued {
    inner: Reads,
    queue: Arc<ReaderQueue>,
    audit: Arc<Audit>,
}
impl Queued {
    fn record(&self) {
        if std::thread::current().id() == self.audit.parent {
            self.audit.parent_queues.lock().unwrap().push(self.queue.id);
            if self
                .audit
                .protected
                .lock()
                .unwrap()
                .contains(&self.queue.id)
            {
                self.audit.old_parent_calls.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    fn fresh(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            audit: self.audit.clone(),
            queue: Arc::new(ReaderQueue {
                id: self.queue.id + 1,
                serial: Mutex::new(()),
                gate: None,
            }),
        }
    }
}
impl NodeReader for Queued {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.record();
        let _serial = self.queue.serial.lock().unwrap();
        self.inner.node(hash)
    }
}
impl repo::Read for Queued {
    fn source_id(&self) -> u64 {
        self.inner.source_id()
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        self.record();
        let _serial = self.queue.serial.lock().unwrap();
        if std::thread::current().id() != self.audit.parent
            && let Some(gate) = &self.queue.gate
            && key == gate.key
        {
            let entered = gate.entered.lock().unwrap().take();
            if let Some(entered) = entered {
                entered.send(()).unwrap();
                let (_released, timeout) = gate
                    .changed
                    .wait_timeout_while(
                        gate.released.lock().unwrap(),
                        Duration::from_secs(5),
                        |released| !*released,
                    )
                    .unwrap();
                if timeout.timed_out() {
                    return Err(repo::Error::Backend("finite test read gate".into()));
                }
            }
        }
        self.inner.get(key)
    }
    fn prefix(&self, p: &[u8], n: usize) -> Result<repo::Entries, repo::Error> {
        self.record();
        let _serial = self.queue.serial.lock().unwrap();
        self.inner.prefix(p, n)
    }
    fn range(&self, a: &[u8], b: &[u8], n: usize) -> Result<repo::Entries, repo::Error> {
        self.record();
        let _serial = self.queue.serial.lock().unwrap();
        self.inner.range(a, b, n)
    }
    fn visit_range(
        &self,
        a: &[u8],
        b: &[u8],
        n: usize,
        visit: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        self.record();
        let _serial = self.queue.serial.lock().unwrap();
        self.inner.visit_range(a, b, n, visit)
    }
}
struct Rig<S> {
    owner: statistics_owner::Owner<S>,
    budget: RestartBudget,
    closing: Arc<AtomicBool>,
    probe: StatisticsProbe,
}
impl<S> Rig<S> {
    fn new() -> Self {
        let closing = Arc::new(AtomicBool::new(false));
        let probe = StatisticsProbe::default();
        Self {
            owner: statistics_owner::Owner::new(
                closing.clone(),
                Arc::new(Mutex::new(())),
                Arc::new(Mutex::new(Default::default())),
                probe.clone(),
            ),
            budget: Default::default(),
            closing,
            probe,
        }
    }
    fn tick(&mut self, state: &mut Observing) -> Option<Error> {
        self.owner.retain(|q| state.window.accepts_statistics(q));
        self.owner.poll(&mut self.budget, Instant::now);
        let error = self
            .owner
            .take_error()
            .and_then(|(q, e)| state.window.statistics_error(q, e.clone()).then_some(e));
        error.or_else(|| self.owner.take_notice())
    }
}
struct Traced<'a, S> {
    inner: statistics_owner::Adapter<'a, S>,
    trace: Option<(Arc<Audit>, usize)>,
}
impl<S: repo::Read + Send + 'static> Acquisition<S> for Traced<'_, S> {
    fn acquire(
        &mut self,
        view: &repo::View<S>,
        query: Request,
        shared: Option<Vec<ae_chain::block::MicroBlock>>,
    ) -> Poll<Result<calculations::Counts, Error>> {
        let result = self.inner.acquire(view, query, shared);
        // This barrier is inside the parent call, before control returns to
        // Window. It detects ANY later old-Reader operation, regardless of key
        // or the scheduling of the child's actual blocking get.
        if self.inner.yielded()
            && let Some((audit, id)) = &self.trace
        {
            audit.protected.lock().unwrap().push(*id);
        }
        result
    }
    fn can_share(&self) -> bool {
        self.inner.can_share()
    }
    fn new_attempt(&self) -> bool {
        self.inner.new_attempt()
    }
    fn yielded(&self) -> bool {
        self.inner.yielded()
    }
    fn retain(&mut self, accepts: impl Fn(Request) -> bool) {
        self.inner.retain(accepts);
    }
}
fn cycle<S: repo::Read + Send + 'static>(
    rig: &mut Rig<S>,
    state: &mut Observing,
    view: &repo::View<S>,
    mut gate: impl FnMut(Query) -> Result<(), Error>,
    trace: Option<(Arc<Audit>, usize)>,
) -> super::super::super::window::Outcome {
    let error = rig.tick(state);
    let mut adapter = Traced {
        inner: statistics_owner::Adapter {
            owner: &mut rig.owner,
        },
        trace,
    };
    let mut result = state.window.poll_with_budget_and_statistics(
        view,
        &mut state.revision,
        &mut state.height,
        &mut state.seen,
        public(),
        &mut || Ok(100_000),
        &mut gate,
        &mut state.output,
        &mut adapter,
        WORK_QUANTUM,
    );
    result.error = error.or(result.error);
    assert!(state.window.status(state.revision).last_work_units <= WORK_QUANTUM);
    assert!(state.window.status(state.revision).occupancy <= WINDOW_CAPACITY);
    result
}
fn finish<S: repo::Read + Send + 'static>(
    rig: &mut Rig<S>,
    state: &mut Observing,
    view: &repo::View<S>,
) {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(cycle(rig, state, view, |_| Ok(()), None).error.is_none());
        if state.window.status(state.revision).work == Work::Idle {
            return;
        }
        assert!(Instant::now() < end, "nonblocking fixture completion");
        std::thread::yield_now();
    }
}
fn samples(out: &Output) -> usize {
    out.effects
        .iter()
        .filter(|e| is_statistics_effect(e))
        .count()
}

#[test]
fn blocked_backend_read_yields_its_reader_and_preserves_other_frontiers() {
    let (view, _) = journal_view(&["key10", "micro1", "micro2", "key11"]);
    let (entered, waiting) = std::sync::mpsc::channel();
    let gate = Arc::new(ReadGate {
        key: repo::key(repo::KEYS, 9u64.to_be_bytes()),
        entered: Mutex::new(Some(entered)),
        released: Mutex::new(false),
        changed: Condvar::new(),
    });
    let release = Release(gate.clone());
    let audit = Arc::new(Audit {
        parent: std::thread::current().id(),
        protected: Mutex::new(vec![]),
        old_parent_calls: AtomicUsize::new(0),
        parent_queues: Mutex::new(vec![]),
    });
    let old = repo::View::load_with_config(
        Queued {
            inner: view.source().clone(),
            queue: Arc::new(ReaderQueue {
                id: 1,
                serial: Mutex::new(()),
                gate: Some(gate),
            }),
            audit: audit.clone(),
        },
        view.config().clone(),
    )
    .unwrap();
    let mut rig = Rig::new();
    let mut state = Observing::default();
    assert!(
        cycle(
            &mut rig,
            &mut state,
            &old,
            |_| Ok(()),
            Some((audit.clone(), 1))
        )
        .error
        .is_none()
    );
    assert!(rig.owner.status().in_flight);
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut fresh =
        repo::View::load_with_config(old.source().fresh(), old.config().clone()).unwrap();
    assert_ne!(old.source().queue.id, fresh.source().queue.id);
    assert_eq!(old.source().source_id(), fresh.source().source_id());
    for _ in 0..4 {
        fresh =
            repo::View::load_with_config(fresh.source().fresh(), fresh.config().clone()).unwrap();
        assert!(
            cycle(&mut rig, &mut state, &fresh, |_| Ok(()), None)
                .error
                .is_none()
        );
    }
    let window = state.window.status(state.revision);
    assert_eq!(window.frontiers[0].completed_revision, Some(4));
    assert_eq!(window.frontiers[1].completed_revision, Some(4));
    assert_eq!(window.frontiers[2].pending.unwrap().revision, 1);
    assert_eq!(rig.owner.status().requests, 1);
    assert_eq!(samples(&state.output), 0);
    assert_eq!(state.output.generations, 0);
    assert_eq!(audit.old_parent_calls.load(Ordering::SeqCst), 0);
    assert!(audit.parent_queues.lock().unwrap().contains(&3));
    drop(release);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut current = fresh;
    loop {
        current = repo::View::load_with_config(current.source().fresh(), current.config().clone())
            .unwrap();
        let id = current.source().queue.id;
        assert!(
            cycle(
                &mut rig,
                &mut state,
                &current,
                |_| Ok(()),
                Some((audit.clone(), id))
            )
            .error
            .is_none()
        );
        if state.window.status(state.revision).work == Work::Idle {
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert_eq!(audit.old_parent_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rig.owner.status().requests, 2);
    assert_eq!(samples(&state.output), 6);
    let mut expected = Observing::default();
    expected.finish(&view);
    same_lane_effects(&state.output, &expected.output);
    assert_eq!(state.output.generations, expected.output.generations);
    rig.owner.finish();
    assert!(rig.owner.status().joined);
}

fn request(view: &repo::View<Reads>, event: Hash256) -> Request {
    Request {
        event_revision: view.status().revision,
        event,
        ordinal: 0,
        generation: statistics_owner::Generation::Pow(9),
        public_key: Some(public()),
    }
}
fn acquire(
    rig: &mut Rig<Reads>,
    view: &repo::View<Reads>,
    query: Request,
) -> Poll<Result<calculations::Counts, Error>> {
    statistics_owner::Adapter {
        owner: &mut rig.owner,
    }
    .acquire(view, query, None)
}
fn poll_until(rig: &mut Rig<Reads>, mut done: impl FnMut(&statistics_owner::Status) -> bool) {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        rig.owner.poll(&mut rig.budget, Instant::now);
        if done(&rig.owner.status()) {
            return;
        }
        assert!(Instant::now() < end, "statistics child readiness");
        std::thread::yield_now();
    }
}

#[tokio::test]
async fn ready_counts_validate_retained_selection_across_append_and_encoded_fork() {
    for changed in [false, true] {
        let (view, blocks) = journal_view(&["key11"]);
        let mut rig = Rig::new();
        let mut state = Observing::default();
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            cycle(
                &mut rig,
                &mut state,
                &view,
                |q| {
                    if q == Query::StatisticsGeneration(10) {
                        Err(Error::Unavailable)
                    } else {
                        Ok(())
                    }
                },
                None,
            );
            if samples(&state.output) == 3 && !rig.owner.status().in_flight {
                break;
            }
            assert!(Instant::now() < end);
            std::thread::yield_now();
        }
        assert_eq!(rig.owner.status().requests, 1);
        let mut held = rig.probe.hold_next(StatisticsPoint::AfterReply);
        cycle(&mut rig, &mut state, &view, |_| Ok(()), None);
        tokio::time::timeout(Duration::from_secs(5), held.entered())
            .await
            .unwrap()
            .unwrap();
        poll_until(&mut rig, |s| s.completed == 2);
        assert_eq!(samples(&state.output), 3);
        let original = blocks["key11"].hash().unwrap();
        let Block::Key(mut header) = blocks["key11"].clone() else {
            panic!("key");
        };
        header.beneficiary[0] ^= 1;
        header.common.previous_hash = blocks["key10"].hash().unwrap().0;
        header.common.previous_key_hash = blocks["key10"].hash().unwrap().0;
        let fork = Block::Key(header);
        let fork_hash = fork.hash().unwrap();
        // Explicit encoded two-view fixture, not a consensus-admitted fork or
        // an administrative rollback. Event 1 and its exact block remain.
        let fresh = revised_view(&view, |values| {
            let tip = if changed { fork_hash } else { original };
            if changed {
                values.insert(repo::key(repo::BLOCKS, fork_hash.0), fork.encode().unwrap());
                let mut height = 11u64.to_be_bytes().to_vec();
                height.extend(fork_hash.0);
                values.insert(repo::key(repo::HEIGHTS, height), vec![]);
                values.insert(
                    repo::key(repo::KEYS, 11u64.to_be_bytes()),
                    fork_hash.0.to_vec(),
                );
            }
            let change = repo::Change {
                revision: 2,
                inserted: changed.then_some(tip),
                removed: vec![],
                discarded: vec![],
                old_tip: Some(original),
                new_tip: tip,
                ancestor: Some(if changed {
                    blocks["key10"].hash().unwrap()
                } else {
                    tip
                }),
                detached: vec![],
                attached: if changed { vec![tip] } else { vec![] },
                requeue: vec![],
                confirm: vec![],
            };
            assert_eq!(repo::Change::decode(&change.encode()).unwrap(), change);
            values.insert(repo::key(repo::EVENTS, 2u64.to_be_bytes()), change.encode());
            values.insert(
                repo::STATUS.to_vec(),
                repo::Status {
                    revision: 2,
                    tip: Some(tip),
                }
                .encode(),
            );
        });
        assert_eq!(fresh.event(1).unwrap(), view.event(1).unwrap());
        assert_eq!(
            fresh.require_block(original).unwrap(),
            view.require_block(original).unwrap()
        );
        let outcome = cycle(&mut rig, &mut state, &fresh, |_| Ok(()), None);
        assert!(
            outcome.error.is_none(),
            "fresh snapshot: {:?}",
            outcome.error
        );
        assert_eq!(rig.owner.status().requests, 2);
        assert_eq!(rig.owner.status().acquisition_snapshot, Some(1));
        assert_eq!(rig.owner.status().validation_snapshot, Some(2));
        if changed {
            assert_eq!(samples(&state.output), 3);
            assert_eq!(
                state.window.oldest().unwrap().statistics_stage,
                Stage::Generation(10)
            );
        } else {
            assert_eq!(samples(&state.output), 6);
        }
        held.release().unwrap();
        finish(&mut rig, &mut state, &fresh);
        assert_eq!(rig.owner.status().requests, if changed { 3 } else { 2 });
        assert_eq!(samples(&state.output), 6);
        let last = state
            .output
            .effects
            .iter()
            .rev()
            .find_map(|e| {
                if let calculations::Effect::Metric("gen_stats.tx.total", value) = e {
                    Some(value.clone())
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(last, if changed { 0.into() } else { 3.into() });
        assert_eq!(state.revision, Some(2));
        rig.owner.finish();
        assert!(rig.owner.status().joined);
    }
}

#[tokio::test]
async fn ready_result_precedes_actual_join_and_closed_admission_discards_late_work() {
    pos_ready_counts_use_native_selection_and_accept_fresh_revision();
    let (view, blocks) = journal_view(&["key10"]);
    let query = request(&view, blocks["key10"].hash().unwrap());
    let mut rig = Rig::new();
    let mut held = rig.probe.hold_next(StatisticsPoint::AfterReply);
    rig.probe.retire_next(StatisticsPoint::AfterReply);
    assert!(acquire(&mut rig, &view, query).is_pending());
    tokio::time::timeout(Duration::from_secs(5), held.entered())
        .await
        .unwrap()
        .unwrap();
    poll_until(&mut rig, |s| s.completed == 1);
    assert!(!rig.owner.status().joined);
    assert!(rig.owner.status().running);
    assert_eq!(rig.owner.status().restarts, 0);
    let Poll::Ready(Ok(counts)) = acquire(&mut rig, &view, query) else {
        panic!("ready counts");
    };
    assert_eq!(
        counts,
        calculations::Counts {
            total: 0,
            monitoring: 0,
            microblocks: 0
        }
    );
    // A queued request may lose its child only after the actual thread exits;
    // the completion above is already consumed and must never be replayed.
    assert!(acquire(&mut rig, &view, query).is_pending());
    held.release().unwrap();
    poll_until(&mut rig, |s| s.joined);
    assert_eq!(rig.owner.status().restarts, 1);
    assert_eq!(
        rig.owner.take_error(),
        Some((query, Error::StatisticsChildExited))
    );
    assert!(rig.owner.take_error().is_none());
    assert_eq!(rig.owner.status().completed, 1);
    assert!(rig.owner.failure().is_none());
    rig.owner.poll(&mut rig.budget, Instant::now);
    let mut pending = rig.probe.hold_next(StatisticsPoint::BeforeAcquisition);
    assert!(acquire(&mut rig, &view, query).is_pending());
    tokio::time::timeout(Duration::from_secs(5), pending.entered())
        .await
        .unwrap()
        .unwrap();
    rig.closing.store(true, Ordering::Release);
    rig.owner.poll(&mut rig.budget, Instant::now);
    assert!(!rig.owner.joined());
    assert_eq!(
        acquire(&mut rig, &view, query),
        Poll::Ready(Err(Error::Closed))
    );
    let requests = rig.owner.status().requests;
    pending.release().unwrap();
    poll_until(&mut rig, |s| s.joined);
    assert!(rig.owner.joined());
    assert!(rig.owner.take_error().is_none());
    assert_eq!(rig.owner.status().requests, requests);
    assert_eq!(rig.owner.status().restarts, 1);
}

#[test]
fn returned_error_clears_without_witness_and_validation_refusal_retains_ready_counts() {
    let (view, blocks) = journal_view(&["key10"]);
    let query = request(&view, blocks["key10"].hash().unwrap());
    let key = repo::key(repo::KEYS, 9u64.to_be_bytes());
    let mut rig = Rig::new();
    view.source().reads.lock().unwrap().clear();
    view.source().fail_once(key.clone());
    assert!(acquire(&mut rig, &view, query).is_pending());
    poll_until(&mut rig, |s| s.completed == 1);
    // Consume a returned backend refusal without any snapshot/witness read.
    assert_eq!(reads(&view, &key), 1);
    assert_eq!(
        rig.owner.take_error(),
        Some((query, Error::Data("monitor chain query")))
    );
    assert!(rig.owner.take_error().is_none());
    assert_eq!(reads(&view, &key), 1);
    assert_eq!(rig.owner.status().restarts, 0);
    assert!(acquire(&mut rig, &view, query).is_pending());
    assert_eq!(rig.owner.status().requests, 1); // retry is a later tick
    rig.owner.poll(&mut rig.budget, Instant::now);
    assert!(acquire(&mut rig, &view, query).is_pending());
    poll_until(&mut rig, |s| s.completed == 2);
    let fresh = revised_view(&view, |_| {});
    fresh.source().fail_once(key);
    assert_eq!(
        acquire(&mut rig, &fresh, query),
        Poll::Ready(Err(Error::Data("monitor chain query")))
    );
    assert_eq!(rig.owner.status().requests, 2);
    assert!(rig.owner.take_error().is_none()); // Ready(Ok) remains retained
    let Poll::Ready(Ok(counts)) = acquire(&mut rig, &fresh, query) else {
        panic!("retained completion");
    };
    assert_eq!(counts.total, 0);
    assert_eq!(rig.owner.status().requests, 2);
    assert_eq!(rig.owner.status().completed, 2);
    assert_eq!(rig.owner.status().restarts, 0);
    rig.owner.finish();

    let (view, _) = journal_view(&["key10"]);
    let mut rig = Rig::new();
    let mut state = Observing::default();
    cycle(
        &mut rig,
        &mut state,
        &view,
        |q| {
            if q == Query::StatisticsGeneration(9) {
                Err(Error::Unavailable)
            } else {
                Ok(())
            }
        },
        None,
    );
    assert_eq!(
        state.window.status(state.revision).frontiers[0].completed_revision,
        Some(1)
    );
    view.source()
        .fail_once(repo::key(repo::KEYS, 9u64.to_be_bytes()));
    cycle(&mut rig, &mut state, &view, |_| Ok(()), None);
    poll_until(&mut rig, |s| s.completed == 1);
    let (query, error) = rig.owner.take_error().unwrap();
    assert!(state.window.statistics_error(query, error.clone()));
    // Same coordinator tick as Ready(Err) consumption: no second Owner::poll.
    // The ordinal remains pending, and this retained status is not a new error.
    let mut adapter = statistics_owner::Adapter {
        owner: &mut rig.owner,
    };
    let outcome = state.window.poll_with_budget_and_statistics(
        &view,
        &mut state.revision,
        &mut state.height,
        &mut state.seen,
        public(),
        &mut || Ok(100_000),
        &mut |_| Ok(()),
        &mut state.output,
        &mut adapter,
        WORK_QUANTUM,
    );
    assert!(outcome.error.is_none());
    let frontier = &state.window.status(state.revision).frontiers[2];
    assert_eq!(frontier.error, Some(error));
    assert_eq!(
        frontier.pending.unwrap().statistics_stage,
        Stage::Generation(9)
    );
    assert_eq!(samples(&state.output), 0);
    assert_eq!(rig.owner.status().requests, 1);
    assert_eq!(rig.owner.status().restarts, 0);
    assert!(rig.owner.take_error().is_none());
    finish(&mut rig, &mut state, &view);
    assert_eq!(state.revision, Some(1));
    assert!(
        state.window.status(state.revision).frontiers[2]
            .error
            .is_none()
    );
    assert_eq!(samples(&state.output), 3);
    assert_eq!(rig.owner.status().requests, 2);
    rig.owner.finish();
}

fn pos_ready_counts_use_native_selection_and_accept_fresh_revision() {
    let native: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_monitor_generations.json"
    )))
    .unwrap();
    let (view, blocks) = fixture();
    let network = NetworkProfile::custom(
        b"ae_monitor_delivery".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Ceres,
        }],
    )
    .unwrap();
    let mut rig = Rig::new();
    for (index, (case, id)) in [("pos_empty", "key11_empty"), ("pos_last_micro", "key11")]
        .into_iter()
        .enumerate()
    {
        let row = native["extra"]["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == case)
            .unwrap();
        let block = &blocks[id];
        let hash = block.hash().unwrap();
        assert_eq!(
            hex::encode(hash.0),
            row["input"]["key_hash"].as_str().unwrap()
        );
        let expected_previous = row["input"]["micros"]
            .as_array()
            .unwrap()
            .last()
            .map(|value| {
                Hash256(
                    hex::decode(value.as_str().unwrap())
                        .unwrap()
                        .try_into()
                        .unwrap(),
                )
            });
        let generation = statistics_owner::Generation::of(
            block,
            HeaderMode::Hyperchain,
            row["input"]["height"].as_u64().unwrap(),
        );
        assert_eq!(
            generation,
            statistics_owner::Generation::Pos(expected_previous)
        );
        let metric = |name: &str| {
            row["output"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .find(|event| event["kind"] == "metric" && event["name"] == name)
                .unwrap()["value"]
                .as_u64()
                .unwrap() as usize
        };
        let expected = calculations::Counts {
            total: metric("gen_stats_tx"),
            monitoring: metric("gen_stats_tx_monitoring"),
            microblocks: metric("gen_stats_microblocks"),
        };
        let mut values = (*view.source().values).clone();
        values.insert(
            repo::IDENTITY.to_vec(),
            repo::Identity::for_algorithm(
                &network,
                blocks["key9"].hash().unwrap(),
                Hash256::ZERO,
                ConsensusAlgorithm::Hyperchain,
            )
            .encode(),
        );
        values.insert(
            repo::STATUS.to_vec(),
            repo::Status {
                revision: 12,
                tip: Some(hash),
            }
            .encode(),
        );
        // Original decoded callback inputs with a Hyperchain read configuration,
        // not a consensus-admitted HC chain. Only the async acquisition is new.
        let pos = repo::View::load_with_config(
            Reads {
                values: Arc::new(values),
                ..Default::default()
            },
            repo::ReadConfig {
                mode: HeaderMode::Hyperchain,
                ..Default::default()
            },
        )
        .unwrap();
        pos.source().reads.lock().unwrap().clear();
        let query = Request {
            event_revision: 12,
            event: hash,
            ordinal: 0,
            generation,
            public_key: Some(public()),
        };
        assert!(acquire(&mut rig, &pos, query).is_pending());
        assert_eq!(rig.owner.status().requests, index as u64 + 1);
        poll_until(&mut rig, |status| status.completed == index as u64 + 1);
        let fresh = revised_view(&pos, |values| {
            values.insert(
                repo::STATUS.to_vec(),
                repo::Status {
                    revision: 13,
                    tip: Some(hash),
                }
                .encode(),
            );
        });
        assert_eq!(fresh.source().source_id(), pos.source().source_id());
        assert_eq!(acquire(&mut rig, &fresh, query), Poll::Ready(Ok(expected)));
        assert_eq!(rig.owner.status().acquisition_snapshot, Some(12));
        assert_eq!(rig.owner.status().validation_snapshot, Some(13));
        assert_eq!(
            (
                rig.owner.status().generation,
                rig.owner.status().requests,
                rig.owner.status().completed,
                rig.owner.status().restarts
            ),
            (1, index as u64 + 1, index as u64 + 1, 0)
        );
        assert!(!rig.owner.status().in_flight);
        let reads = pos.source().reads.lock().unwrap();
        assert!(reads.keys().all(|key| key.first() != Some(&repo::KEYS)));
        if let Some(previous) = expected_previous {
            assert_eq!(reads.get(&repo::key(repo::BLOCKS, previous.0)), Some(&1));
        } else {
            assert!(reads.keys().all(|key| key.first() != Some(&repo::BLOCKS)));
        }
    }
    rig.owner.finish();
    assert!(rig.owner.status().joined && !rig.owner.status().running);
    assert_eq!(
        (
            rig.owner.status().requests,
            rig.owner.status().completed,
            rig.owner.status().restarts
        ),
        (2, 2, 0)
    );
}

#[test]
fn statistics_retirement_preserves_the_next_ordinal_with_a_removed_application_filter() {
    use crate::configuration::{
        Configuration,
        monitor::statistics_account,
        resolution::{Context, Directories},
    };
    let mut context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    context
        .set(
            "aemon".into(),
            "publisher_pubkey".into(),
            serde_json::json!(ae_codec::api::encode(
                ae_codec::api::ApiType::AccountPubkey,
                &public().0
            )),
        )
        .unwrap();
    let config = Configuration::empty();
    assert_eq!(
        statistics_account(&config.resolve(&context).unwrap()),
        Ok(Some(public()))
    );
    // One event closes two generations. The worker owns the first cast only.
    let (view, blocks) = journal_view(&["key11"]);
    let mut rig = Rig::new();
    let mut state = Observing::default();
    rig.probe.retire_next(StatisticsPoint::BeforeAcquisition);
    assert!(
        cycle(&mut rig, &mut state, &view, |_| Ok(()), None)
            .error
            .is_none()
    );
    assert_eq!(rig.owner.status().requests, 1);
    context.remove("aemon", "publisher_pubkey");
    let end = Instant::now() + Duration::from_secs(5);
    while !rig.owner.poll_supervised(&mut rig.budget, Instant::now) {
        assert!(Instant::now() < end);
        std::thread::yield_now();
    }
    let (query, error) = rig.owner.take_error().unwrap();
    assert_eq!(query, request(&view, blocks["key11"].hash().unwrap()));
    assert_eq!(error, Error::StatisticsChildExited);
    assert!(!state.window.statistics_error(
        Request {
            ordinal: 1,
            ..query
        },
        error.clone()
    ));
    assert!(state.window.statistics_error(query, error));
    // Keep registration pending while independent lanes settle both
    // generations. Nothing may be sent with an old or partial filter.
    for _ in 0..3 {
        assert!(
            cycle(&mut rig, &mut state, &view, |_| Ok(()), None)
                .error
                .is_none()
        );
        assert!(rig.owner.status().registering);
        assert_eq!(rig.owner.status().requests, 1);
        assert_eq!(samples(&state.output), 0);
    }
    assert_eq!(state.output.generations, 1);
    let filter = statistics_account(&config.resolve(&context).unwrap()).unwrap();
    assert_eq!(filter, None);
    assert!(
        !rig.owner
            .registration_done(Ok(filter), &mut rig.budget, Instant::now)
    );
    finish(&mut rig, &mut state, &view);
    assert_eq!(state.output.generations, 2);
    assert_eq!(state.revision, Some(1));
    let status = rig.owner.status();
    assert_eq!(
        (
            status.requests,
            status.completed,
            status.interrupted,
            status.restarts
        ),
        (2, 1, 1, 1)
    );
    assert_eq!(
        lane_effects(&state.output, 1),
        [
            &calculations::Effect::Metric("gen_stats.tx.total", 3.into()),
            &calculations::Effect::Metric("gen_stats.tx.monitoring", 0.into()),
            &calculations::Effect::Metric("gen_stats.microblocks.total", 2.into()),
        ]
    );
}
