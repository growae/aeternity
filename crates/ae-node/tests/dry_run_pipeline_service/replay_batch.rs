use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "replay_generation.rs"]
mod generation;

struct Sources {
    micros: std::collections::VecDeque<(Hash256, Arc<View>)>,
    sources: Vec<Backend<'static>>,
    visits: Arc<Mutex<Vec<Hash256>>>,
    gate: Option<(usize, Arc<Gate>)>,
}
impl dry_run::Source for Sources {
    type Error = &'static str;
    fn top_height(&mut self) -> Result<Option<u64>, Self::Error> {
        panic!("no live top")
    }
    fn top_hash(&mut self) -> Result<Option<Hash256>, Self::Error> {
        panic!("no live top")
    }
    fn protocol(&mut self, _: u64) -> Result<ae_protocol::Protocol, Self::Error> {
        panic!("historical selection only")
    }
    fn transaction(
        &mut self,
        _: Hash256,
    ) -> Result<dry_run::Location, dry_run::LookupError<Self::Error>> {
        panic!("captured signed transactions only")
    }
}
impl pipeline::Source for Sources {
    type Accounts = ae_trie::MemoryStore;
    type Cache = ae_trie::MemoryStore;
    type SelectionError = &'static str;
    fn select(
        &mut self,
        h: Hash256,
    ) -> Result<Arc<View>, ae_chain::dry_run::Error<Self::SelectionError>> {
        self.visits.lock().unwrap().push(h);
        if let Some((nth, gate)) = &self.gate
            && self.visits.lock().unwrap().len() == *nth
        {
            gate.block();
        }
        self.sources
            .iter_mut()
            .find(|s| hash(&s.row["seed"]["hash"]) == h)
            .ok_or(ae_chain::dry_run::Error::InvalidHash)?
            .view(h)
    }
}
impl pipeline::replay::Source for Sources {
    fn select_replay(
        &mut self,
        p: Point,
    ) -> Result<Arc<View>, ae_chain::dry_run::Error<Self::SelectionError>> {
        use pipeline::Source;
        match p {
            Point::Hash(h) => self.select(h),
            Point::InMicro(h) => {
                let (expected, view) = self.micros.pop_front().expect("unexpected microblock");
                assert_eq!(h, expected);
                Ok(view)
            }
        }
    }
}
fn rows() -> Vec<&'static J> {
    [
        (&CORPORA[0], 1, "spend"),
        (&CORPORA[0], 6, "call_low"),
        (&CORPORA[1], 8, "spend"),
    ]
    .into_iter()
    .map(|(corpus, protocol, name)| {
        corpus["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["input"]["protocol"] == protocol && r["input"]["case_name"] == name)
            .unwrap()
    })
    .collect()
}
fn plans(rows: &[&'static J]) -> Vec<Plan> {
    rows.iter()
        .map(|row| Plan {
            point: Point::Hash(hash(&row["seed"]["hash"])),
            transactions: row["transactions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| Arc::new(Signed::decode(&bytes(&t["signed"])).unwrap()))
                .collect(),
        })
        .collect()
}
fn sources(rows: &[&'static J]) -> Sources {
    Sources {
        micros: Default::default(),
        sources: rows.iter().map(|r| Backend::new(r)).collect(),
        visits: Arc::default(),
        gate: None,
    }
}
fn captured(source: Sources) -> pipeline::Captured<Sources> {
    let (r, p) = spend();
    captured_source(source, r, p, Default::default(), Default::default())
}

#[tokio::test]
async fn batch_replays_each_historical_state_in_order_and_retains_every_selection() {
    let rows = rows();
    let source = sources(&rows);
    let visits = source.visits.clone();
    let before = source
        .sources
        .iter()
        .map(|s| s.trees.roots())
        .collect::<Vec<_>>();
    let expected = J::Array(
        rows.iter()
            .flat_map(|r| r["replay"]["body"].as_array().unwrap().clone())
            .collect(),
    );
    let plans = plans(&rows);
    let capture_count = Arc::new(AtomicUsize::new(0));
    let calls = capture_count.clone();
    let policies = Arc::new(AtomicUsize::new(0));
    let timeout = policies.clone();
    let heap = policies.clone();
    let c = config();
    let (client, owner) = pool(&c);
    let mut held = c
        .reserve(&client, Timeout::After(Duration::from_secs(10)))
        .unwrap()
        .submit_replay_batch(move |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok((
                captured(source)
                    .with_timeout_policy(move |p| {
                        assert_eq!(p, ae_execution::dry_run::Profile::Replay);
                        timeout.fetch_add(1, Ordering::Relaxed);
                        Ok(Timeout::Unbounded)
                    })
                    .with_native_heap(move || {
                        heap.fetch_add(1, Ordering::Relaxed);
                        Ok(None)
                    }),
                plans,
            ))
        })
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    let response = held.value.response.as_ref().unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        serde_json::from_slice::<J>(&response.body).unwrap(),
        expected
    );
    assert_eq!(capture_count.load(Ordering::Relaxed), 1);
    assert_eq!(policies.load(Ordering::Relaxed), 2);
    assert_eq!(
        *visits.lock().unwrap(),
        rows.iter()
            .map(|r| hash(&r["seed"]["hash"]))
            .collect::<Vec<_>>()
    );
    assert_eq!(held.value.selected.len(), 3);
    assert!(held.value.repositories.is_empty());
    assert_eq!(
        held.value
            .captured
            .as_ref()
            .unwrap()
            .source
            .sources
            .iter()
            .map(|s| s.trees.roots())
            .collect::<Vec<_>>(),
        before
    );
    let weak = held
        .value
        .selected
        .iter()
        .map(Arc::downgrade)
        .collect::<Vec<_>>();
    held.value.captured = None;
    assert!(weak.iter().all(|v| v.upgrade().is_some()));
    assert_eq!(client.available().0, 0);
    drop(held);
    assert_eq!(client.available().0, 1);
    assert!(weak.iter().all(|v| v.upgrade().is_none()));
    owner.shutdown().await;
}

#[tokio::test]
async fn batch_rejects_aggregate_preparation_and_rendering_instead_of_returning_prefixes() {
    let (row, profile) = spend();
    let rows = vec![row, row];
    let c = config();
    let (client, owner) = pool(&c);
    let source = sources(&[row]);
    let plan = plans(&[row]);
    let held = c
        .reserve(&client, Timeout::After(Duration::from_secs(10)))
        .unwrap()
        .submit_replay_batch(move |_| Ok((captured(source), plan)))
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert!(held.value.response.is_ok());
    let usage = held.value.usage.unwrap();
    drop(held);
    owner.shutdown().await;
    for mode in [
        "requests",
        "results",
        "work",
        "events",
        "json",
        "input",
        "output",
        "reads",
        "read_bytes",
    ] {
        let mut c = config();
        let mut prep = ae_execution::dry_run::prepare::Limits::default();
        let mut render = dry_run::response::Limits::default();
        match mode {
            "requests" => prep.requests = 1,
            "results" => render.results = 1,
            "work" => prep.work_bytes = 1,
            "events" => render.events = usage.rendering.events.max(usage.rendering.operations),
            "json" => render.json_bytes = usage.rendering.bytes,
            "input" => c.process.input_bytes = usage.input_bytes,
            "output" => c.process.output_bytes = usage.output_bytes,
            "reads" => c.process.read_requests = usage.read_requests,
            "read_bytes" => c.process.read_bytes = usage.read_bytes,
            _ => unreachable!(),
        }
        let source = sources(&rows);
        let visits = source.visits.clone();
        let plans = plans(&rows);
        let (client, owner) = pool(&c);
        if mode != "work" {
            let single = sources(&[row]);
            let one = super::batch::plans(&[row]);
            let held = c
                .reserve(&client, Timeout::After(Duration::from_secs(10)))
                .unwrap()
                .submit_replay_batch(move |_| {
                    Ok((captured_source(single, row, profile, prep, render), one))
                })
                .unwrap()
                .wait_retained()
                .await
                .unwrap();
            assert!(
                held.value.response.is_ok(),
                "single {mode}: {:?}",
                held.value.response
            );
            drop(held);
        }
        let held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit_replay_batch(move |_| {
                Ok((captured_source(source, row, profile, prep, render), plans))
            })
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert!(
            held.value.response.is_err(),
            "{mode}: {:?}",
            held.value.response
        );
        if matches!(mode, "requests" | "results" | "work") {
            assert!(visits.lock().unwrap().is_empty());
        }
        assert_eq!(client.available().0, 0);
        drop(held);
        assert_eq!(client.available().0, 1);
        owner.shutdown().await;
    }
}

#[tokio::test]
async fn empty_generation_skips_native_getters_but_empty_microblocks_still_select() {
    let (row, _) = spend();
    let c = config();
    let (client, owner) = pool(&c);
    let source = sources(&[row]);
    let visits = source.visits.clone();
    let cap = captured(source)
        .with_timeout_policy(|_| panic!("no microblocks"))
        .with_native_heap(|| panic!("no microblocks"));
    let held = c
        .reserve(&client, Timeout::After(Duration::from_secs(10)))
        .unwrap()
        .submit_replay_batch(move |_| Ok((cap, vec![])))
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(held.value.response.as_ref().unwrap().body, b"[]");
    assert!(visits.lock().unwrap().is_empty());
    drop(held);
    let source = sources(&[row]);
    let visits = source.visits.clone();
    let plans = vec![
        Plan {
            point: Point::Hash(hash(&row["seed"]["hash"])),
            transactions: vec![],
        },
        Plan {
            point: Point::Hash(Hash256([255; 32])),
            transactions: vec![],
        },
    ];
    let held = c
        .reserve(&client, Timeout::After(Duration::from_secs(10)))
        .unwrap()
        .submit_replay_batch(move |_| Ok((captured(source), plans)))
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert!(matches!(
        held.value.response,
        Err(pipeline::Error::Selection(_))
    ));
    assert_eq!(visits.lock().unwrap().len(), 2);
    assert_eq!(held.value.selected.len(), 1);
    drop(held);
    owner.shutdown().await;
}

#[tokio::test]
async fn later_replay_timeout_drop_and_stop_hold_the_same_admission_until_selection_returns() {
    let (row, _) = spend();
    for mode in ["native", "service", "disconnect", "stop"] {
        let c = config();
        let (client, owner) = pool(&c);
        let state = Arc::new((Mutex::new(false), Condvar::new()));
        let release = Release(state.clone());
        let (entered, rx) = mpsc::sync_channel(1);
        let mut source = sources(&[row]);
        source.gate = Some((2, Arc::new(Gate { state, entered })));
        let visits = source.visits.clone();
        let cap = captured(source).with_native_timeout(if mode == "native" {
            Timeout::After(Duration::from_secs(1))
        } else {
            Timeout::Unbounded
        });
        let plans = plans(&[row, row]);
        let ticket = c
            .reserve(
                &client,
                Timeout::After(Duration::from_secs(if mode == "service" { 1 } else { 10 })),
            )
            .unwrap()
            .submit_replay_batch(move |_| Ok((cap, plans)))
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(visits.lock().unwrap().len(), 2);
        match mode {
            "native" => assert!(matches!(
                ticket.wait_retained().await,
                Err(admission::Error::NativeTimeout)
            )),
            "service" => assert!(matches!(
                ticket.wait_retained().await,
                Err(admission::Error::Timeout)
            )),
            "disconnect" => drop(ticket),
            _ => {
                owner.stop();
                drop(ticket);
            }
        }
        assert_eq!(client.available().0, 0);
        drop(release);
        owner.shutdown().await;
        assert_eq!(client.available().0, 1);
    }
}
