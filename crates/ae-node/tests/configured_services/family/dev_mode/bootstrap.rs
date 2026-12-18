use super::*;
use ae_sync::chain::{
    on_demand::{control, runtime as command, service},
    query::blocks::{Reply as BlockReply, Request as BlockRequest},
};

fn start_gate(
    db: Arc<ae_storage::Database>,
) -> (
    Arc<Gate>,
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    (
        Arc::new(Gate {
            db,
            armed: AtomicBool::new(true),
            at_height: 0,
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(released),
        }),
        waiting,
        release,
    )
}
struct Seen {
    id: u64,
    busy: bool,
    success: bool,
    admissions: usize,
}
fn reports(h: &node::Handle, out: &mut Vec<Seen>) {
    while let Some(output) = h.try_output() {
        if let node::Output::OnDemand(root::Output::Command { completion, .. }) = output {
            let report = completion.result.as_ref().unwrap();
            let busy = busy(&completion);
            if busy {
                no_side_effects(&completion);
            }
            // Retain only observed scalars. Keeping completed Arc receipts
            // would also retain all eight command credits and prevent retries.
            out.push(Seen {
                id: completion.accepted.id,
                busy,
                success: report.command.result.is_ok(),
                admissions: report.admissions.len(),
            });
        }
    }
}
async fn collect(
    h: &node::Handle,
    e: &emitter::Handle,
    out: &mut Vec<Seen>,
    condition: impl Fn(&emitter::Status, &[Seen]) -> bool,
) {
    within(async {
        loop {
            reports(h, out);
            let status = e.status();
            assert!(status.failure.is_none(), "{status:?}");
            if condition(&status, out) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}
fn busy(completion: &service::Completion) -> bool {
    let report = completion.result.as_ref().unwrap();
    matches!(
        &report.command.result,
        Err(control::Error::Host(command::Error::AdmissionStart(
            ae_sync::chain::Error::Busy
        )))
    )
}
fn no_side_effects(completion: &service::Completion) {
    let report = completion.result.as_ref().unwrap();
    assert!(report.command.produced.is_empty());
    assert!(report.admissions.is_empty());
    assert!(report.promotions.is_empty());
    assert!(report.cancelled_packing.is_none());
    assert!(!report.recovery_required);
}

#[tokio::test]
async fn bootstrap_retries_actual_read_budget_but_direct_commands_keep_their_receipt() {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = prepared(&lab, persist, json!({}), ManualClock::new());
        let db = p.configured().chain().database().clone();
        let (gate, waiting, release) = start_gate(db.clone());
        let mut settings = commands(&lab);
        let node::Settings::OnDemand(s) = &mut settings else {
            unreachable!()
        };
        s.clock = gate;
        let r = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = r.handle();
        ready(&mut h).await;
        let e = h.development_emitter().unwrap();
        within(waiting).await.unwrap();
        let importer = h.importer().unwrap();
        // This is the same real 80.25 MiB lease that HTTP obtains before
        // dispatching CurrentKey. No import has been accepted while held.
        let read = importer.block_query().unwrap();
        release.send(()).unwrap();
        let mut completed = Vec::new();
        collect(&h, &e, &mut completed, |s, all| {
            s.unsuccessful_commands >= 1 && all.iter().any(|done| done.busy)
        })
        .await;
        assert_eq!(height(&db), 0);
        for done in &completed {
            assert!(done.busy);
        }
        // Execute and consume the real read, releasing its lease. The query
        // sees genesis because its own lease still excludes any key admission.
        let value = within(read.submit(BlockRequest::CurrentKey).unwrap().wait())
            .await
            .unwrap();
        let BlockReply::Header(value) = value else {
            panic!("current key header")
        };
        assert_eq!(value.header.common().height, 0);
        collect(&h, &e, &mut completed, |s, all| {
            s.completed_commands == s.unsuccessful_commands + 1
                && !s.command_in_flight
                && all.iter().any(|done| done.success)
        })
        .await;
        assert_eq!(height(&db), 1);
        assert!(completed.windows(2).all(|pair| pair[0].id < pair[1].id));
        let status = e.status();
        assert_eq!(status.admitted_commands, status.completed_commands);
        assert_eq!(status.bootstrap_commands, status.completed_commands);
        assert!(status.unsuccessful_commands >= 1);
        assert_eq!(completed.iter().map(|d| d.admissions).sum::<usize>(), 1);
        assert_eq!(completed.iter().filter(|d| d.success).count(), 1);
        let view = db.view().unwrap();
        let ae_chain::block::Block::Key(key) =
            view.require_block(view.status().tip.unwrap()).unwrap()
        else {
            panic!("real initial key")
        };
        assert_eq!(key.common.height, 1);
        assert_eq!(key.common.version, 6);
        assert_eq!(key.beneficiary, [42; 32]);
        assert_eq!((key.target, key.nonce), (1338, 0));
        drop(view);
        // The retry policy belongs only to bootstrap. A real direct command
        // gets its original completed Busy receipt and is never reconstructed.
        let read = within(async {
            loop {
                match importer.block_query() {
                    Ok(read) => break read,
                    Err(ae_sync::chain::Error::Busy) => tokio::task::yield_now().await,
                    Err(error) => panic!("{error:?}"),
                }
            }
        })
        .await;
        let Reply::Command(done) = reply(&h, e.emit_keyblocks(1).unwrap()).await else {
            panic!("direct command receipt")
        };
        assert!(busy(&done));
        no_side_effects(&done);
        let direct_id = done.accepted.id;
        drop(done);
        let BlockReply::Header(value) =
            within(read.submit(BlockRequest::CurrentKey).unwrap().wait())
                .await
                .unwrap()
        else {
            panic!("current key header")
        };
        assert_eq!(value.header.common().height, 1);
        reply(&h, e.settings().unwrap()).await;
        assert_eq!(e.status().last_command_id, Some(direct_id));
        assert_eq!(height(&db), 1);
        // A real reservation confirms the preceding query's accepted worker
        // has released its capacity before the unrelated manual command.
        let released = within(async {
            loop {
                match importer.block_query() {
                    Ok(read) => break read,
                    Err(ae_sync::chain::Error::Busy) => tokio::task::yield_now().await,
                    Err(error) => panic!("{error:?}"),
                }
            }
        })
        .await;
        drop(released);
        let Reply::Command(done) = reply(&h, e.emit_keyblocks(1).unwrap()).await else {
            panic!("later real command")
        };
        assert!(done.result.as_ref().unwrap().command.result.is_ok());
        assert_eq!(height(&db), 2);
        close(r, e).await;
    }
}

#[tokio::test]
async fn closing_during_bootstrap_budget_wait_never_replays_after_join() {
    let lab = Lab::new();
    let p = prepared(&lab, false, json!({}), ManualClock::new());
    let db = p.configured().chain().database().clone();
    let (gate, waiting, release) = start_gate(db.clone());
    let mut settings = commands(&lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    s.clock = gate;
    let r = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    within(waiting).await.unwrap();
    let importer = h.importer().unwrap();
    let read = importer.block_query().unwrap();
    release.send(()).unwrap();
    let mut completed = Vec::new();
    collect(&h, &e, &mut completed, |s, all| {
        s.unsuccessful_commands >= 1 && all.iter().any(|done| done.busy)
    })
    .await;
    assert_eq!(height(&db), 0);
    // The unsubmitted read lease remains held through joined shutdown; it is
    // not an accepted job and cannot acquire a later import disposition.
    let exit = within(r.shutdown()).await.unwrap();
    assert!(exit.status().joined);
    let status = e.status();
    assert!(status.joined && !status.running && !status.command_in_flight);
    assert!(status.failure.is_none(), "{status:?}");
    assert_eq!(status.admitted_commands, status.completed_commands);
    assert_eq!(status.unsuccessful_commands, status.completed_commands);
    drop(read);
    assert_eq!(e.status().admitted_commands, status.admitted_commands);
    assert_eq!(height(&db), 0);
}

struct InvalidTime(Arc<Gate>);
impl generator::Clock for InvalidTime {
    fn unix_millis(&self) -> i128 {
        self.0.unix_millis();
        -1
    }
}
#[tokio::test]
async fn failed_bootstrap_preparation_is_visible_and_joins_without_retry() {
    let lab = Lab::new();
    let p = prepared(&lab, false, json!({}), ManualClock::new());
    let db = p.configured().chain().database().clone();
    let (gate, waiting, release) = start_gate(db.clone());
    let mut settings = commands(&lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    // A clock before the Unix epoch is rejected by the real preparation
    // worker. It is not a retryable importer capacity result.
    s.clock = Arc::new(InvalidTime(gate));
    let r = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    within(waiting).await.unwrap();
    observe(&h, &e, |s| {
        s.last_command_id.is_some() && s.command_in_flight
    })
    .await;
    let accepted = e.status().last_command_id.unwrap();
    release.send(()).unwrap();
    let error = within(r.wait()).await.err().expect("bootstrap failure");
    assert!(matches!(
        error,
        node::Error::Development(emitter::Error::BootstrapFailed { command_id })
            if command_id == accepted
    ));
    let status = e.status();
    assert_eq!(
        status.failure,
        Some(emitter::Error::BootstrapFailed {
            command_id: accepted
        })
    );
    assert!(status.joined && !status.running && !status.command_in_flight);
    assert_eq!(
        (
            status.admitted_commands,
            status.completed_commands,
            status.unsuccessful_commands
        ),
        (1, 1, 1)
    );
    assert_eq!(status.bootstrap_commands, 1);
    assert_eq!(height(&db), 0);
    assert!(h.status().joined);
}

async fn bootstrap_with_closed_intake(shutdown: bool) {
    let lab = Lab::new();
    let p = prepared(&lab, false, json!({}), ManualClock::new());
    let db = p.configured().chain().database().clone();
    let (gate, waiting, release) = start_gate(db.clone());
    let mut settings = commands(&lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    s.clock = gate;
    let r = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = r.handle();
    ready(&mut h).await;
    let e = h.development_emitter().unwrap();
    within(waiting).await.unwrap();
    observe(&h, &e, |s| {
        s.last_command_id.is_some() && s.command_in_flight
    })
    .await;
    let id = e.status().last_command_id.unwrap();
    let commands = h.commands().unwrap().client;
    let importer = h.importer().unwrap();

    // One accepted job holds drain_intake before production is stopped.
    // An unused permit would not keep the drain open.
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (unblock, blocked) = std::sync::mpsc::channel();
    let job = importer
        .service_work(256)
        .unwrap()
        .submit(move || {
            let _ = entered.send(());
            blocked.recv_timeout(Duration::from_secs(20)).is_ok()
        })
        .unwrap();
    within(waiting).await.unwrap();
    if shutdown {
        h.request_shutdown();
        // On this single-thread runtime finish publishes Stopping and
        // closes intake without yielding between those two operations.
        within(async {
            while !matches!(h.status().details, node::Details::OnDemand(s) if s.phase == root::Phase::Stopping) {
                tokio::task::yield_now().await;
            }
        }).await;
    } else {
        // The same importer failure while the parent remains active must
        // still surface a bootstrap failure, without replay.
        importer.close_intake();
        assert!(
            matches!(h.status().details, node::Details::OnDemand(s) if s.phase == root::Phase::Running)
        );
    }
    assert!(commands.status().accepting);
    release.send(()).unwrap();
    let completion = within(async {
        loop {
            // A running root can already have collected the command.
            if let Some(done) = commands.front() {
                break done;
            }
            if let Some(node::Output::OnDemand(root::Output::Command { completion, .. })) =
                h.try_output()
            {
                break completion;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    unblock.send(()).unwrap();
    assert!(within(job.wait()).await.unwrap());
    let outcome = within(r.wait()).await;
    assert_eq!(completion.accepted.id, id);
    assert_eq!(completion.accepted.command, control::Command::Key);
    no_side_effects(&completion);
    let result = &completion.result.as_ref().unwrap().command.result;
    assert!(
        matches!(
            result,
            Err(control::Error::Host(command::Error::AdmissionStart(
                ae_sync::chain::Error::Closed
            )))
        ),
        "{result:?}"
    );
    let status = e.status();
    assert!(status.joined && !status.running && !status.command_in_flight);
    assert_eq!(
        (
            status.bootstrap_commands,
            status.admitted_commands,
            status.completed_commands,
            status.unsuccessful_commands
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(height(&db), 0);
    assert!(h.status().joined);
    if shutdown {
        assert!(outcome.unwrap().status().joined);
        assert!(status.failure.is_none(), "{status:?}");
    } else {
        assert!(matches!(outcome, Err(node::Error::Development(
            emitter::Error::BootstrapFailed { command_id }
        )) if command_id == id));
        assert_eq!(
            status.failure,
            Some(emitter::Error::BootstrapFailed { command_id: id })
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_intake_closed_during_shutdown_joins_with_original_receipt() {
    bootstrap_with_closed_intake(true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_intake_closed_with_open_parent_remains_a_failure() {
    bootstrap_with_closed_intake(false).await;
}
