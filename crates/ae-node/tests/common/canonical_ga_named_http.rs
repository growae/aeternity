// Exercise both client routes across explicit rollback boundaries on the
// original Ceres named-call tail. Use the captured signed JSON and GA info.
use super::*;
use ae_chain::repository::rollback::Target;
use ae_node::http;
use ae_storage::Database;

#[derive(Clone, Copy, Debug)]
enum Phase {
    Missing,
    Pending,
    Mined,
}

fn strings(body: &mut J) {
    match body {
        J::Number(n) => *body = J::String(n.to_string()),
        J::Array(items) => items.iter_mut().for_each(strings),
        J::Object(items) => items.values_mut().for_each(strings),
        _ => (),
    }
}

async fn compare(listener: &http::Handle, step: &J, phase: Phase) {
    let label = step["label"].as_str().unwrap();
    let signed = &step["lookup"]["body"];
    let id = signed["hash"].as_str().unwrap();
    let missing = (404, json!({"reason":"Transaction not found"}));
    let lookup = match phase {
        Phase::Missing => missing.clone(),
        Phase::Pending => {
            let mut body = signed.clone();
            body["block_height"] = json!(-1);
            body["block_hash"] = json!("none");
            (200, body)
        }
        Phase::Mined => (200, signed.clone()),
    };
    let info = match phase {
        Phase::Missing => missing,
        Phase::Pending => (404, json!({"reason":"Tx not mined"})),
        Phase::Mined => match label {
            "direct_named" => (200, json!({"ga_info":step["info"]})),
            // The original dispatcher selects the ordinary call serializer
            // for the paying-for wrapper even though its inner GA succeeded.
            "sponsored_named" => (500, json!({"reason":"Internal server error"})),
            "preclaim" | "claim" | "first_pointer" | "retarget" => {
                (400, json!({"reason":"Tx has no info"}))
            }
            _ => panic!("unexpected step {label}"),
        },
    };
    for (suffix, expected) in [("", lookup), ("/info", info)] {
        for version in ["v2", "v3"] {
            for query in ["", "?int-as-string=false", "?int-as-string=true"] {
                let path = format!("/{version}/transactions/{id}{suffix}{query}");
                let mut response = expected.clone();
                if version == "v3" && query == "?int-as-string=true" {
                    strings(&mut response.1);
                }
                assert_eq!(
                    http_get::get(listener, &path).await,
                    response,
                    "{phase:?} {label} {path}"
                );
            }
        }
    }
}

fn check_blocks(db: &Database, rows: &[J], canonical: usize, stored: usize) {
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    let expected = if canonical == 0 {
        &rows[0]["previous"]
    } else {
        &rows[canonical - 1]["hash"]
    };
    assert_eq!(view.status().tip, Some(hash(expected)));
    assert!(db.pool_view().unwrap().members(1).unwrap().is_empty());
    for (i, row) in rows.iter().enumerate() {
        let id = hash(&row["hash"]);
        assert_eq!(view.is_canonical(id).unwrap(), i < canonical);
        if i < canonical {
            verify(db, row);
        } else if i < stored {
            verify_record(db, row);
        } else {
            assert!(view.block(id).unwrap().is_none());
            assert!(view.record(id).unwrap().is_none());
        }
        if let Block::Micro(micro) = block(row) {
            for tx in micro.transactions {
                assert_eq!(
                    view.location(tx.hash()).unwrap(),
                    (i < canonical).then_some(id)
                );
                assert_eq!(
                    view.client_location(tx.hash()).unwrap(),
                    (i < stored).then_some(id)
                );
            }
        }
    }
}

fn rollback(
    db: &Database,
    rows: &[J],
    target: Target,
    detached: &[J],
    removed: &[J],
) -> repo::Change {
    let old = db.view().unwrap();
    let committed = db.rollback(target, Default::default()).unwrap();
    let change = committed.change();
    let new_tip = hash(&detached[0]["previous"]);
    assert_eq!(change.old_tip, old.status().tip);
    assert_eq!(change.new_tip, new_tip);
    assert_eq!(change.ancestor, Some(new_tip));
    assert_eq!(change.revision, old.status().revision + 1);
    assert!(change.attached.is_empty() && change.requeue.is_empty() && change.confirm.is_empty());
    let ids = |r: &J| hash(&r["hash"]);
    assert_eq!(
        change.detached,
        detached.iter().rev().map(ids).collect::<Vec<_>>()
    );
    let mut blocks = BTreeSet::new();
    let mut discarded = BTreeSet::new();
    for row in removed {
        blocks.insert(ids(row));
        if let Block::Micro(micro) = block(row) {
            discarded.extend(micro.transactions.iter().map(|tx| tx.hash()));
        }
    }
    assert_eq!(change.removed, blocks.into_iter().collect::<Vec<_>>());
    assert_eq!(change.discarded, discarded.into_iter().collect::<Vec<_>>());
    assert!(old.event(change.revision).unwrap().is_none());
    for row in rows {
        assert!(old.record(ids(row)).unwrap().is_some());
    }
    change.clone()
}

async fn restore(
    handle: &node::Handle,
    db: &Database,
    listener: &http::Handle,
    rows: &[J],
    steps: &[J],
) {
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let mut next = 0;
    for row in rows {
        let mut included = None;
        if let Block::Micro(micro) = block(row) {
            let [tx] = micro.transactions.as_slice() else {
                panic!("one transaction per named block")
            };
            let step = &steps[next];
            next += 1;
            assert_eq!(step["hash"], row["hash"]);
            let id = tx.hash();
            assert_eq!(id, hash(&step["transaction_hash"]));
            let pending = pool
                .push(
                    Arc::new(tx.clone()),
                    ae_mempool::pool::Event::Created,
                    false,
                )
                .unwrap();
            let pushed = within(pending).await.unwrap();
            assert!(
                matches!(pushed.outcome,PushOutcome::Accepted{hash,inserted:true,..} if hash == id)
            );
            assert_eq!(
                db.pool_view().unwrap().location(id).unwrap(),
                Location::Pool
            );
            compare(listener, step, Phase::Pending).await;
            included = Some(step);
        }
        let change = import(handle, db, row).await;
        assert!(change.detached.is_empty() && change.requeue.is_empty());
        within(async {
            while !pool.peek(1, None, None).unwrap().await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        if let Some(step) = included {
            compare(listener, step, Phase::Mined).await;
            if step["label"] == "retarget" {
                compare(listener, &steps[3], Phase::Mined).await;
            }
        }
    }
    assert_eq!(next, 6);
    // The closing key clears the current call tree.
    for i in [3, 5] {
        compare(listener, &steps[i], Phase::Mined).await;
    }
}

pub(super) async fn recovery(lab: &Lab, specification: &Specification, fixture: &J) {
    let rows = fixture["ga_named"]["blocks"].as_array().unwrap();
    let steps = fixture["ga_named"]["steps"].as_array().unwrap();
    let mut changes: Vec<repo::Change> = Vec::new();
    let mut last = None;
    // A height rollback retains its generation's microblocks for clients.
    // A subsequent key rollback removes even the retained transactions.
    for (canonical, stored, target) in [
        (9, 9, Some(Target::Micro(hash(&rows[5]["hash"])))),
        (6, 6, Some(Target::Height(570))),
        (3, 6, Some(Target::Key(hash(&rows[0]["previous"])))),
        (0, 0, None),
        (9, 9, None),
    ] {
        let (prepared, settings) = prepared(lab, Protocol::Ceres, specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        if let Some(status) = last {
            assert_eq!(db.view().unwrap().status(), status);
        }
        for change in &changes {
            assert_eq!(
                db.view().unwrap().event(change.revision).unwrap().as_ref(),
                Some(change)
            );
        }
        check_blocks(&db, rows, canonical, stored);
        if canonical == 9 {
            named::observations(&db, fixture);
        }
        let mut running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let mut http = None;
        let outcome = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            let listener = http.insert(
                within(running.listen_http(http::Config {
                    listen: ([127, 0, 0, 1], 0).into(),
                    groups: ["transaction".into()].into(),
                    timeout: Duration::from_secs(5),
                    ..Default::default()
                }))
                .await
                .unwrap(),
            );
            for step in steps {
                let present = rows[..stored].iter().any(|row| row["hash"] == step["hash"]);
                compare(
                    listener,
                    step,
                    if present {
                        Phase::Mined
                    } else {
                        Phase::Missing
                    },
                )
                .await;
            }
            let expected = if canonical == 0 {
                Box::pin(restore(&handle, &db, listener, rows, steps)).await;
                check_blocks(&db, rows, 9, 9);
                (6 + 6 + 6 + 3) * 12
            } else {
                6 * 12
            };
            within(async {
                while listener.status().completed < expected {
                    let state = listener.status();
                    assert!(state.running && state.failure.is_none(), "{state:?}");
                    listener.changed().await.unwrap();
                }
            })
            .await;
            assert_eq!(listener.status().accepted, expected);
            // Shutdown closes the database writer. Roll back while it is owned.
            if let Some(target) = target {
                let (keep, retain) = match target {
                    Target::Micro(_) => (6, 6),
                    Target::Height(_) => (3, 6),
                    Target::Key(_) => (0, 0),
                };
                changes.push(rollback(
                    &db,
                    &rows[..stored],
                    target,
                    &rows[keep..canonical],
                    &rows[retain..stored],
                ));
                check_blocks(&db, rows, keep, retain);
            }
        })
        .catch_unwind()
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        drop((exit, handle));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
        let state = http.unwrap().status();
        assert!(
            state.joined && !state.running && state.failure.is_none(),
            "{state:?}"
        );
        assert_eq!((state.active, state.cancelled), (0, 0));
        assert_eq!(state.completed, state.accepted);
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        last = Some(db.view().unwrap().status());
        drop(db);
        assert!(weak.upgrade().is_none());
    }
    assert_eq!(changes.len(), 3);
}
