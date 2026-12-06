use super::*;

static FAMILIES: LazyLock<J> = LazyLock::new(|| {
    let packed: J = serde_json::from_str(include_str!(
        "../fixtures/erlang_rosetta_replay_families.json"
    ))
    .unwrap();
    unpack(&packed["root"], packed["values"].as_array().unwrap())
});

fn transactions(row: &J) -> Vec<Arc<Signed>> {
    row["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let signed = Arc::new(Signed::decode(&bytes(&t["signed"])).unwrap());
            assert_eq!(signed.hash(), hash(&t["hash"]));
            signed
        })
        .collect()
}

fn core_output(
    row: &J,
    view: &View,
    profile: &J,
) -> ae_execution::dry_run::Output<ae_trie::MemoryStore, ae_trie::MemoryStore> {
    configured(profile, |base| {
        let mut fate = base.fate.unwrap().with_control(None);
        fate.environment = &view.environment;
        fate.history = view.history.clone();
        let mut execution = ae_execution::transactions::Config::primitives(base.network);
        execution.fate = Some(&fate);
        execution.aevm = view.aevm.as_ref();
        ae_execution::dry_run::setup(
            (*view.trees).clone(),
            &view.context,
            &[],
            &ae_execution::dry_run::Options {
                profile: ae_execution::dry_run::Profile::Replay,
                ..Default::default()
            },
        )
        .unwrap()
        .requests(
            &execution,
            transactions(row)
                .iter()
                .map(|tx| {
                    ae_execution::dry_run::prepare::Input::transaction(tx.transaction().clone())
                })
                .collect(),
            Default::default(),
            Default::default(),
        )
        .unwrap()
    })
}

#[tokio::test]
async fn historical_rosetta_replay_matches_executed_transaction_families_and_reverts() {
    assert_eq!(compare_replay(&FAMILIES).await, (1360, 666));
}

async fn compare_replay(corpus: &'static J) -> (usize, usize) {
    let config = config();
    let (client, owner) = pool(&config);
    let rows = corpus["rows"].as_array().unwrap();
    let mut compared = 0;
    let mut successful = 0;
    for row in rows {
        let before = ae_chain::repository::Roots::of(&Backend::new(row).trees);
        for profile in [&corpus["profile"], &corpus["repeat_profile"]] {
            let held = config
                .reserve(&client, Timeout::After(Duration::from_secs(10)))
                .unwrap()
                .submit_replay(move |_| {
                    Ok((
                        captured(row, profile),
                        Plan {
                            point: Point::Hash(hash(&row["seed"]["hash"])),
                            transactions: transactions(row),
                        },
                    ))
                })
                .unwrap()
                .wait_retained()
                .await
                .unwrap();
            if row["replay"]["kind"] == "ok" {
                let response = held
                    .value
                    .response
                    .as_ref()
                    .unwrap_or_else(|e| panic!("{}: {e:?}", row["input"]));
                assert_eq!(response.status, 200);
                assert_eq!(
                    serde_json::from_slice::<J>(&response.body).unwrap(),
                    row["replay"]["body"],
                    "{}",
                    row["input"]
                );
                successful += 1;
            } else {
                assert_eq!(row["replay"]["kind"], "format_exception");
                assert!(
                    matches!(&held.value.response, Err(pipeline::Error::Worker(e))
                    if e.stage == worker::Stage::Rendering && e.kind == worker::Kind::Operational),
                    "{}: {:?}",
                    row["input"],
                    held.value.response
                );
            }
            let source = &held.value.captured.as_ref().unwrap().source;
            assert_eq!(ae_chain::repository::Roots::of(&source.trees), before);
            let selected = held.value.selected.as_ref().unwrap();
            assert_eq!(ae_chain::repository::Roots::of(&selected.trees), before);
            let weak = Arc::downgrade(selected);
            assert_eq!(client.available().0, 0);
            drop(held);
            assert!(weak.upgrade().is_none());
            assert_eq!(client.available().0, 1);
            compared += 1;
        }
    }
    owner.shutdown().await;
    (compared, successful)
}

#[tokio::test]
async fn historical_replay_preserves_family_rejections_calls_and_state_roots() {
    assert_eq!(compare_state(&FAMILIES).await, 680);
}

async fn compare_state(corpus: &'static J) -> usize {
    let config = config();
    let (client, owner) = pool(&config);
    let mut compared = 0;
    for row in corpus["rows"].as_array().unwrap() {
        let mut source = Backend::new(row);
        let before = ae_chain::repository::Roots::of(&source.trees);
        let root = |value: &J| (!value.is_null()).then(|| hash(value));
        assert_eq!(
            before.names,
            root(&row["state"]["before_name_cache"]),
            "{}",
            row["input"]
        );
        assert_eq!(
            before.oracles,
            root(&row["state"]["before_oracle_cache"]),
            "{}",
            row["input"]
        );
        let view = source.view(hash(&row["seed"]["hash"])).unwrap();
        let core_view = view.clone();
        let selected = Arc::downgrade(&view);
        let inputs = transactions(row)
            .iter()
            .map(|tx| ae_execution::dry_run::prepare::Input::transaction(tx.transaction().clone()))
            .collect();
        // The ordinary dry-run renderer exposes the specific rejection and
        // full call object. Matching a Rosetta formatter failure alone would
        // not distinguish a correct rejection from an unrelated execution bug.
        let ticket = configured(&corpus["profile"], |execution| {
            worker::submit(
                &client,
                config.process.clone(),
                view,
                worker::Request {
                    inputs,
                    funding: vec![],
                    options: ae_execution::dry_run::Options {
                        profile: ae_execution::dry_run::Profile::Replay,
                        tx_events: false,
                        ..Default::default()
                    },
                },
                worker::Parameters {
                    execution,
                    preparation: Default::default(),
                    state: Default::default(),
                    overlays: Default::default(),
                    node_decode: Default::default(),
                    rendering: Default::default(),
                    reporting_floor: None,
                },
                Timeout::After(Duration::from_secs(10)),
            )
            .unwrap()
        });
        let held = ticket.wait_retained().await.unwrap();
        let result = worker::decode_reply(held.value.result.as_ref().unwrap()).unwrap();
        let actual_roots = if row["replay"]["dry_run"].is_null() {
            // The original ordinary renderer has no set-delegates type clause.
            // Its failure cannot establish whether execution was correct.
            assert_eq!(row["input"]["operation"], "delegates");
            assert_eq!(row["input"]["family"], "unilateral");
            assert!(row["input"]["config"]["ga"].is_null());
            assert!(matches!(result, worker::Reply::Failed(ref error)
                if error.stage == worker::Stage::Rendering && error.kind == worker::Kind::Operational));
            let output = core_output(row, &core_view, &corpus["profile"]);
            let expected = row["replay"]["results"].as_array().unwrap();
            assert_eq!(output.results.len(), expected.len());
            for (result, expected) in output.results.iter().zip(expected) {
                match &result.result {
                    Ok(_) => assert_eq!(expected["kind"], "ok"),
                    Err(error) => {
                        assert_eq!(expected["kind"], "rejected");
                        assert_eq!(
                            dry_run::response::reason(error, Default::default()).unwrap(),
                            expected["formatted_reason"],
                            "{}",
                            row["input"]
                        );
                    }
                }
            }
            ae_chain::repository::Roots::of(&output.trees)
        } else {
            let worker::Reply::Done(result) = result else {
                panic!("{}: {result:?}", row["input"])
            };
            let mut expected = row["replay"]["dry_run"].clone();
            for (index, native) in row["replay"]["results"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
            {
                if !native["caught_state"].is_string() {
                    continue;
                }
                // The older native fixture passes builder-owned transaction
                // records directly, retaining cache history that is absent
                // from canonical wire bytes. Compare the independently captured
                // original wire-decoded response, and preserve the older exact
                // semantic caught-state check as well.
                let output = core_output(row, &core_view, &corpus["profile"]);
                let Err(ae_execution::transactions::batch::Failure::Transaction(error)) =
                    &output.results[index].result
                else {
                    panic!("{}", row["input"])
                };
                let ae_execution::transactions::Error::Channel(error) = error.as_ref() else {
                    panic!("{error:?}")
                };
                let ae_execution::channels::Error::Native(
                    ae_execution::channels::NativeFailure::ForceProgressCatch(state),
                ) = error.as_ref()
                else {
                    panic!("{error:?}")
                };
                assert_eq!(*state, bytes(&native["caught_state"]), "{}", row["input"]);
                let wire = FORCE_WIRE["cases"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|wire| wire["input"] == row["input"])
                    .expect("native canonical-wire force-progress case");
                assert_eq!(wire["transactions"], row["transactions"]);
                assert_eq!(wire["caught_state"], native["caught_state"]);
                assert_eq!(
                    dry_run::response::reason(
                        output.results[index].result.as_ref().unwrap_err(),
                        Default::default()
                    )
                    .unwrap(),
                    wire["formatted_reason"]
                );
                expected = wire["dry_run"].clone();
            }
            assert_eq!(result.body, expected, "{}", row["input"]);
            result.roots
        };
        // Traced from the original apply_txs_on_state_trees call made by
        // aec_dry_run itself, including its magic account and rollback state.
        let expected = ae_state::Trees::deserialize_from_binary(
            &bytes(&row["state"]["after_core"]),
            ae_trie::Overlay::new(ae_trie::MemoryStore::default(), Default::default()),
            ae_trie::Overlay::new(ae_trie::MemoryStore::default(), Default::default()),
            Default::default(),
        )
        .unwrap();
        assert_eq!(expected.roots().hash(), hash(&row["state"]["after_hash"]));
        // The native transport serialization rebuilds expiry caches, dropping
        // stale entries. Compare the captured live cache roots independently.
        let mut expected = ae_chain::repository::Roots::of(&expected);
        expected.names = root(&row["state"]["after_name_cache"]);
        expected.oracles = root(&row["state"]["after_oracle_cache"]);
        assert_eq!(actual_roots, expected, "{}", row["input"]);
        assert_eq!(ae_chain::repository::Roots::of(&source.trees), before);
        assert_eq!(client.available().0, 0);
        drop(held);
        drop(core_view);
        assert!(selected.upgrade().is_none());
        assert_eq!(client.available().0, 1);
        compared += 1;
    }
    owner.shutdown().await;
    compared
}

static CHANNELS: LazyLock<J> = LazyLock::new(|| {
    let packed: J = serde_json::from_str(include_str!(
        "../fixtures/erlang_rosetta_replay_channels.json"
    ))
    .unwrap();
    unpack(&packed["root"], packed["values"].as_array().unwrap())
});

#[tokio::test]
async fn unilateral_channel_replay_matches_proofs_force_progress_and_nested_authorization() {
    assert_eq!(compare_replay(&CHANNELS).await, (3584, 1684));
}

#[tokio::test]
async fn unilateral_channel_replay_preserves_failures_vm_receipts_and_ordered_state_changes() {
    assert_eq!(compare_state(&CHANNELS).await, 1792);
}

static FORCE_WIRE: LazyLock<J> = LazyLock::new(|| {
    let packed: J = serde_json::from_str(include_str!(
        "../fixtures/erlang_force_progress_wire_diagnostics.json"
    ))
    .unwrap();
    unpack(&packed["root"], packed["values"].as_array().unwrap())
});
