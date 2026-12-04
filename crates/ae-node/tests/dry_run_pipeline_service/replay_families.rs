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

#[tokio::test]
async fn historical_rosetta_replay_matches_executed_transaction_families_and_reverts() {
    let config = config();
    let (client, owner) = pool(&config);
    let rows = FAMILIES["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 680);
    let mut compared = 0;
    let mut successful = 0;
    for row in rows {
        let before = ae_chain::repository::Roots::of(&Backend::new(row).trees);
        for profile in [&FAMILIES["profile"], &FAMILIES["repeat_profile"]] {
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
    assert_eq!(compared, 1360);
    assert_eq!(successful, 666);
    owner.shutdown().await;
}

#[tokio::test]
async fn historical_replay_preserves_family_rejections_calls_and_state_roots() {
    let config = config();
    let (client, owner) = pool(&config);
    let mut compared = 0;
    for row in FAMILIES["rows"].as_array().unwrap() {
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
        let selected = Arc::downgrade(&view);
        let inputs = transactions(row)
            .iter()
            .map(|tx| ae_execution::dry_run::prepare::Input::transaction(tx.transaction().clone()))
            .collect();
        // The ordinary dry-run renderer exposes the specific rejection and
        // full call object. Matching a Rosetta formatter failure alone would
        // not distinguish a correct rejection from an unrelated execution bug.
        let ticket = configured(&FAMILIES["profile"], |execution| {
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
        let worker::Reply::Done(result) = result else {
            panic!("{}: {result:?}", row["input"])
        };
        assert_eq!(result.body, row["replay"]["dry_run"], "{}", row["input"]);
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
        assert_eq!(result.roots, expected, "{}", row["input"]);
        assert_eq!(ae_chain::repository::Roots::of(&source.trees), before);
        assert_eq!(client.available().0, 0);
        drop(held);
        assert!(selected.upgrade().is_none());
        assert_eq!(client.available().0, 1);
        compared += 1;
    }
    assert_eq!(compared, 680);
    owner.shutdown().await;
}
