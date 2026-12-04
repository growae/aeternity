use super::*;
use ae_mempool::pool::Signed;
use pipeline::replay::{Plan, Point};
use std::sync::LazyLock;

static CORPORA: LazyLock<Vec<J>> = LazyLock::new(|| {
    [
        include_str!("../fixtures/erlang_rosetta_replay_execution.json"),
        include_str!("../fixtures/erlang_rosetta_replay_cold.json"),
    ]
    .into_iter()
    .map(|raw| {
        let mut value: J = serde_json::from_str(raw).unwrap();
        for row in value["rows"].as_array_mut().unwrap() {
            row["raw"] = "7b7d".into();
            row["query"] = serde_json::json!({"query":""});
            row["module"] = "oas_endpoints".into();
            row["operation"] = "DryRunTxs".into();
        }
        value
    })
    .collect()
});
impl pipeline::replay::Source for Backend<'static> {
    fn select_replay(
        &mut self,
        point: Point,
    ) -> Result<Arc<View>, ae_chain::dry_run::Error<Self::SelectionError>> {
        let Point::Hash(hash) = point else {
            panic!("this fixture selects a key block")
        };
        self.view(hash)
    }
}
fn captured(row: &'static J, profile: &J) -> pipeline::Captured<Backend<'static>> {
    captured_with_limits(row, profile, Default::default(), Default::default())
}
fn captured_with_limits(
    row: &'static J,
    profile: &J,
    preparation: ae_execution::dry_run::prepare::Limits,
    rendering: dry_run::response::Limits,
) -> pipeline::Captured<Backend<'static>> {
    let source = Backend::new(row);
    captured_source(source, row, profile, preparation, rendering)
}
fn captured_source<S>(
    source: S,
    row: &'static J,
    profile: &J,
    preparation: ae_execution::dry_run::prepare::Limits,
    rendering: dry_run::response::Limits,
) -> pipeline::Captured<S> {
    let settings = policy::settings(row);
    configured(profile, |base| {
        let order = otp_order::profile(profile);
        pipeline::Captured::new(
            source,
            worker::Parameters {
                execution: base,
                preparation,
                state: Default::default(),
                overlays: Default::default(),
                node_decode: Default::default(),
                rendering,
                reporting_floor: None,
            },
            dry_run::Config {
                profile: Profile::Public,
                gas_limit: &0.into(),
                existing_keys: &BTreeSet::new(),
                order: &order,
                state: Default::default(),
                limits: Default::default(),
            },
            ae_execution::dry_run::Options {
                // Deliberately hostile estimate defaults: the typed replay path
                // must set Replay and events, retaining the actual block protocol.
                profile: ae_execution::dry_run::Profile::Public,
                store_read_gas_metering: true,
                tx_events: false,
                ..Default::default()
            },
        )
        .with_configuration(settings.clone())
        .with_timeout_policy(move |p| {
            assert_eq!(p, ae_execution::dry_run::Profile::Replay);
            settings.timeout(p)
        })
        .with_gas_limit(|| panic!("replay does not read the public gas cap"))
        .with_store_read_metering(|| panic!("replay does not read forward metering policy"))
        .with_reporting_floor(|| panic!("replay does not report estimated gas prices"))
    })
}

#[path = "replay_batch.rs"]
mod batch;
#[path = "replay_families.rs"]
mod families;
pub(super) fn spend() -> (&'static J, &'static J) {
    let corpus = &CORPORA[0];
    (
        corpus["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["input"]["protocol"] == 6 && r["input"]["case_name"] == "spend")
            .unwrap(),
        &corpus["profile"],
    )
}

#[tokio::test]
async fn replay_bounds_signed_preparation_and_rendering_and_releases_response_credits() {
    let (row, profile) = spend();
    let c = config();
    let (client, owner) = pool(&c);
    for mode in [
        "requests", "results", "encoded", "work", "layers", "events", "json",
    ] {
        let mut preparation = ae_execution::dry_run::prepare::Limits::default();
        let mut rendering = dry_run::response::Limits::default();
        match mode {
            "requests" => preparation.requests = 0,
            "results" => rendering.results = 0,
            "encoded" => preparation.encoded_bytes = 1,
            "work" => preparation.work_bytes = 1,
            "layers" => preparation.transaction.max_layers = 0,
            "events" => rendering.events = 0,
            "json" => rendering.json_bytes = 0,
            _ => unreachable!(),
        }
        let held = c
            .reserve(&client, Timeout::After(Duration::from_secs(10)))
            .unwrap()
            .submit_replay(move |_| {
                let mut tx = Signed::decode(&bytes(&row["transactions"][0]["signed"])).unwrap();
                if mode == "layers" {
                    tx = Signed::new(
                        tx.transaction().clone().wrap(
                            ae_tx::Wrapper::PayingFor(ae_tx::PayingFor {
                                payer: ae_types::AccountPublicKey([3; 32]),
                                nonce: 1.into(),
                                fee: 1.into(),
                            }),
                            tx.signatures().to_vec(),
                        ),
                        vec![],
                    );
                }
                Ok((
                    captured_with_limits(row, profile, preparation, rendering),
                    Plan {
                        point: Point::Hash(hash(&row["seed"]["hash"])),
                        transactions: vec![Arc::new(tx)],
                    },
                ))
            })
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        if matches!(mode, "events" | "json") {
            assert!(
                matches!(&held.value.response, Err(pipeline::Error::Worker(e))
                if e.stage == worker::Stage::Rendering && e.kind == worker::Kind::Capacity),
                "{mode}: {:?}",
                held.value.response
            );
        } else {
            assert!(
                matches!(&held.value.response, Err(pipeline::Error::Capacity)),
                "{mode}: {:?}",
                held.value.response
            );
            assert!(held.value.selected.is_none());
            assert!(
                held.value
                    .captured
                    .as_ref()
                    .unwrap()
                    .source
                    .trace
                    .is_empty()
            );
        }
        assert_eq!(client.available().0, 0);
        drop(held);
        assert_eq!(client.available().0, 1);
    }
    owner.shutdown().await;
}
#[tokio::test]
async fn historical_replay_matches_original_spend_fate_sequences_and_preserves_source_and_credits()
{
    let config = config();
    let (client, owner) = pool(&config);
    let mut compared = 0;
    let mut gas_tight = 0;
    for corpus in CORPORA.iter() {
        for row in corpus["rows"].as_array().unwrap() {
            let before = Backend::new(row).trees.roots();
            if row["input"]["protocol"] == 6
                && row["input"]["case_name"] == "call_low"
                && row["replay"]["results"][0]["return_type"] == "ok"
                && row["estimate"]["results"][0]["return_type"] == "error"
            {
                gas_tight += 1;
            }
            for profile in [&corpus["profile"], &corpus["repeat_profile"]] {
                let ticket = config
                    .reserve(&client, Timeout::After(Duration::from_secs(10)))
                    .unwrap()
                    .submit_replay(move |_| {
                        let transactions = row["transactions"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|t| {
                                let tx = Arc::new(Signed::decode(&bytes(&t["signed"])).unwrap());
                                assert_eq!(tx.hash(), hash(&t["hash"]));
                                tx
                            })
                            .collect();
                        Ok((
                            captured(row, profile),
                            Plan {
                                point: Point::Hash(hash(&row["seed"]["hash"])),
                                transactions,
                            },
                        ))
                    })
                    .unwrap();
                let held = ticket.wait_retained().await.unwrap();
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
                } else {
                    assert_eq!(row["replay"]["kind"], "format_exception");
                    assert!(
                        matches!(&held.value.response,Err(pipeline::Error::Worker(e))if e.stage==worker::Stage::Rendering&&e.kind==worker::Kind::Operational),
                        "{}: {:?}",
                        row["input"],
                        held.value.response
                    );
                }
                assert_eq!(
                    held.value.captured.as_ref().unwrap().source.trees.roots(),
                    before
                );
                let selected = held.value.selected.as_ref().unwrap();
                assert_eq!(selected.trees.roots(), before);
                let weak = Arc::downgrade(selected);
                assert_eq!(client.available().0, 0);
                drop(held);
                assert!(weak.upgrade().is_none());
                assert_eq!(client.available().0, 1);
                compared += 1;
            }
        }
    }
    assert_eq!(compared, 256);
    assert_eq!(gas_tight, 1);
    owner.shutdown().await;
}
