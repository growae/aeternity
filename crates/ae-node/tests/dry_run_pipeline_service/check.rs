use super::*;
use ae_mempool::pool::{Location, Signed};
use std::sync::LazyLock;
#[path = "../common/pool_check.rs"]
mod fixture;
static CHECK: LazyLock<J> = LazyLock::new(|| {
    let mut value = fixture::corpus();
    for row in value["core"].as_array_mut().unwrap() {
        row["raw"] = "7b7d".into();
        row["query"] = serde_json::json!({"query":""});
        row["module"] = "oas_endpoints".into();
        row["operation"] = "DryRunTxs".into();
    }
    value
});
struct Checked(Backend<'static>);
impl dry_run::Source for Checked {
    type Error = &'static str;
    fn top_height(&mut self) -> Result<Option<u64>, Self::Error> {
        self.0.top_height()
    }
    fn protocol(&mut self, height: u64) -> Result<ae_protocol::Protocol, Self::Error> {
        self.0.protocol(height)
    }
    fn top_hash(&mut self) -> Result<Option<Hash256>, Self::Error> {
        self.0.top_hash()
    }
    fn transaction(
        &mut self,
        hash: Hash256,
    ) -> Result<dry_run::Location, dry_run::LookupError<Self::Error>> {
        self.0.transaction(hash)
    }
}
impl pipeline::Source for Checked {
    type Accounts = ae_trie::MemoryStore;
    type Cache = ae_trie::MemoryStore;
    type SelectionError = &'static str;
    fn select(
        &mut self,
        hash: Hash256,
    ) -> Result<Arc<View>, ae_chain::dry_run::Error<Self::SelectionError>> {
        self.0.view(hash)
    }
}
impl pipeline::check::PoolSource for Checked {
    fn pool_transaction(
        &mut self,
        h: Hash256,
    ) -> Result<Option<(Location, Arc<Signed>)>, Self::Error> {
        assert_eq!(h, hash(&self.0.row["seed"]["tx_hash"]));
        let tx = Arc::new(Signed::decode(&bytes(&self.0.row["seed"]["signed"])).unwrap());
        Ok(match self.0.row["input"]["location"].as_str().unwrap() {
            "pool" => Some((Location::Pool, tx)),
            "included" => Some((Location::Block(Hash256([7; 32])), tx)),
            "missing" => None,
            _ => unreachable!(),
        })
    }
}
fn capture_check(source: Checked, row: &J, profile: &J) -> pipeline::Captured<Checked> {
    configured(profile, |base| {
        let order = otp_order::profile(profile);
        pipeline::Captured::new(
            source,
            worker::Parameters {
                execution: base,
                preparation: Default::default(),
                state: Default::default(),
                overlays: Default::default(),
                node_decode: Default::default(),
                rendering: Default::default(),
                reporting_floor: None,
            },
            dry_run::Config {
                profile: Profile::Internal,
                gas_limit: &Default::default(),
                existing_keys: &BTreeSet::new(),
                order: &order,
                state: Default::default(),
                limits: Default::default(),
            },
            Default::default(),
        )
        .with_configuration(policy::settings(row))
    })
}
#[tokio::test]
async fn admitted_pool_check_matches_native_history_and_ignores_estimation_policies() {
    let c = config();
    let (client, owner) = pool(&c);
    let rows = CHECK["core"].as_array().unwrap();
    let mut comparisons = 0;
    for row in rows
        .iter()
        .filter(|r| r["input"]["parameter"] == "valid" && r["input"]["failure"] == "none")
    {
        for profile in [&FIXTURE["profile"], &FIXTURE["repeat_profile"]] {
            let ticket = c
                .reserve(&client, Timeout::After(Duration::from_secs(10)))
                .unwrap()
                .submit_check(hash(&row["seed"]["tx_hash"]), move |_| {
                    Ok(capture_check(Checked(Backend::new(row)), row, profile)
                        .with_gas_limit(|| panic!("pool checks do not read the public gas cap"))
                        .with_store_read_metering(|| {
                            panic!("includability must not read forward metering policy")
                        })
                        .with_reporting_floor(|| {
                            panic!("pool checks do not report estimated gas prices")
                        }))
                })
                .unwrap();
            let held = ticket.wait_retained().await.unwrap();
            let response = held
                .value
                .response
                .as_ref()
                .unwrap_or_else(|e| panic!("{}: {e:?}", row["input"]));
            assert_eq!(
                response.status,
                row["response"]["code"].as_u64().unwrap() as u16,
                "{}",
                row["input"]
            );
            assert_eq!(
                serde_json::from_slice::<J>(&response.body).unwrap(),
                row["response"]["body"],
                "{}",
                row["input"]
            );
            assert!(held.value.captured.is_some());
            comparisons += 1;
        }
    }
    assert_eq!(comparisons, 138);
    owner.shutdown().await;
}
