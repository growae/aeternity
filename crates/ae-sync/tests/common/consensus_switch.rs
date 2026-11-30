use ae_chain::{
    block::Block,
    interchange,
    repository::{Identity, ledger},
};
use ae_codec::headers::Header;
use ae_protocol::{Activation, ConsensusAlgorithm, NetworkProfile, Protocol};
use ae_state::{Trees, genesis};
use ae_storage::Database;
use ae_types::Hash256;
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temporary(PathBuf);
impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
pub struct Fixture {
    pub db: Arc<Database>,
    pub identity: Identity,
    pub network: NetworkProfile,
    pub blocks: Vec<Block>,
    pub rows: Vec<Value>,
    pub switch: u64,
    pub manifest: interchange::Manifest,
    _directory: Temporary,
}
impl Fixture {
    pub fn new(index: usize) -> Self {
        let native: Value = serde_json::from_str(include_str!(
            "../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
        ))
        .unwrap();
        let row = &native["cases"][index];
        let bytes = |v: &Value| hex::decode(v.as_str().unwrap()).unwrap();
        let switch = row["switch_height"].as_u64().unwrap();
        let network = NetworkProfile::custom(
            row["network"].as_str().unwrap().as_bytes().to_vec(),
            vec![Activation {
                height: 0,
                protocol: Protocol::Roma,
            }],
        )
        .unwrap();
        let manifest =
            interchange::Manifest::decode(&bytes(&row["manifest"]), Default::default()).unwrap();
        let blocks: Vec<_> = row["chunks"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .flat_map(|(i, c)| {
                interchange::decode_chunk(
                    &bytes(c),
                    i as u64,
                    &manifest.chunks[i],
                    &Default::default(),
                    Default::default(),
                )
                .unwrap()
            })
            .collect();
        let identity = Identity::new(&network, manifest.genesis, Hash256([77; 32]))
            .with_consensus_schedule(vec![
                (0.into(), ConsensusAlgorithm::Cuckoo),
                (switch.into(), ConsensusAlgorithm::OnDemand),
            ])
            .unwrap();
        let directory = Temporary(std::env::temp_dir().join(format!(
            "ae-live-consensus-switch-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )));
        let db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
        let Header::Key(header) = genesis::header(genesis::Network::Uat).unwrap() else {
            panic!()
        };
        let trees = Trees {
            accounts: genesis::state(genesis::Network::Uat).unwrap().0,
            contracts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        db.commit(
            ledger::bootstrap(
                &db.view().unwrap(),
                &network,
                &header,
                &trees,
                Default::default(),
            )
            .unwrap(),
        )
        .unwrap();
        Self {
            db,
            identity,
            network,
            blocks,
            rows: row["blocks"].as_array().unwrap().clone(),
            switch,
            manifest,
            _directory: directory,
        }
    }
    pub fn importer(&self) -> ae_sync::chain::Importer {
        ae_sync::chain::Importer::new(
            self.db.clone(),
            super::ledger_fixtures::execution(&self.network),
            super::ledger_fixtures::rules(self.identity.genesis),
            Default::default(),
        )
        .unwrap()
    }
}
