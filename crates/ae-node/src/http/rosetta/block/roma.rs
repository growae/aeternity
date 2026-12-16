use super::*;
use crate::{
    bootstrap::configured,
    configuration::{
        Configuration,
        resolution::{Context as Resolution, Directories},
    },
    http::dry_run::service::{Bound, Config, Owner},
    runtime::Prepared,
};
use ae_chain::{block::Block as Wire, repository::ledger};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[path = "../../../../tests/common/fork_presets.rs"]
mod fork_presets;

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn prepare_offline(dir: &Path) -> Prepared {
    let data = dir.to_str().unwrap().to_owned();
    let ctx = Resolution::new(Directories {
        home: data.clone(),
        data: data.clone(),
        log: data,
    })
    .unwrap();
    let config = Configuration::empty();
    let empty = ae_state::Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let profile = crate::test_execution_profile::specification(
        &serde_json::from_str(include_str!(
            "../../../../../ae-storage/tests/fixtures/mainnet_checkpoint_vm_profile.json"
        ))
        .unwrap(),
    );
    let opened = configured::Prepared::load(
        &config.resolve(&ctx).unwrap(),
        Some(b"ae_mainnet"),
        dir,
        &empty,
        &profile,
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open(dir.join("db"), Default::default())
    .unwrap();
    Prepared::new(opened, Default::default()).unwrap()
}
fn commit(prepared: &Prepared, block: &Wire) {
    let open = prepared.configured();
    let db = open.chain().database();
    let mut rules = prepared.pow().unwrap().rules().clone();
    rules.admission.now_ms = ae_consensus::headers::timestamp(&block.header()) + 1;
    let limits = ledger::Limits {
        history: 512,
        ancestry: 1024,
        siblings: 16,
        commit_bytes: 16 << 20,
        ..Default::default()
    };
    let view = db.view().unwrap();
    assert_eq!(
        view.status().tip,
        Some(Hash256(block.header().common().previous_hash))
    );
    let update = open
        .execution()
        .execution()
        .with_config(|base| ledger::prepare(&view, block, base, &rules, limits))
        .unwrap();
    let committed = db.commit(update).unwrap();
    assert_eq!(committed.change().new_tip, block.hash().unwrap());
}
// Use only the serialized blocks. Each predecessor tree comes from executing
// the full prefix, including rewards, expiries, contract calls and channels.
fn replay(prepared: &Prepared) -> Wire {
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("../ae-storage/tests/fixtures");
    for segment in [
        "erlang_mainnet_rewards",
        "erlang_mainnet_naming",
        "erlang_mainnet_channel_prefix",
        "mainnet_checkpoint_continuation",
        "mainnet_checkpoint_aevm",
        "mainnet_checkpoint_oracles",
        "mainnet_checkpoint_4714",
        "mainnet_checkpoint_5214",
        "mainnet_checkpoint_5714",
        "mainnet_checkpoint_6114",
        "mainnet_checkpoint_6614",
        "mainnet_checkpoint_6998",
        "mainnet_checkpoint_7013",
        "mainnet_checkpoint_7029",
    ] {
        let bytes = std::fs::read(base.join(format!("{segment}.json"))).unwrap();
        let data: Value = serde_json::from_slice(&bytes).unwrap();
        for row in data["rows"].as_array().unwrap() {
            let raw = hex::decode(row["block"].as_str().unwrap()).unwrap();
            let block = Wire::decode(&raw, Default::default()).unwrap();
            let hash = block.hash().unwrap();
            assert_eq!(hex::encode(hash.0), row["hash"]);
            if block.header().common().height == 0 {
                assert_eq!(prepared.configured().chain().identity().genesis, hash);
            } else if block.header().common().height == 7020 {
                assert!(matches!(block, Wire::Key(_)));
                return block;
            } else {
                commit(prepared, &block);
            }
        }
    }
    panic!("missing closing key")
}
async fn query(prepared: &Prepared, selector: Value) -> Receipt {
    let worker = std::env::var_os("AE_TEST_DRY_RUN_WORKER").unwrap();
    let config = Config::new(worker.into(), std::env::temp_dir());
    let owner = Owner::start(Arc::new(Bound::capture(prepared)), config).unwrap();
    let service = owner.service();
    let reservation = service.reserve(Duration::from_secs(60)).unwrap();
    let direct = Arc::new(AtomicBool::new(true));
    let input = json!({"network_identifier":{"blockchain":"aeternity","network":"ae_mainnet"},"block_identifier":selector});
    let receipt = service
        .submit_block(reservation, input, Default::default(), direct.clone())
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    owner.into_worker().shutdown().await;
    assert!(!direct.load(Ordering::Acquire));
    assert!(
        receipt.value.response.is_ok(),
        "{:?}",
        receipt.value.response
    );
    assert_eq!(receipt.value.repositories.len(), 7);
    receipt
}
fn verify(mut receipt: Receipt, closed: bool) {
    let usage = receipt.value.usage.unwrap();
    let response = response(&mut receipt);
    assert_eq!(response.status, 200, "{usage:?}");
    let (len, digest) = if closed {
        (
            1_560_300,
            "16bf84460322849c9f4a646f06653ad7d16b8be032b59a3f8a936e307aff8bcc",
        )
    } else {
        (
            1_559_998,
            "670b803c3fe60f21834c742a389acbbe889781566a9c1818288293ec9adb2274",
        )
    };
    let mut body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["block"]["block_identifier"]["index"], 7019);
    assert_eq!(body["block"]["parent_block_identifier"]["index"], 7018);
    let txs = body["block"]["transactions"].as_array_mut().unwrap();
    assert_eq!(txs.len(), 2006 + usize::from(closed));
    assert_eq!(usage.rendering.operations, 6018 + usize::from(closed));
    if closed {
        let reward = txs.remove(0);
        assert_eq!(reward["operations"][0]["type"], "Chain.reward");
        assert_eq!(
            reward["operations"][0]["amount"]["value"],
            "470000000000000000000"
        );
    }
    // aeapi:format_txs over seven captured predecessor account projections.
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&serde_json::to_vec(txs).unwrap()).0),
        "88ea144b02ac5880b50c95b3dd0286ced312907047105a29322db295b69340cc"
    );
    assert_eq!(response.body.len(), len);
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(&response.body).0),
        digest
    );
}
#[tokio::test]
#[ignore = "requires AE_TEST_DRY_RUN_WORKER pointing to the matching ae-dry-run-worker build"]
async fn roma_block_7019_replays_the_complete_prefix_before_and_after_reward() {
    let path = std::env::temp_dir().join(format!("ae-rosetta-7019-{}", std::process::id()));
    std::fs::create_dir(&path).unwrap();
    let dir = Temp(path);
    fork_presets::write(&dir.0, b"ae_mainnet");
    std::fs::create_dir(dir.0.join("aecore/.genesis")).unwrap();
    std::fs::write(
        dir.0.join("aecore/.genesis/accounts.json"),
        include_bytes!("../../../../../ae-state/data/mainnet_accounts.json"),
    )
    .unwrap();
    let prepared = prepare_offline(&dir.0);
    let closing = replay(&prepared);
    let open = query(&prepared, json!({"index":7019})).await;
    commit(&prepared, &closing);
    // Holding the first receipt must not make it observe a later canonical tip.
    let old = open
        .value
        .captured
        .as_ref()
        .unwrap()
        .source
        .snapshot()
        .repository();
    assert_eq!(
        old.status().tip,
        Some(Hash256(closing.header().common().previous_hash))
    );
    assert!(old.canonical_key(7020).unwrap().is_none());
    verify(open, false);
    drop(prepared);

    let reopened = prepare_offline(&dir.0);
    let view = reopened.configured().chain().database().view().unwrap();
    let status = view.status();
    assert_eq!(status.tip, Some(closing.hash().unwrap()));
    let id = api::encode(
        ApiType::KeyBlockHash,
        &closing.header().common().previous_key_hash,
    );
    verify(query(&reopened, json!({"hash":id})).await, true);
    assert_eq!(
        reopened
            .configured()
            .chain()
            .database()
            .view()
            .unwrap()
            .status(),
        status
    );
}
