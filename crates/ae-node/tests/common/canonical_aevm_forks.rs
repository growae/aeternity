// Exact original blocks across configured historical forks on small on-demand chains.
// Synthetic funding/schedule and explicit ABI hash adapter; no public PoW claim.
use ae_codec::api::{self, ApiType};
use ae_node::{
    bootstrap::configured,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    },
    pow as root, runtime as node,
};
use ae_state::Trees;
use ae_sync::{
    chain::pow::generator,
    keys,
    runtime::{connection, workers},
};
use ae_types::{AccountPublicKey, Hash256};
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
#[path = "canonical_auctions.rs"]
mod auctions;
#[path = "canonical_fate_gas.rs"]
mod fate_gas;
#[path = "fork_presets.rs"]
mod fork_presets;
#[path = "canonical_ga_aevm.rs"]
mod ga_aevm;
#[path = "canonical_ga_channel.rs"]
mod ga_channel;
#[path = "canonical_ga_client.rs"]
mod ga_client;
#[path = "canonical_ga_create.rs"]
mod ga_create;
#[path = "canonical_ga_forks.rs"]
mod ga_forks;
#[path = "canonical_ga_nested.rs"]
mod ga_nested;
#[path = "canonical_ga_oracles.rs"]
mod ga_oracles;
#[path = "canonical_ga_reorg.rs"]
mod ga_reorg;
#[path = "canonical_ga_switch.rs"]
pub mod ga_switch;
#[path = "canonical_ga.rs"]
mod generalized;
#[path = "http_get.rs"]
mod http_get;
#[path = "canonical_lima_rollback.rs"]
mod lima_rollback;
#[path = "canonical_minerva_rollback.rs"]
mod minerva_rollback;
#[path = "canonical_mutable.rs"]
pub mod mutable;
#[path = "canonical_names.rs"]
mod naming;
#[path = "execution_profile.rs"]
mod profile;
#[path = "canonical_restart.rs"]
mod restart_child;
#[path = "canonical_shared_maps.rs"]
mod shared_maps;
#[path = "canonical_two_ga.rs"]
mod two_ga;
use ae_chain::{
    block::Block,
    publication::{Effect, Origin, Propagation},
    repository::{self as repo, Roots},
};
use ae_execution::transactions;
use ae_mempool::pool::{Location, PushOutcome};
use ae_protocol::Protocol;
use ae_state::calls::{ReturnType, call_id};
use ae_trie::{NodeReader, Overlay, OverlayLimits, Trie, Value as Leaf};
use ae_tx::{CanonicalTransaction, SignedTransaction, Transaction, TransactionKind};
use ae_types::Unsigned;
use futures_util::FutureExt;
use num_bigint::{BigInt, Sign};
use serde_json::Value as J;
use std::panic::AssertUnwindSafe;
fn bytes(value: &J) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &J) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn number(value: &J) -> Unsigned {
    Unsigned::from_decimal(value.to_string().trim_matches('"')).unwrap()
}
fn block(row: &J) -> Block {
    let raw = bytes(&row["block"]);
    let block = Block::decode(&raw, Default::default()).unwrap();
    assert_eq!(block.encode().unwrap(), raw);
    assert_eq!(block.hash().unwrap(), hash(&row["hash"]));
    assert_eq!(block.header().encode().unwrap(), bytes(&row["header"]));
    assert_eq!(
        block.header().common().height,
        row["height"].as_u64().unwrap()
    );
    assert_eq!(
        row["kind"],
        if matches!(block, Block::Key(_)) {
            "key"
        } else {
            "micro"
        }
    );
    block
}
fn pairs(raw: &J) -> Vec<(Vec<u8>, Vec<u8>)> {
    let values: Vec<_> = raw
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (bytes(&row["key"]), bytes(&row["value"])))
        .collect();
    assert!(values.windows(2).all(|pair| pair[0].0 < pair[1].0));
    values
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut values: Vec<_> = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<u8> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Leaf::Bytes(value) = value else {
                panic!("raw leaf")
            };
            (key, value)
        })
        .collect();
    values.sort_by(|a, b| a.0.cmp(&b.0));
    values
}
fn collections<S: NodeReader>(trees: &Trees<S, S>) -> [(&'static str, &Trie<S>); 8] {
    [
        ("accounts", trees.accounts.tree()),
        ("calls", trees.calls.tree()),
        ("channels", trees.channels.tree()),
        ("contracts", trees.contracts.tree()),
        ("names", trees.names.tree()),
        ("oracles", trees.oracles.tree()),
        ("name_expiry", trees.names.cache()),
        ("oracle_expiry", trees.oracles.cache()),
    ]
}
fn receipts<S: NodeReader>(trees: &Trees<S, S>, row: &J) {
    let Block::Micro(micro) = block(row) else {
        assert!(row["receipts"].as_array().unwrap().is_empty());
        return;
    };
    let expected = row["receipts"].as_array().unwrap();
    let contract_transactions: Vec<_> = micro
        .transactions
        .iter()
        .filter(|tx| {
            tx.transaction().layers().is_empty()
                && matches!(
                    tx.transaction().leaf().kind(),
                    TransactionKind::ContractCreate | TransactionKind::ContractCall
                )
        })
        .collect();
    assert_eq!(contract_transactions.len(), expected.len());
    if let Some(observations) = row.get("transaction_observations") {
        let observations = observations.as_array().unwrap();
        assert_eq!(micro.transactions.len(), observations.len());
        for (tx, expected) in micro.transactions.iter().zip(observations) {
            assert_eq!(tx.encode(), bytes(&expected["signed"]));
            assert_eq!(tx.transaction().encode(), bytes(&expected["unsigned"]));
            assert_eq!(tx.hash(), hash(&expected["transaction_hash"]));
        }
    } else {
        assert_eq!(micro.transactions.len(), expected.len());
    }
    for (transaction, expected) in contract_transactions.into_iter().zip(expected) {
        assert_eq!(transaction.encode(), bytes(&expected["signed"]));
        assert_eq!(transaction.hash(), hash(&expected["transaction_hash"]));
        assert_eq!(
            transaction.transaction().encode(),
            bytes(&expected["unsigned"])
        );
        let public = &expected["public"];
        let contract: [u8; 32] = api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap();
        let caller: [u8; 32] = api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap();
        let target = expected
            .get("call_target")
            .map(hash)
            .map(|v| v.0)
            .unwrap_or(contract);
        let id = call_id(caller, &number(&public["caller_nonce"]), target);
        let call = trees.calls.lookup(&target, id.0).unwrap().unwrap();
        assert_eq!(call.target(), target);
        if target != contract {
            assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
            assert_eq!(call.call_target.as_deref(), Some(target.as_slice()));
        } else {
            assert!(call.call_target.is_none());
        }
        assert_eq!(call.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(call.caller.value, caller);
        assert_eq!(call.contract, contract);
        assert_eq!(call.nonce, number(&public["caller_nonce"]));
        assert_eq!(call.height, number(&public["height"]));
        assert_eq!(call.gas_used, number(&public["gas_used"]));
        assert_eq!(call.gas_price, number(&public["gas_price"]));
        assert_eq!(call.return_type, ReturnType::Ok);
        assert_eq!(call.gas_used, number(&expected["gas_used"]));
        assert_eq!(call.gas_price, number(&expected["gas_price"]));
        assert_eq!(call.return_value, bytes(&expected["return_value"]));
        assert_eq!(
            call.return_value,
            api::decode_as(
                ApiType::ContractBytearray,
                public["return_value"].as_str().unwrap()
            )
            .unwrap()
        );
        let logs = public["log"].as_array().unwrap();
        assert_eq!(call.log.len(), logs.len());
        for (actual, expected) in call.log.iter().zip(logs) {
            assert_eq!(
                actual.address,
                api::decode_as(
                    ApiType::ContractPubkey,
                    expected["address"].as_str().unwrap()
                )
                .unwrap()
            );
            assert_eq!(
                actual.data,
                api::decode_as(
                    ApiType::ContractBytearray,
                    expected["data"].as_str().unwrap()
                )
                .unwrap()
            );
            let topics = expected["topics"].as_array().unwrap();
            assert_eq!(actual.topics.len(), topics.len());
            for (actual, expected) in actual.topics.iter().zip(topics) {
                let number = number(expected);
                let mut word = [0; 32];
                let raw = number.as_bytes();
                assert!(raw.len() <= 32);
                word[32 - raw.len()..].copy_from_slice(raw);
                assert_eq!(actual, &word);
            }
        }
        verify_contract(trees, contract, &expected["contract"]);
    }
}
fn verify_contract<S: NodeReader>(trees: &Trees<S, S>, contract: [u8; 32], expected: &J) {
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(contract, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&expected["encoded"])
    );
    assert_eq!(code, bytes(&expected["code"]));
    assert_eq!(
        u64::from(loaded.contract.version.vm),
        expected["vm_version"].as_u64().unwrap()
    );
    assert_eq!(
        u64::from(loaded.contract.version.abi),
        expected["abi_version"].as_u64().unwrap()
    );
    assert_eq!(
        loaded
            .store
            .unwrap()
            .contents()
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>(),
        pairs(&expected["store"])
    );
}

fn snapshot<S: NodeReader>(trees: &Trees<S, S>, expected: &J) {
    assert_eq!(trees.roots().hash(), hash(&expected["root"]));
    let roots: Vec<_> = Roots::of(trees)
        .array()
        .into_iter()
        .map(|h| h.map(|h| hex::encode(h.0)).unwrap_or_default())
        .collect();
    assert_eq!(json!(roots), expected["roots"]);
    for (name, tree) in collections(trees) {
        assert_eq!(
            entries(tree),
            pairs(&expected["collections"][name]),
            "{name}"
        );
    }
}
fn verify(db: &ae_storage::Database, row: &J) {
    verify_record(db, row);
    let view = db.view().unwrap();
    let id = hash(&row["hash"]);
    assert!(view.is_canonical(id).unwrap());
    if let Block::Micro(micro) = block(row) {
        for tx in &micro.transactions {
            assert_eq!(view.location(tx.hash()).unwrap(), Some(id));
            assert_eq!(
                db.pool_view().unwrap().location(tx.hash()).unwrap(),
                Location::Block(id)
            );
        }
    }
}
fn verify_record(db: &ae_storage::Database, row: &J) {
    let view = db.view().unwrap();
    let id = hash(&row["hash"]);
    let actual = view.require_block(id).unwrap();
    assert_eq!(actual.encode().unwrap(), bytes(&row["block"]));
    let record = view.require_record(id).unwrap();
    assert_eq!(record.fees, number(&row["fees"]));
    assert_eq!(record.difficulty, number(&row["cumulative_work"]));
    assert_eq!(record.fork, hash(&row["fork_id"]));
    assert_eq!(record.fraud, row["fraud"].as_bool().unwrap());
    assert_eq!(record.roots.state.hash(), hash(&row["state"]));
    if row.get("snapshot").is_some() {
        let trees = view.trees(id, Default::default()).unwrap();
        assert_eq!(Roots::of(&trees), record.roots);
        snapshot(&trees, &row["snapshot"]);
        for name in ["owner", "preset"] {
            let expected = &row[name];
            let account = trees
                .accounts
                .lookup(AccountPublicKey(hash(&expected["public"]).0))
                .unwrap()
                .unwrap();
            assert_eq!(account.serialize().unwrap(), bytes(&expected["encoded"]));
            assert_eq!(account.nonce(), &number(&expected["nonce"]));
            assert_eq!(account.balance(), &number(&expected["balance"]));
        }
        receipts(&trees, row);
    }
}
fn prepared(
    lab: &Lab,
    end: Protocol,
    specification: &Specification,
) -> (node::Prepared, node::Settings) {
    let mut config = json!({
        "fork_management":{"network_id":"ae_rust_minerva"},
        "system":{"offline_mode":true},
        "mining":{"autostart":false,"min_miner_gas_price":1},
        "keys":{"dir":"keys","peer_password":"isolated test"},
        "chain":{"persist":true,"hard_forks":{"1":0,"2":181},
                 "consensus":{"0":{"type":"on_demand"}}}
    });
    if end >= Protocol::Fortuna {
        config["chain"]["hard_forks"]["3"] = json!(185);
    }
    if end >= Protocol::Lima {
        config["chain"]["hard_forks"]["4"] = json!(189);
    }
    if end == Protocol::Ceres {
        config["chain"]["hard_forks"]["5"] = json!(193);
        config["chain"]["hard_forks"]["6"] = json!(197);
    }
    let config = Configuration::from_value(config).unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let resolved = config.resolve(&context).unwrap();
    let prepared = configured::Prepared::load(
        &resolved,
        None,
        &lab.0,
        &empty(),
        specification,
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    assert!(prepared.custom_forks().is_empty());
    assert_eq!(
        prepared.preset_forks().len(),
        match end {
            Protocol::Minerva => 1,
            Protocol::Fortuna => 2,
            Protocol::Lima | Protocol::Ceres => 3,
            _ => unreachable!(),
        }
    );
    if end >= Protocol::Fortuna {
        assert_eq!(
            prepared.preset_forks()[&Protocol::Fortuna]
                .allocations
                .accounts
                .len(),
            304
        );
    }
    assert_eq!(
        prepared.preset_forks()[&ae_protocol::Protocol::Minerva]
            .allocations
            .accounts
            .len(),
        325
    );
    if end >= Protocol::Lima {
        let lima = &prepared.preset_forks()[&Protocol::Lima];
        assert_eq!(lima.allocations.accounts.len(), 702);
        assert_eq!(lima.allocations.extra.len(), 1);
        assert_eq!(lima.contracts.len(), 1);
        assert_eq!(lima.contracts[0].version.vm, 5);
        assert_eq!(lima.contracts[0].version.abi, 3);
    }
    let open = prepared.open("chain", Default::default()).unwrap();
    assert_eq!(open.chain().settings().reward_delay(), 180);
    let prepared = node::Prepared::new(open, Default::default()).unwrap();
    let mut settings = commands(lab);
    prepared.configure_core(&resolved, &mut settings).unwrap();
    (prepared, settings)
}
fn refused(db: &ae_storage::Database, execution: &transactions::owned::Owned, negative: &J) {
    let view = db.view().unwrap();
    let before = view.status();
    let cursor = db.events().cursor();
    let members = db.pool_view().unwrap().members(32).unwrap();
    let tip = before.tip.unwrap();
    assert_eq!(tip, hash(&negative["after_hash"]));
    let record = view.require_record(tip).unwrap();
    let mut trees = record
        .roots
        .load(Overlay::new(
            view.source().clone(),
            OverlayLimits {
                nodes: 10_000,
                bytes: 16 * 1024 * 1024,
            },
        ))
        .unwrap();
    snapshot(&trees, &negative["unchanged_state"]);
    let signed = SignedTransaction::<Transaction>::decode(&bytes(&negative["signed"])).unwrap();
    let leaf_nonce = negative
        .get("leaf_nonce")
        .map(number)
        .unwrap_or_else(|| number(&negative["nonce_before_and_after"]).add(&1.into()));
    assert_eq!(signed.transaction().leaf().nonce(), &leaf_nonce);
    let previous = view.require_block(tip).unwrap();
    let (key_hash, timestamp) = match &previous {
        Block::Key(header) => (tip.0, header.time),
        Block::Micro(micro) => (micro.header.common.previous_key_hash, micro.header.time),
    };
    let header = previous.header();
    let common = header.common();
    let ae_codec::headers::Header::Key(key) = view.require_header(Hash256(key_hash)).unwrap()
    else {
        panic!("selected key")
    };
    execution.with_config(|base| {
        let mut vm = base.aevm.unwrap().clone();
        vm.environment.key_hash = key_hash;
        vm.environment.beneficiary = AccountPublicKey(key.beneficiary);
        vm.environment.difficulty =
            BigInt::from_bytes_be(Sign::Plus, &ae_consensus::on_demand::TAG.to_be_bytes());
        vm.environment.timestamp_ms = (timestamp + 3000).into();
        let config = transactions::Config {
            aevm: Some(&vm),
            ..*base
        };
        let context = ae_execution::Context::transaction(
            common.height,
            Protocol::try_from(common.version).unwrap(),
        );
        let error =
            transactions::execute_signed(&signed, &mut trees, &context, &config).unwrap_err();
        let reason = transactions::reasons::transaction(&error).unwrap();
        assert!(!reason.tuple);
        assert_eq!(negative["outcome"]["tuple"][1]["atom"], reason.tag);
        assert_eq!(
            negative["outcome"],
            json!({"tuple":[{"atom":"error"},{"atom":reason.tag}]})
        );
    });
    snapshot(&trees, &negative["unchanged_state"]);
    assert_eq!(db.view().unwrap().status(), before);
    assert_eq!(db.view().unwrap().require_record(tip).unwrap(), record);
    assert_eq!(db.events().cursor(), cursor);
    assert_eq!(db.pool_view().unwrap().members(32).unwrap(), members);
    assert_eq!(db.view().unwrap().location(signed.hash()).unwrap(), None);
    assert_eq!(
        db.pool_view().unwrap().location(signed.hash()).unwrap(),
        Location::Unknown
    );
}
async fn import(handle: &node::Handle, db: &ae_storage::Database, row: &J) -> repo::Change {
    let origin = if row["kind"] == "key" {
        Origin::Synced
    } else {
        Origin::Received
    };
    import_as(handle, db, row, origin).await
}
async fn import_as(
    handle: &node::Handle,
    db: &ae_storage::Database,
    row: &J,
    origin: Origin,
) -> repo::Change {
    while handle.try_output().is_some() {}
    let actual = block(row);
    assert_eq!(matches!(actual, Block::Key(_)), row["kind"] == "key");
    let id = actual.hash().unwrap();
    let wire = actual.encode().unwrap();
    let now = ae_consensus::headers::timestamp(&actual.header());
    let reader = db.events();
    let cursor = reader.cursor();
    let old_tip = db.view().unwrap().status().tip;
    let importer = handle.importer().unwrap();
    let ticket = if origin == Origin::Synced {
        importer.import_synced_block(wire, now)
    } else {
        importer.import_block(wire, now)
    }
    .unwrap();
    let report = within(async {
        let waiting = ticket.wait();
        tokio::pin!(waiting);
        loop {
            tokio::select! {result=&mut waiting=>break result.unwrap(),
            _=tokio::time::sleep(Duration::from_millis(2))=>{while handle.try_output().is_some(){}}}
        }
    })
    .await;
    assert_eq!(report.accepted.len(), 1, "{report:?}");
    assert_eq!(report.accepted[0].hash, id);
    let ae_sync::chain::Outcome::Committed { revision } = report.accepted[0].outcome else {
        panic!("{report:?}")
    };
    let expected_top = row.get("observed_top").map(hash).unwrap_or(id);
    assert_eq!(db.view().unwrap().status().tip, Some(expected_top));
    assert_eq!(db.view().unwrap().status().revision, revision);
    let batch = reader.after(&cursor, 8).unwrap();
    assert_eq!(batch.records.len(), 1);
    let event = &batch.records[0];
    // aec_conductor:maybe_publish_events suppresses transaction events for
    // synced blocks, even when the ledger returned nonempty insertion events.
    if origin == Origin::Synced {
        assert!(
            !event
                .effects()
                .any(|e| matches!(e, Effect::Transaction { .. }))
        );
    } else if let Some(expected) = row
        .get("ga_insertion")
        .or_else(|| row.get("contract_insertion"))
    {
        generalized::insertion_events(event, expected);
    }
    if let Some(expected) = row.get("ga_channel_publication") {
        ga_channel::publication(event, expected);
    }
    assert_eq!(event.context().origin, origin);
    let info = event.context().block.unwrap();
    assert_eq!(info.hash, id);
    assert_eq!(event.change().old_tip, old_tip);
    assert_eq!(event.change().new_tip, expected_top);
    assert_eq!(
        event
            .effects()
            .filter(|e| matches!(e,Effect::TopChanged(v)if *v==info))
            .count(),
        usize::from(old_tip != Some(expected_top))
    );
    assert_eq!(
        event
            .effects()
            .filter(|e| matches!(e, Effect::BlockCreated(_)))
            .count(),
        0
    );
    let published = origin == Origin::Received && old_tip != Some(expected_top);
    assert_eq!(event.effects().filter(|e|matches!(e,Effect::BlockToPublish{block,origin:Propagation::Received}if *block==info)).count(),usize::from(published));
    assert_eq!(event.body().is_some(), published);
    assert_eq!(
        db.view().unwrap().event(revision).unwrap().as_ref(),
        Some(event.change())
    );
    if row.get("observed_top").is_some() {
        verify_record(db, row);
        assert_eq!(
            db.view().unwrap().is_canonical(id).unwrap(),
            row["canonical"].as_bool().unwrap()
        );
    } else {
        verify(db, row);
    }
    event.change().clone()
}
pub async fn replay(fixture_text: &str, digest: &str, end: Protocol) {
    replay_profile(fixture_text, digest, end, 0).await;
}
pub async fn replay_profile(fixture_text: &str, digest: &str, end: Protocol, profile_index: usize) {
    assert!(matches!(
        end,
        Protocol::Minerva | Protocol::Fortuna | Protocol::Lima | Protocol::Ceres
    ));
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(fixture_text.as_bytes()).0),
        digest
    );
    let fixture: J = serde_json::from_str(fixture_text).unwrap();
    replay_value(fixture, end, profile_index).await;
}
pub async fn replay_naming(
    base_text: &str,
    base_digest: &str,
    tail_text: &str,
    tail_digest: &str,
    profile_index: usize,
) {
    replay_value(
        naming_fixture(base_text, base_digest, tail_text, tail_digest),
        Protocol::Ceres,
        profile_index,
    )
    .await;
}
pub async fn replay_shared_maps(fixtures: [(&str, &str); 2], profile_index: usize) {
    replay_value(
        shared_maps::fixture(fixtures),
        Protocol::Ceres,
        profile_index,
    )
    .await;
}
pub async fn replay_generalized(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(
        generalized::fixture(fixtures),
        Protocol::Ceres,
        profile_index,
    )
    .await;
}
pub async fn replay_ga_aevm(fixtures: [(&str, &str); 2], profile_index: usize) {
    replay_phases(
        ga_aevm::fixture(fixtures),
        Protocol::Ceres,
        profile_index,
        None,
        true,
    )
    .await;
}
pub async fn replay_ga_forks(fixtures: [(&str, &str); 2], profile_index: usize) {
    replay_phases(
        ga_forks::fixture(fixtures),
        Protocol::Ceres,
        profile_index,
        None,
        true,
    )
    .await;
}
pub async fn replay_ga_reorg(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(ga_reorg::fixture(fixtures), Protocol::Ceres, profile_index).await;
}
pub async fn replay_ga_create_rosetta(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(
        ga_create::rosetta_fixture(fixtures),
        Protocol::Ceres,
        profile_index,
    )
    .await;
}
pub async fn replay_ga_create(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(ga_create::fixture(fixtures), Protocol::Ceres, profile_index).await;
}
pub async fn replay_ga_channel(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(
        ga_channel::fixture(fixtures),
        Protocol::Ceres,
        profile_index,
    )
    .await;
}
pub async fn replay_ga_nested(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(ga_nested::fixture(fixtures), Protocol::Ceres, profile_index).await;
}
pub async fn replay_ga_oracles(fixtures: [(&str, &str); 3], profile_index: usize) {
    replay_value(
        ga_oracles::fixture(fixtures),
        Protocol::Ceres,
        profile_index,
    )
    .await;
}
fn naming_fixture(base_text: &str, base_digest: &str, tail_text: &str, tail_digest: &str) -> J {
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(base_text.as_bytes()).0),
        base_digest
    );
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(tail_text.as_bytes()).0),
        tail_digest
    );
    let mut fixture: J = serde_json::from_str(base_text).unwrap();
    let tail: J = serde_json::from_str(tail_text).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["base_digest"], base_digest);
    let rows = fixture["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 249);
    assert_eq!(tail["base_last_hash"], rows.last().unwrap()["hash"]);
    assert_eq!(tail["blocks"].as_array().unwrap().len(), 17);
    rows.extend(tail["blocks"].as_array().unwrap().iter().cloned());
    let metadata = tail["metadata"].as_object().unwrap();
    assert_eq!(metadata.len(), 4);
    for name in [
        "closing_height",
        "naming",
        "name_negatives",
        "fate_profiles",
    ] {
        fixture[name] = metadata.get(name).unwrap().clone();
    }
    fixture
}
pub async fn replay_auction(fixtures: [(&str, &str); 3], profile_index: usize) {
    let [
        (base_text, base_digest),
        (name_text, name_digest),
        (auction_text, auction_digest),
    ] = fixtures;
    let mut fixture = naming_fixture(base_text, base_digest, name_text, name_digest);
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(auction_text.as_bytes()).0),
        auction_digest
    );
    let tail: J = serde_json::from_str(auction_text).unwrap();
    assert_eq!(tail["schema"], 1);
    assert_eq!(tail["ancestor_digest"], base_digest);
    assert_eq!(tail["base_digest"], name_digest);
    let rows = fixture["blocks"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 266);
    assert_eq!(tail["base_last_hash"], rows.last().unwrap()["hash"]);
    assert_eq!(tail["blocks"].as_array().unwrap().len(), 2665);
    rows.extend(tail["blocks"].as_array().unwrap().iter().cloned());
    let metadata = tail["metadata"].as_object().unwrap();
    assert_eq!(metadata.len(), 4);
    for name in [
        "closing_height",
        "auction",
        "auction_negatives",
        "fate_profiles",
    ] {
        fixture[name] = metadata.get(name).unwrap().clone();
    }
    replay_value(fixture, Protocol::Ceres, profile_index).await;
}
async fn replay_value(fixture: J, end: Protocol, profile_index: usize) {
    replay_checked(fixture, end, profile_index, None).await;
}

type ReopenCheck = fn(&ae_storage::Database, &transactions::owned::Owned, &J, usize);

fn lab_for(fixture: &J, end: Protocol) -> Lab {
    let lab = Lab::new();
    fork_presets::write(&lab.0.join("data"), b"ae_rust_minerva");
    lab.write(
        "data/aecore/.genesis/accounts_test.json",
        fixture["assets"]["genesis_json"].as_str().unwrap(),
    );
    let allocations = include_bytes!("../../../ae-chain/data/mainnet_minerva_accounts.json");
    assert_eq!(
        hex::encode(ae_crypto::sha256(allocations).0),
        fixture["assets"]["minerva_sha256"]
    );
    lab.write("data/aecore/.minerva/accounts_test.json", allocations);
    if end >= Protocol::Fortuna {
        assert_eq!(fixture["fortuna_height"], 185);
        assert_eq!(fixture["assets"]["fortuna_count"], 304);
        let allocations = include_bytes!("../../../ae-chain/data/mainnet_fortuna_accounts.json");
        assert_eq!(
            hex::encode(ae_crypto::sha256(allocations).0),
            fixture["assets"]["fortuna_sha256"]
        );
        lab.write("data/aecore/.fortuna/accounts_test.json", allocations);
    }
    if end >= Protocol::Lima {
        assert_eq!(fixture["lima_height"], 189);
        for (name, contents, count) in [
            (
                "accounts",
                include_bytes!("../../../ae-chain/data/mainnet_lima_accounts.json").as_slice(),
                702,
            ),
            (
                "extra_accounts",
                include_bytes!("../../../ae-chain/data/mainnet_lima_extra_accounts.json")
                    .as_slice(),
                1,
            ),
            (
                "contracts",
                include_bytes!("../../../ae-chain/data/mainnet_lima_contracts.json").as_slice(),
                1,
            ),
        ] {
            assert_eq!(fixture["assets"]["lima"][name]["count"], count);
            assert_eq!(
                fixture["assets"]["lima"][name]["sha256"],
                hex::encode(ae_crypto::sha256(contents).0)
            );
            lab.write(&format!("data/aecore/.lima/{name}_test.json"), contents);
        }
    }
    lab
}
async fn replay_checked(
    fixture: J,
    end: Protocol,
    profile_index: usize,
    on_reopen: Option<ReopenCheck>,
) {
    replay_phases(fixture, end, profile_index, on_reopen, false).await;
}
async fn replay_phases(
    fixture: J,
    end: Protocol,
    profile_index: usize,
    on_reopen: Option<ReopenCheck>,
    check_ga_client: bool,
) -> (Lab, Specification, J) {
    let has_naming = fixture.get("naming").is_some();
    let has_auction = fixture.get("auction").is_some();
    let has_shared_maps = fixture.get("shared_map").is_some();
    let has_generalized = fixture.get("generalized").is_some();
    let has_two_ga = fixture.get("two_ga").is_some();
    let has_ga_aevm = fixture.get("ga_aevm").is_some();
    let ga_key = if has_ga_aevm { "ga_aevm" } else { "ga_forks" };
    let has_ga_history = fixture.get(ga_key).is_some();
    let specification = if end >= Protocol::Lima {
        let profiles = fixture["fate_profiles"].as_array().unwrap();
        assert_eq!(profiles.len(), 2);
        assert_ne!(profiles[0], profiles[1]);
        profile::specification(&profiles[profile_index])
    } else {
        assert_eq!(profile_index, 0);
        Specification::from_value(&profile::default_value()).unwrap()
    };
    let rows = fixture["blocks"].as_array().unwrap();
    assert_eq!(
        rows.len(),
        match end {
            Protocol::Minerva => 190,
            Protocol::Fortuna => 200,
            Protocol::Lima => 215,
            Protocol::Ceres =>
                if has_ga_history {
                    417
                } else if has_two_ga {
                    835
                } else if has_generalized {
                    632
                } else if has_shared_maps {
                    439
                } else if has_auction {
                    2931
                } else if has_naming {
                    266
                } else {
                    249
                },
            _ => unreachable!(),
        }
    );
    assert_eq!(fixture["assets"]["count"], 325);
    let lab = lab_for(&fixture, end);
    let mut negatives = vec![&fixture["negative"]];
    if end >= Protocol::Fortuna {
        let extra = fixture["additional_negatives"].as_array().unwrap();
        assert_eq!(
            extra.len(),
            match end {
                Protocol::Ceres if !has_ga_history => 11,
                Protocol::Ceres => 6,
                Protocol::Lima => 6,
                _ => 2,
            }
        );
        negatives.extend(extra);
    }
    if has_ga_history {
        negatives.push(&fixture[ga_key]["refusal"]);
    }
    if has_naming {
        let extra = fixture["name_negatives"].as_array().unwrap();
        assert_eq!(extra.len(), 2);
        negatives.extend(extra);
    }
    if has_auction {
        let extra = fixture["auction_negatives"].as_array().unwrap();
        assert_eq!(extra.len(), 3);
        negatives.extend(extra);
    }
    let boundary = |height: u64, kind: &str, nonce: u64| {
        rows.iter()
            .position(|r| {
                r["height"] == height && r["kind"] == kind && r["owner"]["nonce"] == nonce
            })
            .unwrap()
    };
    let mut ends = vec![boundary(180, "micro", 2), boundary(181, "micro", 4)];
    if end >= Protocol::Fortuna {
        ends.extend([boundary(184, "micro", 6), boundary(185, "micro", 10)]);
    }
    if end >= Protocol::Lima {
        ends.extend([boundary(188, "micro", 13), boundary(189, "micro", 19)]);
    }
    if end == Protocol::Ceres {
        assert_eq!(fixture["iris_height"], 193);
        assert_eq!(fixture["ceres_height"], 197);
        if has_ga_history {
            ends.extend(if has_ga_aevm {
                ga_aevm::boundaries(&fixture)
            } else {
                ga_forks::boundaries(&fixture)
            });
        } else {
            ends.extend([
                boundary(192, "micro", 25),
                boundary(193, "micro", 32),
                boundary(196, "micro", 36),
                boundary(197, "micro", 44),
            ]);
        }
    }
    if has_naming {
        ends.push(boundary(199, "key", 49));
        let steps = fixture["naming"]["steps"].as_array().unwrap();
        for label in [
            "preclaim",
            "named_first",
            "retarget",
            "transfer",
            "new_owner_update",
            "revoke",
        ] {
            let step = steps.iter().find(|s| s["label"] == label).unwrap();
            ends.push(rows.iter().position(|r| r["hash"] == step["hash"]).unwrap());
        }
    }
    if has_auction {
        ends.push(boundary(203, "key", 60));
        let steps = fixture["auction"]["steps"].as_array().unwrap();
        for label in [
            "early_bid",
            "late_bid",
            "before_settle",
            "settled",
            "named_call",
            "expired",
            "old_deleted",
            "protected",
            "deleted",
        ] {
            let step = steps.iter().find(|s| s["label"] == label).unwrap();
            ends.push(rows.iter().position(|r| r["hash"] == step["hash"]).unwrap());
        }
    }
    if has_shared_maps {
        ends.push(boundary(199, "key", 49));
        for nonce in 50..=54 {
            ends.push(boundary(200, "micro", nonce));
        }
        ends.extend([
            boundary(201, "key", 54),
            boundary(202, "micro", 55),
            boundary(380, "key", 55),
            boundary(381, "key", 55),
        ]);
    }
    if has_generalized {
        ends.push(boundary(383, "key", 55));
        let steps = fixture["generalized"]["steps"].as_array().unwrap();
        for (index, step) in steps.iter().enumerate() {
            if index == 5 {
                ends.push(boundary(385, "key", 57));
            }
            ends.push(rows.iter().position(|r| r["hash"] == step["hash"]).unwrap());
        }
        ends.extend([boundary(564, "key", 57), boundary(565, "key", 57)]);
    }
    if has_two_ga {
        // Retain the exact sponsor tip, then reopen after every new
        // transaction, fee close and reward, including failures.
        ends.push(631);
        ends.extend((632..rows.len()).filter(|&i| rows[i].get("snapshot").is_some()));
    }
    ends.push(rows.len() - 1);
    ends.dedup();
    if on_reopen.is_some() {
        match end {
            Protocol::Lima => assert_eq!(ends, [182, 185, 190, 195, 201, 208, 214]),
            Protocol::Ceres => assert_eq!(ends, fate_gas::REOPENS),
            _ => panic!("unexpected reopen protocol"),
        }
    }
    if has_ga_history {
        assert_eq!(ends.len(), 34);
    }
    let mut start = 1;
    let mut status = None;
    let mut identity = None;
    let mut changes = Vec::new();
    let mut rejections_checked = 0;
    let mut old_events: Option<(ae_storage::events::Reader, ae_storage::events::Cursor)> = None;
    for phase_end in ends {
        let (prepared, settings) = prepared(&lab, end, &specification);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        let execution = prepared.configured().execution().execution().clone();
        if let Some(expected) = &identity {
            assert_eq!(prepared.configured().chain().identity(), expected);
        } else {
            identity = Some(prepared.configured().chain().identity().clone());
        }
        if let Some(expected) = status {
            assert_eq!(db.view().unwrap().status(), expected);
            assert_eq!(db.events().info().records, 0);
        }
        if let Some((reader, cursor)) = &old_events {
            assert!(reader.info().closed);
            assert!(matches!(
                db.events().after(cursor, 1),
                Err(ae_storage::events::Error::WrongSource)
            ));
        }
        for row in &rows[..start] {
            verify(&db, row);
        }
        if let Some(check) = on_reopen.filter(|_| start > 1) {
            check(&db, &execution, &fixture, start - 1);
        }
        for (revision, change) in &changes {
            assert_eq!(
                db.view().unwrap().event(*revision).unwrap().as_ref(),
                Some(change)
            );
        }
        let mut running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let mut client = None;
        let outcome = AssertUnwindSafe(async {
            ready(&mut handle).await;
            assert!(handle.connections().is_none());
            let pool = handle.pow().unwrap().workers().unwrap().bindings().admission.current().unwrap().client;
            assert_eq!(within(pool.minimum_miner_gas_price().unwrap()).await.unwrap(), 1.into());
            for row in &rows[start..=phase_end] {
                if let Block::Micro(micro) = block(row) {
                    let tx = Arc::new(micro.transactions[0].clone());
                    let id = tx.hash();
                    let pushed = within(pool.push(tx, ae_mempool::pool::Event::Created, false).unwrap()).await.unwrap();
                    assert!(matches!(pushed.outcome, PushOutcome::Accepted { hash, inserted: true, .. } if hash == id), "{pushed:?}");
                    assert_eq!(db.pool_view().unwrap().location(id).unwrap(), Location::Pool);
                }
                let change = import(&handle, &db, row).await;
                let revision = db.view().unwrap().status().revision;
                changes.push((revision, change));
                within(async {
                    while !pool.peek(32, None, None).unwrap().await.unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                }).await;
                for negative in &negatives {
                    if row["hash"] == negative["after_hash"] {
                        refused(&db, &execution, negative);
                        rejections_checked += 1;
                    }
                }
            }
            assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
            status = Some(db.view().unwrap().status());
            if check_ga_client && phase_end + 1 == rows.len() {
                assert_eq!(rows[start - 1]["height"], 381);
                assert_eq!(rows[phase_end]["height"], 382);
                client = Some(ga_client::check(&mut running, rows, &fixture[ga_key]).await);
                assert_eq!(db.view().unwrap().status(), status.unwrap());
            }
        }).catch_unwind().await;
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        if let Some(listener) = client {
            ga_client::joined(listener);
        }
        let events = db.events();
        let cursor = events.cursor();
        drop((handle, exit, db, execution));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        assert!(
            weak.upgrade().is_none(),
            "database owners released before reopen"
        );
        assert!(events.info().closed);
        old_events = Some((events, cursor));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
        start = phase_end + 1;
    }
    assert_eq!(rejections_checked, negatives.len());
    {
        let (final_open, _) = prepared(&lab, end, &specification);
        let db = final_open.configured().chain().database();
        assert_eq!(db.view().unwrap().status(), status.unwrap());
        assert_eq!(db.events().info().records, 0);
        for row in rows {
            verify(db, row);
        }
        if let Some(check) = on_reopen {
            check(
                db,
                final_open.configured().execution().execution(),
                &fixture,
                rows.len() - 1,
            );
        }
        for (revision, change) in changes {
            assert_eq!(db.view().unwrap().event(revision).unwrap(), Some(change));
        }
        assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
        if end >= Protocol::Fortuna {
            let account = AccountPublicKey(hash(&fixture["assets"]["fortuna_recipient"]).0);
            let balance = |row: &J| {
                db.view()
                    .unwrap()
                    .trees(hash(&row["hash"]), Default::default())
                    .unwrap()
                    .accounts
                    .lookup(account)
                    .unwrap()
                    .unwrap()
                    .balance()
                    .clone()
            };
            let before = balance(&rows[boundary(184, "micro", 6)]);
            let after = balance(&rows[boundary(185, "key", 6)]);
            assert_eq!(
                after,
                before.add(&number(&fixture["assets"]["fortuna_allocation"]))
            );
            assert_eq!(
                balance(if end >= Protocol::Lima {
                    &rows[boundary(187, "key", 12)]
                } else {
                    rows.last().unwrap()
                }),
                after,
                "Fortuna allocation applies once"
            );
        }
        if end >= Protocol::Lima {
            let view = db.view().unwrap();
            let migrated = &fixture["migration"];
            let key = hash(&migrated["contract"]["pubkey"]).0;
            let lock = AccountPublicKey(hash(&migrated["owner"]["public"]).0);
            let before = view
                .trees(
                    hash(&rows[boundary(188, "micro", 13)]["hash"]),
                    Default::default(),
                )
                .unwrap();
            assert_eq!(
                before
                    .accounts
                    .lookup(lock)
                    .unwrap()
                    .map(|a| a.balance().clone())
                    .unwrap_or_else(|| 0.into()),
                number(&migrated["owner_balance_before"])
            );
            let before_name_fees = if has_naming {
                &rows[boundary(199, "key", 49)]
            } else {
                rows.last().unwrap()
            };
            for row in [&rows[boundary(189, "key", 13)], before_name_fees] {
                let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
                verify_contract(&trees, key, &migrated["contract"]);
                for (account, expected) in [
                    (AccountPublicKey(key), &migrated["account"]),
                    (lock, &migrated["owner"]),
                ] {
                    assert_eq!(
                        trees
                            .accounts
                            .lookup(account)
                            .unwrap()
                            .unwrap()
                            .serialize()
                            .unwrap(),
                        bytes(&expected["encoded"])
                    );
                }
            }
            let caller = hash(&fixture["owner"]).0;
            let fate = hash(&fixture["fate_contract"]).0;
            for (height, nonce, value) in [(189, 19, 43), (190, 21, 43), (190, 22, 44)] {
                let row = &rows[boundary(height, "micro", nonce)];
                let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
                let id = call_id(caller, &nonce.into(), fate);
                let call = trees.calls.lookup(&fate, id.0).unwrap().unwrap();
                assert_eq!(
                    ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
                    ae_vm_fate::value::Value::Integer(value.into())
                );
            }
            let trees = view
                .trees(
                    hash(&rows[boundary(190, "micro", 23)]["hash"]),
                    Default::default(),
                )
                .unwrap();
            let id = call_id(caller, &23.into(), key);
            assert_eq!(
                trees
                    .calls
                    .lookup(&key, id.0)
                    .unwrap()
                    .unwrap()
                    .return_value,
                bytes(&fixture["migration_return"])
            );
        }
        if end == Protocol::Ceres && !has_ga_history {
            let view = db.view().unwrap();
            let caller = hash(&fixture["owner"]).0;
            let values = fixture["carried_fate_values"].as_array().unwrap();
            assert_eq!(values.len(), 14);
            for expected in values {
                let nonce = expected["nonce"].as_u64().unwrap();
                let row = &rows[boundary(expected["height"].as_u64().unwrap(), "micro", nonce)];
                let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
                let contract = hash(&expected["contract"]).0;
                let id = call_id(caller, &nonce.into(), contract);
                let call = trees.calls.lookup(&contract, id.0).unwrap().unwrap();
                assert_eq!(
                    ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
                    ae_vm_fate::value::Value::Integer(expected["value"].as_i64().unwrap().into())
                );
            }
            let key = hash(&fixture["migration"]["contract"]["pubkey"]).0;
            let trees = view
                .trees(
                    hash(&rows[boundary(198, "micro", 49)]["hash"]),
                    Default::default(),
                )
                .unwrap();
            let id = call_id(caller, &49.into(), key);
            assert_eq!(
                trees
                    .calls
                    .lookup(&key, id.0)
                    .unwrap()
                    .unwrap()
                    .return_value,
                bytes(&fixture["migration_return"])
            );
        }
        if has_naming {
            naming::verify(db, &fixture);
        }
        if has_auction {
            auctions::verify(db, &fixture);
        }
        if has_shared_maps {
            shared_maps::verify(db, &fixture);
        }
        if has_generalized {
            generalized::verify(db, &fixture);
        }
        if has_ga_aevm {
            ga_aevm::verify(db, &fixture);
        } else if has_ga_history {
            ga_forks::verify(db, &fixture);
        }
        let before = &rows[boundary(181, "micro", 4)];
        let after = &rows[boundary(182, "key", 4)];
        let view = db.view().unwrap();
        let a = view
            .trees(hash(&before["hash"]), Default::default())
            .unwrap();
        let b = view
            .trees(hash(&after["hash"]), Default::default())
            .unwrap();
        for (account, amount) in [
            ("first_beneficiary", "first"),
            ("second_beneficiary", "second"),
        ] {
            let key = AccountPublicKey(hash(&fixture["reward"][account]).0);
            let initial = a
                .accounts
                .lookup(key)
                .unwrap()
                .map(|a| a.balance().clone())
                .unwrap_or_else(|| 0.into());
            let final_balance = b.accounts.lookup(key).unwrap().unwrap().balance().clone();
            assert_eq!(
                final_balance,
                initial.add(&number(&fixture["reward"][amount]))
            );
        }
    }
    if fixture.get("ga_reorg").is_some() {
        ga_reorg::replay(&lab, &specification, &fixture).await;
    }
    if fixture.get("ga_create").is_some() {
        ga_create::replay(&lab, &specification, &fixture).await;
    }
    if fixture.get("ga_channel").is_some() {
        ga_channel::replay(&lab, &specification, &fixture).await;
    }
    if fixture.get("ga_nested").is_some() {
        ga_nested::replay(&lab, &specification, &fixture).await;
    }
    if fixture.get("ga_oracles").is_some() {
        ga_oracles::replay(&lab, &specification, &fixture).await;
    }
    (lab, specification, fixture)
}

struct Lab(PathBuf);
impl Lab {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-canonical-minerva-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(path.join("data/aecore")).unwrap();
        Self(path)
    }
    fn write(&self, name: &str, bytes: impl AsRef<[u8]>) {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}
impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn empty() -> Trees {
    Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    }
}
struct Clock;
impl generator::Clock for Clock {
    fn unix_millis(&self) -> i128 {
        static NOW: AtomicU64 = AtomicU64::new(1_000_000);
        NOW.fetch_add(10_000, Ordering::Relaxed).into()
    }
}
fn commands(lab: &Lab) -> node::Settings {
    let mut config = root::Config::with_production(root::Commands::new(AccountPublicKey([42; 32])));
    config.workers = workers::Config {
        keys: Some(keys::Config::new(
            lab.0.join("keys"),
            b"isolated test".to_vec(),
        )),
        admission: ae_storage::pool::worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
        poll: Duration::from_millis(5),
        ..Default::default()
    };
    let mut connections = connection::Config::default();
    connections.network.listen = Some(std::net::SocketAddrV4::new(
        std::net::Ipv4Addr::LOCALHOST,
        0,
    ));
    connections.network.startup.include_default_peers = false;
    connections.network.registry.policy.maximum_outbound = 0.into();
    connections.network.registry.policy.maximum_probes = 0.into();
    connections.health_interval = Duration::from_millis(5);
    config.connections = connections;
    config.poll = Duration::from_millis(2);
    node::Settings::OnDemand(Box::new(node::OnDemand {
        config,
        clock: Arc::new(Clock),
    }))
}
async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(20), f)
        .await
        .expect("bounded functional completion")
}
async fn ready(handle: &mut node::Handle) {
    within(async {
        while !handle.status().ready {
            assert!(
                handle.status().running && handle.status().failure.is_none(),
                "{:?}",
                handle.status()
            );
            handle.changed().await.unwrap();
        }
    })
    .await;
}
