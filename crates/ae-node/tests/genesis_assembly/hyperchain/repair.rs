use super::*;
use ae_chain::{block::Block, repository as repo};
use ae_node::application::repair::{self, Phase, Target};

fn finalizing_lab(parent: &Parent) -> Hc {
    use ae_vm_fate::{
        abi::{self, AbiTerm},
        value::{ObjectKind, ObjectPayload, Value as FateValue},
    };
    let mut lab = Hc::new(8, json!({"offline_mode":true}), parent);
    // Rebase only this fixture's validator identities/funding. The retained
    // native genesis call registers raw key(14), which the local stakers cannot
    // sign for. As in the finalized native fixture, give it signer(14) and fund
    // all three actual signing accounts for ordinary finalization calls.
    let path = lab.temp.0.join("contracts.json");
    let mut contracts: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(contracts["calls"].as_array().unwrap().len(), 1);
    let address =
        |key: [u8; 32]| FateValue::Object(ObjectKind::Address, ObjectPayload::Bytes(key.to_vec()));
    let original = api::decode(contracts["calls"][0]["call_data"].as_str().unwrap()).unwrap();
    assert_eq!(original.0, ApiType::ContractBytearray);
    assert_eq!(
        abi::decode_calldata(b"new_validator", &original.1, Default::default()).unwrap(),
        vec![
            AbiTerm::Data(address(key(4))),
            AbiTerm::Data(address(key(14))),
            AbiTerm::Data(FateValue::Boolean(false)),
        ]
    );
    let calldata = abi::create_calldata(
        b"new_validator",
        vec![
            address(key(4)),
            address(signer(14).public_key().0),
            FateValue::Boolean(false),
        ],
        Default::default(),
    )
    .unwrap();
    contracts["calls"][0]["call_data"] = json!(api::encode(ApiType::ContractBytearray, &calldata));
    lab.temp
        .write("contracts.json", serde_json::to_vec(&contracts).unwrap());
    let mut value = lab.config.user_map().clone();
    let mut private = key(14).to_vec();
    private.extend(signer(14).public_key().0);
    value["chain"]["consensus"]["0"]["config"]["stakers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"hyper_chain_account":{
            "pub":api::encode(ApiType::AccountPubkey,&signer(14).public_key().0),
            "priv":hex::encode(private)
        }}));
    lab.config = Configuration::from_value(value).unwrap();
    for n in 12..=14 {
        lab.initial
            .accounts
            .enter(&Account::new(
                signer(n).public_key(),
                1_000_000_000_000_000_000u64.into(),
            ))
            .unwrap();
    }
    lab
}

fn canonical_eoe_with_transfer(
    db: &ae_storage::Database,
    transfer: Hash256,
) -> Result<Option<Hash256>, String> {
    let view = db.view().map_err(|e| format!("seed view: {e:?}"))?;
    let mut hash = view.status().tip.ok_or("seed has no selected tip")?;
    let mut eoe = None;
    let mut included = false;
    for _ in 0..64 {
        if hash == view.identity().genesis {
            return Ok(eoe.filter(|_| included));
        }
        let block = view
            .require_block(hash)
            .map_err(|e| format!("seed block: {e:?}"))?;
        match &block {
            Block::Key(key) if key.end_of_epoch => eoe = Some(hash),
            Block::Micro(micro) => {
                included |= micro.transactions.iter().any(|tx| tx.hash() == transfer);
            }
            _ => (),
        }
        hash = Hash256(block.header().common().previous_hash);
    }
    Err("seed exceeded 64 canonical ancestors".into())
}

async fn produce_to_eoe(
    handle: &root::Handle<Otp26>,
    clock: &Clock,
    db: &ae_storage::Database,
    transfer: Hash256,
) -> Result<Hash256, String> {
    handle
        .start_production()
        .map_err(|e| format!("start seed: {e:?}"))?;
    let result =
        async {
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut outputs = 0;
            let mut produced = Vec::new();
            loop {
                let status = handle.status();
                if Instant::now() >= deadline || status.failure.is_some() {
                    return Err(format!(
                        "seed did not reach canonical EOE: {status:?}; keys={produced:?}"
                    ));
                }
                clock.tick(handle);
                while let Some(output) = handle.try_output() {
                    outputs += 1;
                    if let conductor::Output::Attempt(attempt) = output
                    && let ae_sync::chain::hyperchain::eoe::owner::production::Outcome::Produced {
                        key, is_eoe, ..
                    } = attempt.outcome
                {
                    produced.push((key.hash, key.outcome, is_eoe));
                }
                    if let Some(hash) = canonical_eoe_with_transfer(db, transfer)? {
                        return Ok(hash);
                    }
                    if outputs >= 256 || produced.len() >= 32 {
                        return Err(format!(
                            "seed output bound before canonical EOE: keys={produced:?}"
                        ));
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        .await;
    let stopped = handle
        .stop_production()
        .map_err(|e| format!("stop seed: {e:?}"));
    result.and_then(|hash| stopped.map(|()| hash))
}

fn configured(lab: &Hc) -> configured::Prepared {
    configured::Prepared::load(
        &lab.config.resolve(&lab.temp.context()).unwrap(),
        None,
        &lab.temp.0,
        &lab.initial,
        &lab.profile,
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
}
fn limits() -> repair::Limits {
    repair::Limits {
        hyperchain: startup::Limits {
            micro_cycle_ms: Some(1),
            ..Default::default()
        },
        ..Default::default()
    }
}
fn target(block: &Block) -> Target {
    Target::parse(&api::encode(
        if matches!(block, Block::Micro(_)) {
            ApiType::MicroBlockHash
        } else {
            ApiType::KeyBlockHash
        },
        &block.hash().unwrap().0,
    ))
    .unwrap()
}
fn run(
    lab: &Hc,
    block: &Block,
    facts: &Value,
) -> Result<ae_storage::repair::Receipt, repair::Failure> {
    let path = lab
        .temp
        .write("repair-facts.json", serde_json::to_vec(facts).unwrap());
    repair::Prepared::from_configured(
        configured(lab),
        lab.temp.0.join("chain"),
        Default::default(),
        target(block),
        Some(path),
        limits(),
    )
    .unwrap()
    .run()
}
fn decimal(n: &ae_types::Unsigned) -> String {
    num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, n.as_bytes()).to_string()
}
fn facts(lab: &Hc, identity: &repo::Identity, block: &Block, pin: Option<Vec<u8>>) -> Value {
    let config = configured(lab);
    let parent = config
        .genesis()
        .settings()
        .consensus()
        .genesis()
        .hyperchain()
        .unwrap();
    let chain = match parent.chain {
        ae_sync::parent_pins::Chain::Aeternity => "AE2AE",
        ae_sync::parent_pins::Chain::Bitcoin => "AE2BTC",
        ae_sync::parent_pins::Chain::Dogecoin => "AE2DOGE",
    };
    let entropy: Vec<_> = [1u64, 6, 11, 16]
        .into_iter()
        .map(|h| {
            // The live Aeternity parent adapter retains the API string bytes,
            // as aehttpc_aeternity does; entropy is not its decoded 32-byte hash.
            json!([
                h.to_string(),
                [
                    hex::encode(api::encode(ApiType::KeyBlockHash, &key(1000 + h)).as_bytes()),
                    h.to_string(),
                    hex::encode(api::encode(ApiType::KeyBlockHash, &key(999 + h)).as_bytes()),
                    (h * 100).to_string()
                ]
            ])
        })
        .collect();
    let pins: Vec<_> = pin
        .into_iter()
        .map(|hash| json!([hex::encode(hash), null]))
        .collect();
    json!([
        1,
        hex::encode(identity.encode()),
        target(block).encoded(),
        [
            chain,
            hex::encode(parent.network),
            decimal(&parent.cache.child_start_height),
            decimal(parent.parent_epoch_length.as_ref().unwrap()),
            decimal(&parent.cache.finality),
            decimal(&parent.cache.max_size),
            decimal(&parent.cache.retry_interval)
        ],
        entropy,
        pins
    ])
}

#[tokio::test]
async fn configured_offline_hc_repair_reopens_micro_and_eoe_using_only_local_facts() {
    use repo::Read;
    // Only fixture seeding runs the existing bounded owned HC/loopback-parent
    // assembly. Every owner and the parent listener close before maintenance.
    let parent = Parent::start();
    let lab = finalizing_lab(&parent);
    let prepared = lab.prepared(Default::default(), "chain");
    let db = prepared.configured().chain().database().clone();
    let hc = prepared.execution().clone();
    let tx = transaction(&prepared);
    let transfer = tx.hash();
    let clock = Clock::new();
    let running = lab.launch(lab.inputs(prepared), clock.clone());
    let mut handle = running.handle();
    ready(&mut handle).await;
    let pool = handle
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    pool.push(tx, ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    let seeded = produce_to_eoe(&handle, &clock, &db, transfer).await;
    let exit = running.shutdown().await.unwrap();
    clean(&exit);
    assert!(exit.status.failure.is_none(), "{:?}", exit.status);
    drop(exit);
    drop(handle);
    drop(pool);
    let seeded_eoe = seeded.unwrap();
    let view = db.view().unwrap();
    let identity = view.identity().clone();
    let status = view.status();
    let mut hash = status.tip.unwrap();
    let mut blocks = vec![];
    while hash != identity.genesis {
        assert!(blocks.len() < 64);
        let block = view.require_block(hash).unwrap();
        hash = Hash256(block.header().common().previous_hash);
        blocks.push(block);
    }
    let micro = blocks
        .iter()
        .find(|b| matches!(b,Block::Micro(m) if m.transactions.iter().any(|tx| tx.hash() == transfer)))
        .unwrap()
        .clone();
    let eoe = blocks
        .iter()
        .rev()
        .find(|b| matches!(b,Block::Key(k) if k.end_of_epoch))
        .unwrap()
        .clone();
    assert_eq!(eoe.header().common().height, 3);
    assert_eq!(eoe.hash().unwrap(), seeded_eoe);
    let pin = repo::ledger::hyperchain_pin_request(&view, &eoe, &hc).unwrap();
    let micro_facts = facts(&lab, &identity, &micro, None);
    let eoe_facts = facts(&lab, &identity, &eoe, pin);
    let ae_trie::Value::List(mut fields) = ae_trie::Value::decode(&identity.encode()).unwrap()
    else {
        panic!()
    };
    assert_eq!(fields[0], ae_trie::Value::Bytes(vec![25]));
    fields[0] = ae_trie::Value::Bytes(vec![21]);
    let mut legacy_facts = eoe_facts.clone();
    legacy_facts[1] = json!(hex::encode(ae_trie::Value::List(fields).encode()));
    let before = view.source().prefix(&[], 100_000).unwrap();
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    drop(view);
    drop(db);
    drop(parent);
    for (block, facts) in [
        (&micro, &micro_facts),
        (&eoe, &eoe_facts),
        (&eoe, &legacy_facts),
    ] {
        let receipt = run(&lab, block, facts).unwrap_or_else(|error| {
            panic!(
                "repair {} at height {}: {error:?}",
                target(block).encoded(),
                block.header().common().height
            )
        });
        assert_eq!(receipt.status, status);
        assert_eq!(
            receipt.roots.state.hash().0,
            block.header().common().state_hash
        );
    }
    let mut missing = eoe_facts.clone();
    missing[4] = json!([]);
    let error = run(&lab, &eoe, &missing).unwrap_err();
    assert_eq!(error.phase(), Phase::Preflight);
    assert!(error.detail().contains("EntropyNotCaptured"), "{error}");
    let mut negative = eoe_facts.clone();
    for row in negative[4].as_array_mut().unwrap() {
        row[1] = Value::Null;
    }
    let error = run(&lab, &eoe, &negative).unwrap_err();
    assert_eq!(error.phase(), Phase::Preflight);
    assert!(error.detail().contains("Leader(NotInCache)"), "{error}");
    for (name, index, value) in [
        ("foreign-child", 1, json!(hex::encode([0u8; 32]))),
        ("archive-binding", 1, json!(hex::encode(identity.binding()))),
        (
            "foreign-target-kind",
            2,
            json!(api::encode(ApiType::MicroBlockHash, &eoe.hash().unwrap().0)),
        ),
    ] {
        let mut foreign = eoe_facts.clone();
        foreign[index] = value;
        let path = lab.temp.write(
            &format!("{name}.json"),
            serde_json::to_vec(&foreign).unwrap(),
        );
        let error = match repair::Prepared::from_configured(
            configured(&lab),
            lab.temp.0.join("chain"),
            Default::default(),
            target(&eoe),
            Some(path),
            limits(),
        ) {
            Err(error) => error,
            Ok(_) => panic!("foreign facts accepted"),
        };
        assert_eq!(error.phase(), Phase::Preflight);
        assert!(
            error.detail().contains("parent facts child binding"),
            "{error}"
        );
    }
    let mut duplicate = eoe_facts.clone();
    let repeated = duplicate[4][0].clone();
    duplicate[4].as_array_mut().unwrap().push(repeated);
    let path = lab.temp.write(
        "duplicate-facts.json",
        serde_json::to_vec(&duplicate).unwrap(),
    );
    let error = match repair::Prepared::from_configured(
        configured(&lab),
        lab.temp.0.join("chain"),
        Default::default(),
        target(&eoe),
        Some(path),
        limits(),
    ) {
        Err(error) => error,
        Ok(_) => panic!("duplicate facts accepted"),
    };
    assert_eq!(error.phase(), Phase::Preflight);
    assert!(error.detail().contains("duplicate parent entropy"));
    let valid_path = lab.temp.write(
        "bounded-facts.json",
        serde_json::to_vec(&eoe_facts).unwrap(),
    );
    let mut bounded = limits();
    bounded.facts.file_bytes = 1;
    assert!(
        repair::Prepared::from_configured(
            configured(&lab),
            lab.temp.0.join("chain"),
            Default::default(),
            target(&eoe),
            Some(valid_path),
            bounded
        )
        .is_err()
    );
    assert!(
        repair::Prepared::from_configured(
            configured(&lab),
            lab.temp.0.join("chain"),
            Default::default(),
            target(&eoe),
            Some("relative.json".into()),
            limits()
        )
        .is_err()
    );
    let mut foreign = eoe_facts.clone();
    foreign[3][2] = json!("2");
    let path = lab
        .temp
        .write("foreign-facts.json", serde_json::to_vec(&foreign).unwrap());
    assert!(
        repair::Prepared::from_configured(
            configured(&lab),
            lab.temp.0.join("chain"),
            Default::default(),
            target(&eoe),
            Some(path),
            limits()
        )
        .is_err()
    );
    let db = ae_storage::Database::open_with_config(
        lab.temp.0.join("chain"),
        identity,
        repo::ReadConfig {
            mode: ae_codec::headers::HeaderMode::Hyperchain,
            ..Default::default()
        },
    )
    .unwrap();
    let view = db.view().unwrap();
    assert_eq!(view.status(), status);
    assert_eq!(view.hyperchain_checkpoint().unwrap(), checkpoint);
    assert_eq!(view.source().prefix(&[], 100_000).unwrap(), before);
}
