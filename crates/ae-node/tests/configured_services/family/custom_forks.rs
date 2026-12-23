use super::*;

fn configuration() -> Value {
    json!({
        "fork_management":{"network_id":"ae_custom_fork_allocations"},
        "system":{"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1,"7":{
            "height":3,"accounts_file":"custom/accounts.json",
            "extra_accounts_file":"custom/extra.json"
        }},"consensus":{"0":{"type":"on_demand"}}}
    })
}
pub(super) fn prepared(lab: &Lab, value: Value) -> Result<configured::Prepared, configured::Error> {
    let cfg = Configuration::from_value(value).unwrap();
    let ctx = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    configured::Prepared::load(
        &cfg.resolve(&ctx).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
}
fn inputs(lab: &Lab) {
    let a = api::encode(ApiType::AccountPubkey, &payer().public_key().0);
    let b = api::encode(ApiType::AccountPubkey, &[77; 32]);
    let z = api::encode(ApiType::AccountPubkey, &[78; 32]);
    // Both duplicate entries are allocations; a JSON map merge loses funds.
    lab.write(
        "data/aecore/custom/accounts.json",
        format!("{{\"{b}\":11,\"{a}\":7,\"{b}\":13}}"),
    );
    lab.write(
        "data/aecore/custom/extra.json",
        format!("{{\"{b}\":17,\"{a}\":5,\"{z}\":0}}"),
    );
}
pub(super) async fn key(handle: &node::Handle) {
    within(async {
        loop {
            while handle.try_output().is_some() {}
            let ticket = match handle.commands().unwrap().client.submit(Command::Blocks {
                count: 1,
                kind: Kind::Key,
            }) {
                Ok(ticket) => ticket,
                Err(error) if error.error == ae_sync::chain::on_demand::service::Error::Busy => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(error) => panic!("{error:?}"),
            };
            let done = ticket.wait().await.unwrap();
            let command = &done.result.as_ref().unwrap().command;
            match &command.result {
                Ok(_) => {
                    assert_eq!(command.produced.len(), 1);
                    return;
                }
                Err(ae_sync::chain::on_demand::control::Error::Host(
                    ae_sync::chain::on_demand::runtime::Error::AdmissionStart(
                        ae_sync::chain::Error::Busy,
                    ),
                )) => tokio::task::yield_now().await,
                error => panic!("{error:?}"),
            }
        }
    })
    .await;
}
pub(super) fn balances(
    database: &ae_storage::Database,
) -> (u64, Vec<Option<ae_types::Unsigned>>, Hash256) {
    let view = database.view().unwrap();
    let tip = view.status().tip.unwrap();
    let trees = view.trees(tip, Default::default()).unwrap();
    let values = [
        payer().public_key(),
        AccountPublicKey([77; 32]),
        AccountPublicKey([78; 32]),
    ]
    .into_iter()
    .map(|account| {
        trees
            .accounts
            .lookup(account)
            .unwrap()
            .map(|a| a.balance().clone())
    })
    .collect();
    (
        view.require_header(tip).unwrap().common().height,
        values,
        trees.roots().hash(),
    )
}

#[tokio::test]
async fn runtime_applies_configured_custom_fork_allocations_once() {
    let lab = Lab::new();
    inputs(&lab);
    let open = prepared(&lab, configuration())
        .unwrap()
        .open("chain", Default::default())
        .unwrap();
    let database = open.chain().database().clone();
    let running = node::Prepared::new(open, Default::default())
        .unwrap()
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    key(&handle).await;
    key(&handle).await;
    let before = balances(&database);
    lab.write("data/aecore/custom/accounts.json", b"{}");
    lab.write("data/aecore/custom/extra.json", b"{}");
    key(&handle).await;
    let at = balances(&database);
    key(&handle).await;
    let after = balances(&database);
    let manifest = archive(&lab, &database);
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    drop((handle, exit, database));
    assert_eq!(before.0, 2);
    assert_eq!(
        before.1,
        vec![Some(1_000_000_000_000_000_000u64.into()), None, None]
    );
    assert_eq!(at.0, 3);
    assert_eq!(
        at.1,
        vec![
            Some(1_000_000_000_000_000_012u64.into()),
            Some(41.into()),
            Some(0.into())
        ]
    );
    assert_eq!(after.0, 4);
    assert_eq!(at.1, after.1);
    assert_eq!(at.2, after.2);
    inputs(&lab);
    replay(&lab, &manifest);
}

#[test]
fn custom_fork_selection_matches_original_erlang() {
    let fixture = include_str!("../../fixtures/erlang_custom_fork_selection.tsv");
    let mut count = 0;
    for line in fixture.lines() {
        let row: Vec<_> = line.split('\t').collect();
        let value: Value = serde_json::from_str(row[0]).unwrap();
        let community: u32 = row[2].parse().unwrap();
        assert_eq!(
            ae_node::configuration::forks::is_custom(
                (!value.is_null()).then_some(&value),
                row[1].parse().unwrap(),
                (community != 0).then_some(community),
            )
            .unwrap(),
            row[3] == "true",
            "{line}"
        );
        count += 1;
    }
    assert_eq!(count, 648);
}

pub(super) fn captured(
    lab: &Lab,
    value: Value,
    limits: ae_node::configuration::presets::Limits,
) -> Result<ae_node::configuration::forks::Loaded, ae_node::configuration::presets::Error> {
    let config = Configuration::from_value(value).unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let resolved = config.resolve(&context).unwrap();
    let settings = ae_node::configuration::chain::Settings::resolve(&resolved, None).unwrap();
    ae_node::configuration::forks::Loaded::load(&resolved, &settings, &lab.0, limits)
}

#[test]
fn custom_fork_files_preserve_resolution_duplicates_and_total_limits() {
    use ae_node::configuration::presets::{Error, Limits};
    use ae_protocol::Protocol;
    let lab = Lab::new();
    assert!(matches!(
        prepared(&lab, configuration()),
        Err(configured::Error::Forks(Error::Io { .. }))
    ));
    assert!(!lab.0.join("chain").exists());
    inputs(&lab);
    let loaded = captured(&lab, configuration(), Limits::default()).unwrap();
    let allocations = &loaded.allocations()[&Protocol::Arcus];
    assert_eq!(allocations.accounts.len(), 3);
    assert_eq!(allocations.extra.len(), 3);
    assert_eq!(
        allocations
            .accounts
            .iter()
            .filter(|(key, _)| key.0 == [77; 32])
            .map(|(_, n)| n.to_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![11, 13]
    );
    assert!(matches!(
        captured(
            &lab,
            configuration(),
            Limits {
                accounts: 5,
                ..Default::default()
            }
        ),
        Err(Error::Limit)
    ));
    let size = std::fs::metadata(lab.0.join("data/aecore/custom/accounts.json"))
        .unwrap()
        .len()
        + std::fs::metadata(lab.0.join("data/aecore/custom/extra.json"))
            .unwrap()
            .len();
    assert!(
        captured(
            &lab,
            configuration(),
            Limits {
                bytes: size as usize,
                ..Default::default()
            }
        )
        .is_ok()
    );
    assert!(matches!(
        captured(
            &lab,
            configuration(),
            Limits {
                bytes: size as usize - 1,
                ..Default::default()
            }
        ),
        Err(Error::Limit)
    ));
    let mut empty_config = configuration();
    empty_config["chain"]["hard_forks"]["7"] = json!({"height":3});
    assert_eq!(
        captured(&lab, empty_config, Default::default())
            .unwrap()
            .allocations()[&Protocol::Arcus],
        Default::default()
    );
    let mut numeric = configuration();
    numeric["chain"]["hard_forks"]["7"] = json!(3);
    assert!(
        captured(&lab, numeric, Default::default())
            .unwrap()
            .allocations()
            .is_empty()
    );
    let mut fallback = configuration();
    fallback["fork_management"]["network_id"] = json!("local_arcus_testnet");
    fallback["chain"]["hard_forks"] = json!({"1":0});
    lab.write(
        "data/aecore/.arcus/extra_accounts_test.json",
        format!(
            "{{\"{}\":5}}",
            api::encode(ApiType::AccountPubkey, &[77; 32])
        ),
    );
    let fallback = captured(&lab, fallback, Default::default()).unwrap();
    assert_eq!(
        fallback.allocations()[&Protocol::Arcus].accounts,
        vec![(payer().public_key(), 1_000_000_000_000_000_000u64.into())]
    );
    assert_eq!(
        fallback.allocations()[&Protocol::Arcus].extra,
        vec![(AccountPublicKey([77; 32]), 5.into())]
    );
    lab.write(
        "data/aecore/custom/extra.json",
        format!(
            "{{\"{}\":-1}}",
            api::encode(ApiType::AccountPubkey, &[77; 32])
        ),
    );
    assert!(matches!(
        prepared(&lab, configuration()),
        Err(configured::Error::Forks(Error::Balance))
    ));
    assert!(!lab.0.join("chain").exists());
}

#[tokio::test]
async fn custom_fork_binding_preserves_relocation_and_rejects_changed_allocations() {
    let lab = Lab::new();
    inputs(&lab);
    let first = prepared(&lab, configuration()).unwrap();
    let binding = first.execution().fingerprint();
    let open = first.open("chain", Default::default()).unwrap();
    let mut rules = open.pow_rules(1, Default::default());
    rules.custom_forks.clear();
    let failure = pow::Prepared::try_new(open, rules, Default::default(), Default::default())
        .err()
        .unwrap();
    assert!(matches!(failure.error, pow::Error::Binding));
    drop(failure);
    let mut moved = configuration();
    moved["chain"]["hard_forks"]["7"]["accounts_file"] = json!(lab.0.join("moved.json"));
    let old = std::fs::read(lab.0.join("data/aecore/custom/accounts.json")).unwrap();
    lab.write("moved.json", [b"\n ".as_slice(), &old, b" \n"].concat());
    let reopened = prepared(&lab, moved).unwrap();
    assert_eq!(reopened.execution().fingerprint(), binding);
    drop(reopened.open("chain", Default::default()).unwrap());
    lab.write("data/aecore/custom/accounts.json", b"{}");
    let changed = prepared(&lab, configuration()).unwrap();
    assert_ne!(changed.execution().fingerprint(), binding);
    assert!(changed.open("chain", Default::default()).is_err());
    inputs(&lab);
    drop(
        prepared(&lab, configuration())
            .unwrap()
            .open("chain", Default::default())
            .unwrap(),
    );
}

// A five-key Rust-produced archive verifies startup/import composition. It is
// deliberately separate from independently captured native mainnet fixtures.
pub(super) fn archive(
    lab: &Lab,
    database: &ae_storage::Database,
) -> ae_chain::interchange::Manifest {
    use ae_chain::{block::Block, interchange};
    let view = database.view().unwrap();
    let blocks: Vec<_> = (0..=4)
        .map(|height| {
            view.require_block(view.canonical_key(height).unwrap().unwrap())
                .unwrap()
        })
        .collect();
    let anchor = blocks.last().unwrap().hash().unwrap();
    assert_eq!(view.status().tip, Some(anchor));
    let mut chunks = vec![];
    for (index, group) in blocks.chunks(2).enumerate() {
        let (descriptor, bytes) =
            interchange::encode_chunk(index as u64, group, view.config(), Default::default())
                .unwrap();
        lab.write(&format!("archive/{index:08}.rlp"), bytes);
        chunks.push(descriptor);
    }
    let Block::Key(header) = blocks.last().unwrap() else {
        panic!()
    };
    let manifest = interchange::Manifest {
        network: view.identity().network.clone(),
        genesis: view.identity().genesis,
        source_revision: "rust-custom-fork-test".into(),
        source_format: "rust-records-test".into(),
        exporter_version: "test-1".into(),
        anchor,
        anchor_key: anchor,
        height: 4,
        protocol: header.common.version,
        roots: view.require_record(anchor).unwrap().roots,
        blocks: blocks.len() as u64,
        chunks,
    };
    manifest.validate(Default::default()).unwrap();
    lab.write("archive/manifest.rlp", manifest.encode());
    manifest
}

fn replay(lab: &Lab, manifest: &ae_chain::interchange::Manifest) {
    replay_with(lab, manifest, configuration());
}
pub(super) fn replay_with(lab: &Lab, manifest: &ae_chain::interchange::Manifest, value: Value) {
    let configuration = Configuration::from_value(value).unwrap();
    let mut import = start_replay(lab, &configuration);
    import.step(2, u64::MAX / 2).unwrap();
    assert_eq!(import.progress().blocks, 2);
    drop(import);
    let import = start_replay(lab, &configuration);
    finish_replay(lab, manifest, &configuration, import);
}

fn finish_replay(
    lab: &Lab,
    manifest: &ae_chain::interchange::Manifest,
    configuration: &Configuration,
    mut import: ae_node::application::import::Import,
) {
    let mut steps = 0;
    while import.progress().phase != ae_storage::replay::Phase::Complete {
        assert!(steps < 100);
        import.step(2, u64::MAX / 2).unwrap();
        steps += 1;
    }
    let database = import.finish().unwrap();
    let view = database.view().unwrap();
    assert_eq!(view.status().tip, Some(manifest.anchor));
    assert_eq!(
        view.require_record(manifest.anchor).unwrap().roots,
        manifest.roots
    );
    drop(view);
    drop(database);
    let opened = prepared(lab, configuration.user_map().clone())
        .unwrap()
        .open("imported", Default::default())
        .unwrap();
    assert_eq!(balances(opened.chain().database()).0, 4);
}

fn start_replay(lab: &Lab, configuration: &Configuration) -> ae_node::application::import::Import {
    use ae_node::application::{self, import};
    let context = Arc::new(
        Context::new(Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap(),
    );
    import::Prepared::load(
        configuration,
        context,
        &Specification::from_value(&profile::default_value()).unwrap(),
        application::Options::new(
            lab.0.clone(),
            "imported".into(),
            ae_node::http::DryRunConfig::new("unused".into(), lab.0.join("dry-run")),
        ),
        "archive",
        Default::default(),
    )
    .unwrap()
    .start()
    .unwrap()
}

#[tokio::test]
async fn archive_resume_uses_configured_reward_delay_and_protocol_beneficiaries() {
    let lab = Lab::new();
    inputs(&lab);
    let recipient = api::encode(ApiType::AccountPubkey, &[67; 32]);
    let mut value = configuration();
    value["mining"] = json!({"beneficiary_reward_delay":2});
    value["chain"]["protocol_beneficiaries"] = json!([format!("{recipient}:250:6:6")]);
    let open = prepared(&lab, value.clone())
        .unwrap()
        .open("chain", Default::default())
        .unwrap();
    let db = open.chain().database().clone();
    let running = node::Prepared::new(open, Default::default())
        .unwrap()
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let payouts = |db: &ae_storage::Database| {
        let view = db.view().unwrap();
        let trees = view
            .trees(view.status().tip.unwrap(), Default::default())
            .unwrap();
        [42, 67].map(|byte| {
            trees
                .accounts
                .lookup(AccountPublicKey([byte; 32]))
                .unwrap()
                .map(|a| a.balance().to_u64().unwrap())
        })
    };
    key(&handle).await;
    key(&handle).await;
    let pending = payouts(&db);
    key(&handle).await;
    let first = payouts(&db);
    key(&handle).await;
    let second = payouts(&db);
    let manifest = archive(&lab, &db);
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    drop((handle, exit, db));

    // The split uses the older beneficiary's protocol. The first pair
    // starts at genesis, the next at the Ceres key at height one.
    assert_eq!(pending, [None, None]);
    assert_eq!(first, [Some(1_000_000_000_000_000_000), None]);
    assert_eq!(
        second,
        [
            Some(1_750_000_000_000_000_000),
            Some(250_000_000_000_000_000)
        ]
    );

    // A wrong delay fails at the first payout. A wrong allocation fails
    // one key later. Each failure must leave the last valid prefix resumable.
    let mut late = value.clone();
    late["mining"]["beneficiary_reward_delay"] = json!(3);
    let mut import = start_replay(&lab, &Configuration::from_value(late).unwrap());
    import.step(2, u64::MAX / 2).unwrap();
    import.step(1, u64::MAX / 2).unwrap();
    assert_eq!(import.progress().blocks, 3);
    let err = import.step(1, u64::MAX / 2).unwrap_err();
    assert_eq!(err.phase, "import execution");
    assert_eq!(import.progress().blocks, 3);
    drop(import);

    let mut disabled = value.clone();
    disabled["chain"]["protocol_beneficiaries_enabled"] = json!(false);
    let mut import = start_replay(&lab, &Configuration::from_value(disabled).unwrap());
    assert_eq!(import.progress().blocks, 3);
    import.step(1, u64::MAX / 2).expect("reward at key three");
    assert_eq!(import.progress().blocks, 4);
    let err = import.step(1, u64::MAX / 2).unwrap_err();
    assert_eq!(err.phase, "import execution");
    assert_eq!(import.progress().blocks, 4);
    drop(import);

    let config = Configuration::from_value(value).unwrap();
    let import = start_replay(&lab, &config);
    assert_eq!(import.progress().blocks, 4);
    finish_replay(&lab, &manifest, &config, import);
    let reopened = prepared(&lab, config.user_map().clone())
        .unwrap()
        .open("imported", Default::default())
        .unwrap();
    assert_eq!(payouts(reopened.chain().database()), second);
}
