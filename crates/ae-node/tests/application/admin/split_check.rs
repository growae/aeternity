use super::*;
use ae_chain::split_check::{MAINNET_ACCOUNT, TESTNET_ACCOUNT};
use ae_node::{
    application::{self, command::Command as OperatorCommand},
    bootstrap::configured,
    configuration::{application_input::Snapshot, execution::Specification},
};
use futures_util::FutureExt;
use std::{collections::BTreeMap, ffi::OsString, panic::AssertUnwindSafe, path::Path};

fn lab(persist: bool) -> Lab {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["chain"]["persist"] = json!(persist);
    // Separate genesis funding from an explicitly empty custom Fortuna fork.
    // The shared Lab override would otherwise allocate the same100 again.
    config["system"]
        .as_object_mut()
        .unwrap()
        .remove("custom_prefunded_accs_file");
    config["chain"]["hard_forks"] = json!({
        "1":{"height":0,"accounts_file":lab.0.join("alloc.json")},
        "3":{"height":1}
    });
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    lab.write(
        "alloc.json",
        &json!({MAINNET_ACCOUNT:100,TESTNET_ACCOUNT:0}),
    );
    file(&lab, "2");
    lab
}
fn file(lab: &Lab, delay: &str) {
    std::fs::write(lab.0.join("reward_delay.config"), format!(
        "[{{aecore,[{{delay_value,{delay}}},{{beneficiary_reward_delay,{{'$value',\"$env(delay_value)\"}}}}]}}]."
    )).unwrap();
}
fn args(lab: &Lab) -> ae_node::application::command::Arguments {
    let OperatorCommand::Run(args) = OperatorCommand::parse(
        lab.command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("reward_delay")]),
    )
    .unwrap() else {
        panic!("run expected");
    };
    *args
}
fn environment(lab: &Lab) -> BTreeMap<OsString, OsString> {
    BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())])
}
fn capture(lab: &Lab) -> Snapshot {
    args(lab)
        .capture_operator(
            &lab.0,
            &environment(lab),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap()
}
fn stage(lab: &Lab, snapshot: &Snapshot) -> Result<application::Plan, application::Error> {
    args(lab).stage_with_operator(
        &lab.0,
        &environment(lab),
        Path::new(env!("CARGO_BIN_EXE_ae-node")),
        snapshot,
    )
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}
async fn invoke(path: &Path, words: &[&str]) -> ae_node::admin::Response {
    let arguments = ae_node::admin::Arguments::parse(
        [OsString::from("--socket"), path.as_os_str().to_owned()]
            .into_iter()
            .chain(words.iter().map(|word| OsString::from(*word))),
    )
    .unwrap();
    within(ae_node::admin::execute(arguments)).await.unwrap()
}
#[tokio::test]
async fn configured_split_check_socket_uses_delay_two_and_preserves_chain_and_joined_owners() {
    for persist in [false, true] {
        let lab = lab(persist);
        let snapshot = capture(&lab);
        assert!(
            !snapshot
                .retained_only()
                .contains(&("aecore", "beneficiary_reward_delay"))
        );
        let plan = stage(&lab, &snapshot).unwrap();
        assert_eq!(plan.genesis().settings().reward_delay(), 2);
        let mut running = plan.open().unwrap().launch().unwrap();
        let parent = running.handle();
        let directory = socket::Directory::new();
        let path = directory.path();
        let mut server = None;
        let mut listeners = vec![];
        let outcome = AssertUnwindSafe(async {
            listeners = within(running.start_http()).await.unwrap();
            // Actual configured command ownership; no Cuckoo worker or external
            // miner is invoked by these four on-demand key commands.
            let done = within(
                parent
                    .commands()
                    .unwrap()
                    .client
                    .submit(ae_sync::chain::on_demand::control::Command::Blocks {
                        count: 4,
                        kind: ae_sync::chain::on_demand::control::Kind::Key,
                    })
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert!(
                done.result.as_ref().unwrap().command.result.is_ok(),
                "{done:?}"
            );
            drop(done);
            server = Some(
                ae_node::admin::Listener::bind(&path)
                    .unwrap()
                    .start(parent.clone()),
            );
            let database = running.storage().database();
            let before = database.view().unwrap().status();
            let cursor = database.events().cursor();
            let retained = database.view().unwrap().retention().unwrap();
            // Native grant chooses the first beneficiary header's protocol.
            // Key3 pays height1 with Roma genesis as first header: no dev split.
            // Key4 pays height2 with Fortuna key1 as first:109/1000 of1 AE.
            // The diagnostic balance H2 must still return the earlier100.
            {
                let view = database.view().unwrap();
                let trees = view
                    .trees(view.status().tip.unwrap(), Default::default())
                    .unwrap();
                let main: [u8; 32] = ae_codec::api::decode(MAINNET_ACCOUNT)
                    .unwrap()
                    .1
                    .try_into()
                    .unwrap();
                assert_eq!(
                    main,
                    [
                        172, 241, 128, 85, 116, 104, 119, 143, 197, 105, 4, 192, 224, 207, 200,
                        138, 230, 84, 111, 38, 89, 33, 239, 21, 201, 183, 185, 209, 19, 60, 109,
                        136
                    ]
                );
                assert_eq!(
                    trees
                        .accounts
                        .lookup(ae_types::AccountPublicKey(main))
                        .unwrap()
                        .unwrap()
                        .balance(),
                    &109_000_000_000_000_100u64.into()
                );
            }
            for (words, expected) in [
                (vec!["split-check", "balance-mainnet", "2"], "100"),
                (vec!["split-check", "balance-testnet", "2"], "0"),
                (vec!["split-check", "balance", "2", MAINNET_ACCOUNT], "100"),
                (vec!["split-check", "rewards", "3"], "0"),
                (vec!["split-check", "run-mainnet", "3"], "false"),
                (vec!["split-check", "run-testnet", "3"], "true"),
                // This nonempty range distinguishes delay2 from default180.
                (vec!["split-check", "rewards", "4"], "109000000000000000"),
            ] {
                let response = invoke(&path, &words).await;
                assert!(response.success, "{words:?}: {}", response.text);
                assert_eq!(response.text, expected, "{words:?}");
            }
            let payload = ae_codec::api::decode(MAINNET_ACCOUNT).unwrap().1;
            let foreign = ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash, &payload);
            assert_eq!(
                invoke(&path, &["split-check", "balance", "2", &foreign])
                    .await
                    .text,
                "100"
            );
            for (words, expected) in [
                (
                    vec!["split-check", "balance", "2", "bad"],
                    "Split check identifier is invalid",
                ),
                (
                    vec!["split-check", "balance", "99", "bad"],
                    "Split check requires a selected key block at height 100",
                ),
                (
                    vec!["split-check", "rewards", "2"],
                    "Split check reward range is invalid",
                ),
                (
                    vec!["split-check", "rewards", "3", "-t", "0"],
                    "Admin request timed out",
                ),
            ] {
                let response = invoke(&path, &words).await;
                assert!(!response.success);
                assert_eq!(response.text, format!("{expected}\n"));
            }
            assert_eq!(database.view().unwrap().status(), before);
            assert_eq!(database.view().unwrap().retention().unwrap(), retained);
            assert_eq!(database.events().cursor(), cursor);
        })
        .catch_unwind()
        .await;
        // Attempt both joins before propagating any test or cleanup assertion.
        let server_exit = if let Some(server) = server {
            server.stop_accepting();
            Some(tokio::time::timeout(Duration::from_secs(10), server.join()).await)
        } else {
            None
        };
        let app_exit = tokio::time::timeout(Duration::from_secs(10), running.shutdown()).await;
        if let Some(result) = server_exit {
            result.unwrap().unwrap();
        }
        assert!(app_exit.unwrap().unwrap().status().joined);
        assert!(parent.status().joined && !parent.status().running);
        assert!(listeners.iter().all(|listener| listener.status().joined));
        assert!(!path.exists());
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}

fn check_pow_binding(lab: &Lab, plan: &application::Plan) {
    let trees = ae_state::Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let open = configured::Prepared::load(
        &plan.configuration().resolved(),
        None,
        &lab.0,
        &trees,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("delay-binding", Default::default())
    .unwrap();
    let rules = open.pow_rules(3000, Default::default());
    assert_eq!(rules.reward_delay, 2);
    let mut changed = rules.clone();
    changed.reward_delay = 3;
    let Err(failure) =
        configured::pow::Prepared::try_new(open, changed, Default::default(), Default::default())
    else {
        panic!("unbound delay accepted");
    };
    assert!(matches!(failure.error, configured::pow::Error::Binding));
    let recovered =
        configured::pow::Prepared::new(failure.open, rules, Default::default(), Default::default())
            .unwrap();
    assert_eq!(recovered.rules().reward_delay, 2);
}
#[test]
fn reward_delay_snapshot_binding_and_preopen_refusal_keep_canonical_identity() {
    let lab = lab(true);
    let snapshot = capture(&lab);
    let old = stage(&lab, &snapshot).unwrap();
    check_pow_binding(&lab, &old);
    let identity = old
        .genesis()
        .settings()
        .identity(
            old.genesis().trees().roots().hash(),
            old.execution().fingerprint(),
        )
        .unwrap();
    file(&lab, "3");
    assert_eq!(
        stage(&lab, &snapshot)
            .unwrap()
            .genesis()
            .settings()
            .reward_delay(),
        2
    );
    let changed = stage(&lab, &capture(&lab)).unwrap();
    assert_eq!(changed.genesis().settings().reward_delay(), 3);
    assert_eq!(
        changed
            .genesis()
            .settings()
            .identity(
                changed.genesis().trees().roots().hash(),
                changed.execution().fingerprint()
            )
            .unwrap(),
        identity
    );
    let prepared = old.clone().open().unwrap();
    let storage = prepared.storage().clone();
    let status = storage.database().view().unwrap().status();
    assert!(
        matches!(changed.clone().bind(&storage), Err(error) if error.phase == "database binding")
    );
    assert!(old.clone().bind(&storage).is_ok());
    file(&lab, "1");
    assert!(stage(&lab, &capture(&lab)).is_err());
    assert_eq!(storage.database().view().unwrap().status(), status);
    // Rebinding a retained owner is distinct from a deliberate cold open with
    // new consensus settings. Neither changes canonical database identity.
    drop(prepared);
    drop(storage);
    let reopened = changed.open().unwrap();
    assert_eq!(reopened.configured().chain().identity(), &identity);
    assert_eq!(reopened.configured().chain().settings().reward_delay(), 3);
}
