use super::custom_forks::{archive, balances, captured, key, prepared, replay_with};
use super::*;
use ae_node::configuration::presets::{Error, Limits};
use ae_protocol::Protocol;

fn configuration(prefunded: bool) -> Value {
    let mut value = json!({
        "fork_management":{"network_id":"ae_noncustom_fork_allocations"},
        "system":{"offline_mode":true},
        "chain":{"hard_forks":{"1":0,"2":1,"3":2,"4":3,"6":4},
            "consensus":{"0":{"type":"on_demand"}}}
    });
    if prefunded {
        value["system"]["custom_prefunded_accs_file"] = json!("alloc.json");
    }
    value
}
fn inputs(lab: &Lab) {
    let genesis = std::fs::read(lab.0.join("alloc.json")).unwrap();
    lab.write("data/aecore/.genesis/accounts_test.json", genesis);
    let b = api::encode(ApiType::AccountPubkey, &[77; 32]);
    let z = api::encode(ApiType::AccountPubkey, &[78; 32]);
    lab.write(
        "data/aecore/.minerva/accounts_test.json",
        format!("{{\"{b}\":2,\"{b}\":3}}"),
    );
    lab.write(
        "data/aecore/.fortuna/accounts_test.json",
        format!("{{\"{b}\":5}}"),
    );
    lab.write(
        "data/aecore/.lima/accounts_test.json",
        format!("{{\"{b}\":6}}"),
    );
    lab.write(
        "data/aecore/.lima/extra_accounts_test.json",
        format!("{{\"{b}\":41,\"{z}\":0}}"),
    );
    lab.write(
        "data/aecore/.lima/contracts_test.json",
        include_bytes!("../../../../ae-chain/data/uat_lima_contracts.json"),
    );
}

#[tokio::test]
async fn numeric_forks_apply_prefunded_or_default_files_and_lima_contracts_once() {
    for prefunded in [false, true] {
        let lab = Lab::new();
        inputs(&lab);
        let config = configuration(prefunded);
        let prepared = prepared(&lab, config.clone()).unwrap();
        assert!(prepared.custom_forks().is_empty());
        assert_eq!(prepared.preset_forks().len(), 3);
        let deployment = prepared.preset_forks()[&Protocol::Lima].contracts[0].clone();
        let opened = prepared.open("chain", Default::default()).unwrap();
        let database = opened.chain().database().clone();
        let mut running = node::Prepared::new(opened, Default::default())
            .unwrap()
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        // Future reads must use the captured inputs even after files change.
        for name in [
            ".minerva/accounts_test.json",
            ".fortuna/accounts_test.json",
            ".lima/accounts_test.json",
            ".lima/extra_accounts_test.json",
            ".lima/contracts_test.json",
        ] {
            lab.write(&format!("data/aecore/{name}"), b"{}");
        }
        let mut states = vec![];
        for _ in 0..4 {
            key(&handle).await;
            states.push(balances(&database));
        }
        let (contract, contract_account, owner) = {
            let view = database.view().unwrap();
            let tip = view.status().tip.unwrap();
            let trees = view.trees(tip, Default::default()).unwrap();
            (
                trees
                    .contracts
                    .lookup(deployment.key, Default::default())
                    .unwrap()
                    .is_some(),
                trees
                    .accounts
                    .lookup(AccountPublicKey(deployment.key))
                    .unwrap(),
                trees.accounts.lookup(AccountPublicKey::ZERO).unwrap(),
            )
        };
        let manifest = archive(&lab, &database);
        let listeners = running
            .listen_http_group(
                vec![ae_node::http::Config {
                    listen: ([127, 0, 0, 1], 0).into(),
                    target: ae_node::http::Target::Rosetta,
                    groups: ["Block".into()].into(),
                    timeout: Duration::from_secs(5),
                    ..Default::default()
                }],
                Some(ae_node::http::DryRunConfig::new(
                    env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
                    lab.0.join("dry-run"),
                )),
            )
            .await
            .unwrap();
        let (code, body) = post(listeners[0].status().address).await;
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        drop((handle, exit, database));
        assert_eq!(code, 200, "{body}");
        let operations: Vec<_> = body["block"]["transactions"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|t| t["operations"].as_array().unwrap())
            .filter(|o| o["type"] == "Chain.amount")
            .map(|o| {
                (
                    o["account"]["address"].as_str().unwrap().to_owned(),
                    o["amount"]["value"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        let primary = if prefunded {
            payer().public_key()
        } else {
            AccountPublicKey([77; 32])
        };
        assert_eq!(
            operations,
            vec![
                (
                    api::encode(ApiType::AccountPubkey, &primary.0),
                    if prefunded {
                        "1000000000000000000"
                    } else {
                        "6"
                    }
                    .to_owned()
                ),
                (api::encode(ApiType::AccountPubkey, &[77; 32]), "41".into()),
                (api::encode(ApiType::AccountPubkey, &[78; 32]), "0".into()),
                (
                    api::encode(ApiType::AccountPubkey, &deployment.key),
                    deployment.amount.to_u64().unwrap().to_string()
                ),
            ]
        );
        for (i, (height, values, _)) in states.iter().enumerate() {
            assert_eq!(*height, i as u64 + 1);
            let payer = if prefunded {
                (2 + i.min(2) as u64) * 1_000_000_000_000_000_000
            } else {
                1_000_000_000_000_000_000
            };
            let recipient = if prefunded {
                if i < 2 { None } else { Some(41.into()) }
            } else {
                Some([5, 10, 57, 57][i].into())
            };
            assert_eq!(
                values,
                &vec![Some(payer.into()), recipient, (i >= 2).then(|| 0.into())]
            );
        }
        assert_eq!(states[2].2, states[3].2);
        assert!(contract);
        assert_eq!(contract_account.unwrap().balance(), &deployment.amount);
        assert_eq!(owner.unwrap().nonce(), &deployment.nonce);
        inputs(&lab);
        replay_with(&lab, &manifest, config);
    }
}

async fn post(address: std::net::SocketAddr) -> (u16, Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    within(async {
        let body=json!({"network_identifier":{"blockchain":"aeternity","network":"ae_noncustom_fork_allocations"},"block_identifier":{"index":2}}).to_string();
        let mut socket=tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("POST /block HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        let mut bytes=vec![];socket.take(1<<20).read_to_end(&mut bytes).await.unwrap();
        let mut headers=[httparse::EMPTY_HEADER;64];let mut response=httparse::Response::new(&mut headers);
        let end=response.parse(&bytes).unwrap().unwrap();
        (response.code.unwrap(),serde_json::from_slice(&bytes[end..]).unwrap())
    }).await
}

#[test]
fn numeric_preset_inputs_bind_overrides_and_preserve_canonical_public_identity() {
    for network in [b"ae_mainnet".as_slice(), b"ae_uat"] {
        let lab = Lab::new();
        fork_presets::write(&lab.0.join("data"), network);
        let value = json!({"fork_management":{"network_id":std::str::from_utf8(network).unwrap()}});
        let original = captured(&lab, value.clone(), Default::default()).unwrap();
        assert!(original.presets().is_empty() && original.allocations().is_empty());
        let name = if network == b"ae_mainnet" {
            "accounts.json"
        } else {
            "accounts_uat.json"
        };
        lab.write(&format!("data/aecore/.minerva/{name}"), b"{}");
        let changed = captured(&lab, value.clone(), Default::default()).unwrap();
        assert_eq!(changed.presets()[&Protocol::Minerva], Default::default());
        std::fs::remove_file(lab.0.join(format!("data/aecore/.fortuna/{name}"))).unwrap();
        assert!(matches!(
            captured(&lab, value, Default::default()),
            Err(Error::Io { .. })
        ));
    }
    let lab = Lab::new();
    inputs(&lab);
    let first = prepared(&lab, configuration(false)).unwrap();
    let fingerprint = first.execution().fingerprint();
    drop(first.open("chain", Default::default()).unwrap());
    let file = "data/aecore/.fortuna/accounts_test.json";
    let original = std::fs::read(lab.0.join(file)).unwrap();
    lab.write(file, [b" \n".as_slice(), &original, b"\n"].concat());
    assert_eq!(
        prepared(&lab, configuration(false))
            .unwrap()
            .execution()
            .fingerprint(),
        fingerprint
    );
    lab.write(file, b"{}");
    let changed = prepared(&lab, configuration(false)).unwrap();
    assert_ne!(changed.execution().fingerprint(), fingerprint);
    assert!(changed.open("chain", Default::default()).is_err());
    inputs(&lab);
    assert!(matches!(
        captured(
            &lab,
            configuration(false),
            Limits {
                contracts: 0,
                ..Default::default()
            }
        ),
        Err(Error::Limit)
    ));
    let opened = prepared(&lab, configuration(false))
        .unwrap()
        .open("chain", Default::default())
        .unwrap();
    let mut rules = opened.pow_rules(1, Default::default());
    rules.preset_forks.clear();
    let failure = pow::Prepared::try_new(opened, rules, Default::default(), Default::default())
        .err()
        .unwrap();
    assert!(matches!(failure.error, pow::Error::Binding));
}

#[test]
fn hardcoded_lima_contract_files_match_native_ordered_loading() {
    use ae_chain::forks::Deployment;
    use ae_node::configuration::forks::contracts;
    use ae_protocol::contracts::Version;
    use ae_types::Unsigned;
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../fixtures/erlang_lima_preset_contracts.json"
    ))
    .unwrap();
    let mut accepted = 0;
    let mut boundaries = 0;
    let mut rejected = 0;
    for row in &rows {
        let input = &row["input"];
        let result = contracts::decode(
            input["source"].as_str().unwrap().as_bytes(),
            Default::default(),
        );
        let native = &row["result"];
        if input["boundary"] == true {
            // Erlang's raw loader admits signed, unbounded integers. Rust's
            // execution types require unsigned amounts/nonces and u16 versions.
            assert_eq!(native["ok"], true);
            assert!(result.is_err(), "{}", input["name"]);
            boundaries += 1;
        } else if native["ok"] == false {
            assert!(result.is_err(), "{}", input["name"]);
            rejected += 1;
        } else {
            let expected: Vec<_> = native["contracts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| {
                    let binary = |field: &str| hex::decode(c[field].as_str().unwrap()).unwrap();
                    Deployment {
                        key: binary("key").try_into().unwrap(),
                        nonce: Unsigned::from_decimal(c["nonce"].as_str().unwrap()).unwrap(),
                        amount: Unsigned::from_decimal(c["amount"].as_str().unwrap()).unwrap(),
                        version: Version {
                            vm: c["vm"].as_u64().unwrap() as u16,
                            abi: c["abi"].as_u64().unwrap() as u16,
                        },
                        code: binary("code"),
                        calldata: binary("calldata"),
                    }
                })
                .collect();
            let actual = result.unwrap();
            assert_eq!(actual, expected, "{}", input["name"]);
            let network = ae_protocol::NetworkProfile::custom(
                b"preset_event_order".to_vec(),
                vec![
                    ae_protocol::Activation {
                        height: 0,
                        protocol: Protocol::Roma,
                    },
                    ae_protocol::Activation {
                        height: 1,
                        protocol: Protocol::Lima,
                    },
                ],
            )
            .unwrap();
            let presets = [(
                Protocol::Lima,
                ae_chain::forks::Migration {
                    allocations: Default::default(),
                    contracts: actual,
                },
            )]
            .into();
            let events = ae_chain::rosetta::fork_events_with_presets(
                &network,
                &Default::default(),
                &presets,
                0,
                Default::default(),
            )
            .unwrap();
            assert_eq!(
                events,
                expected
                    .iter()
                    .map(|c| ae_chain::rosetta::BlockEvent::Fork {
                        account: AccountPublicKey(c.key),
                        amount: c.amount.clone(),
                    })
                    .collect::<Vec<_>>(),
                "{}",
                input["name"]
            );
            accepted += 1;
        }
    }
    assert_eq!((accepted, boundaries, rejected), (12, 6, 17));
}

#[test]
fn preset_capture_includes_community_forks_and_shared_file_budgets() {
    let lab = Lab::new();
    inputs(&lab);
    let files = [
        ".minerva/accounts_test.json",
        ".fortuna/accounts_test.json",
        ".lima/accounts_test.json",
        ".lima/extra_accounts_test.json",
        ".lima/contracts_test.json",
    ];
    let bytes = files
        .iter()
        .map(|name| {
            std::fs::metadata(lab.0.join("data/aecore").join(name))
                .unwrap()
                .len() as usize
        })
        .sum();
    let limits = Limits {
        bytes,
        accounts: 6,
        contracts: 1,
        ..Default::default()
    };
    assert_eq!(
        captured(&lab, configuration(false), limits)
            .unwrap()
            .presets()
            .len(),
        3
    );
    for smaller in [
        Limits {
            bytes: bytes - 1,
            ..limits
        },
        Limits {
            accounts: 5,
            ..limits
        },
        Limits {
            contracts: 0,
            ..limits
        },
    ] {
        assert!(matches!(
            captured(&lab, configuration(false), smaller),
            Err(Error::Limit)
        ));
    }
    let mut config = configuration(false);
    config["chain"]["hard_forks"] = json!({"1":0});
    config["fork_management"]["fork"] = json!({"enabled":true,"signalling_start_height":5,"signalling_end_height":10,"signalling_block_count":4,"info_field":17,"version":4});
    let loaded = captured(&lab, config.clone(), Default::default()).unwrap();
    assert!(loaded.allocations().is_empty());
    assert_eq!(loaded.presets().len(), 1);
    assert_eq!(loaded.presets()[&Protocol::Lima].contracts.len(), 1);
    config["fork_management"]["fork"]["version"] = json!(3);
    let loaded = captured(&lab, config, Default::default()).unwrap();
    assert_eq!(loaded.presets().len(), 1);
    assert_eq!(
        loaded.presets()[&Protocol::Fortuna].allocations.accounts,
        vec![(AccountPublicKey([77; 32]), 5.into())]
    );
    assert!(loaded.presets()[&Protocol::Fortuna].contracts.is_empty());
}
