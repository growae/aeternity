use super::*;
use crate::channel::{authentication::UpdateSigners, pin::Bounds};
use ae_codec::headers::{Header, HeaderMode};

fn verify(
    verifier: &Verifier<'_, Otp26>,
    view: &View<Memory>,
    signed: &Signed,
    row: &J,
    genesis: Hash256,
) -> Result<crate::channel::authentication::Verified, AuthError> {
    match row["type"].as_str().unwrap() {
        "offchain" => verifier.verify_offchain(
            view,
            signed,
            bytes(&row["channel_key"]).try_into().unwrap(),
            UpdateSigners::Both,
        ),
        "create" => verifier.verify_created(
            view,
            signed,
            &genesis.0,
            &Bounds {
                not_newer_than: 0.into(),
                not_older_than: 10.into(),
            },
        ),
        other => panic!("unexpected authorization {other}"),
    }
}

#[test]
fn original_time_and_height_authorization_tracks_top_changes_without_caching_stale_inputs() {
    let native: J = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_channel_auth_environment.json"
    ))
    .unwrap();
    let rows = native["runs"].as_array().unwrap();
    let profiles = native["profiles"].as_array().unwrap();
    assert_eq!(rows.len(), 44);
    assert_eq!(profiles.len(), 2);
    let mut comparisons = 0;
    let mut before_event_differences = 0;
    for profile in profiles {
        let configured = configured_profile(profile);
        for row in rows {
            let signed_bytes = bytes(&row["signed"]);
            let signed = Signed::decode(&signed_bytes).unwrap();
            let accounts = tree(field(&row["before"], "accounts"));
            let contracts = tree(field(&row["before"], "contracts"));
            let channels = tree(field(&row["before"], "channels"));
            let trees = Trees {
                accounts: Accounts::from_root(accounts.root_hash(), accounts.store().clone())
                    .unwrap(),
                contracts: Contracts::from_root(contracts.root_hash(), contracts.store().clone())
                    .unwrap(),
                channels: ae_state::channels::Channels::from_root(
                    channels.root_hash(),
                    channels.store().clone(),
                )
                .unwrap(),
                calls: Default::default(),
                names: Default::default(),
                oracles: Default::default(),
            };
            assert_eq!(
                Roots::of(&trees).state.hash().0.as_slice(),
                bytes(field(&row["before"], "root"))
            );
            let mut db = Memory::default();
            let mut hashes = Vec::new();
            for raw in row["headers"].as_array().unwrap() {
                let header = Header::decode(&bytes(raw), HeaderMode::ProofOfWork).unwrap();
                let hash = header.hash().unwrap();
                if let Header::Key(key) = &header {
                    db.put(
                        repo::key(repo::KEYS, key.common.height.to_be_bytes()),
                        hash.0.to_vec(),
                    );
                }
                let block = match header {
                    Header::Key(key) => Block::Key(key),
                    Header::Micro(header) => Block::Micro(MicroBlock {
                        header,
                        transactions: vec![],
                        proof: None,
                    }),
                };
                // Native header roots are checked above. Publishing must leave
                // the actual captured bytes/hash unchanged.
                assert_eq!(publish(&mut db, block, &trees), hash);
                db.put(repo::key(repo::CANONICAL, hash.0), vec![]);
                hashes.push(hash);
            }
            let genesis = hashes[0];
            initialize(&mut db, genesis, genesis);
            let captured = View::load(db.clone()).unwrap();
            let original = db.data.clone();
            let verifier = Verifier {
                identity: captured.identity(),
                execution: &configured,
                block_gas_limit: &6_000_000.into(),
                limits: Default::default(),
                control: None,
            };
            for step in row["steps"].as_array().unwrap() {
                let top = Hash256(bytes(&step["top"]).try_into().unwrap());
                assert!(hashes.contains(&top));
                let mut selected = db.clone();
                selected.top(top);
                if step["fresh"]["kind"] == "source_failure" {
                    selected.remove(&repo::key(repo::RECORDS, top.0));
                }
                let before = selected.data.clone();
                let view = View::load(selected.clone()).unwrap();
                let actual = verify(&verifier, &view, &signed, row, genesis);
                let kind = match &actual {
                    Ok(verified) => {
                        assert_eq!(verified.top, top);
                        assert_eq!(verified.height, u64::from(top == hashes[2]));
                        assert_eq!(
                            verified.protocol,
                            Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap()
                        );
                        "ok"
                    }
                    Err(AuthError::Rejected(_)) => "rejected",
                    Err(AuthError::Selection(crate::dry_run::Error::StateGarbageCollected)) => {
                        "source_failure"
                    }
                    other => panic!(
                        "unexpected {}/{}/{}/{} at {}: {other:?}",
                        row["protocol"], row["abi"], row["field"], row["type"], step["label"]
                    ),
                };
                assert_eq!(
                    kind, step["fresh"]["kind"],
                    "{}/{}/{}/{} at {}: {actual:?}",
                    row["protocol"], row["abi"], row["field"], row["type"], step["label"]
                );
                if step["cached"]["kind"] != step["fresh"]["kind"] {
                    assert!(matches!(
                        step["label"].as_str(),
                        Some("micro_before_event" | "rollback_before_event")
                    ));
                    // Native notification lag is observable. Rust deliberately
                    // binds fresh state instead of recreating that stale window.
                    assert_ne!(kind, step["cached"]["kind"]);
                    before_event_differences += 1;
                } else {
                    assert_eq!(kind, step["cached"]["kind"]);
                }
                // A job that already captured the old snapshot remains bound
                // to it, including after rollback or missing current state.
                assert_eq!(
                    verify(&verifier, &captured, &signed, row, genesis)
                        .unwrap()
                        .top,
                    genesis
                );
                assert_eq!(selected.data, before);
                assert_eq!(db.data, original);
                assert_eq!(signed.encode(), signed_bytes);
                comparisons += 1;
            }
        }
    }
    assert_eq!(comparisons, 792);
    assert_eq!(before_event_differences, 132);
}
