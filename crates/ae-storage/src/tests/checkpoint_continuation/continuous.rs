use super::*;
use ae_tx::TransactionKind::*;
use std::collections::{BTreeSet, HashMap};

mod anchored;
mod expiry;
mod gas;
mod mixed;
mod mixed_prefixes;
mod receipts;
mod recovery;
mod spend_windows;

macro_rules! segment {
    ($file:literal, $digest:literal) => {
        (concat!("tests/fixtures/", $file, ".json"), $digest)
    };
}

const SEGMENTS: [(&str, &str); 30] = [
    segment!(
        "erlang_mainnet_rewards",
        "96819f7daa555628d5b5119ce4559ce9b1777cf8e4921dd62520fbe7a826740d"
    ),
    segment!(
        "erlang_mainnet_naming",
        "09653cd839303f2aecda14154ca1409913930de8671ca4badfa5e31744f1370c"
    ),
    segment!(
        "erlang_mainnet_channel_prefix",
        "37928167e01b86e64424b31e1568f90c4debefc69704664abaa03ac59f165b2f"
    ),
    segment!(
        "mainnet_checkpoint_continuation",
        "c6832a7f19bdf14f40428582bb3201ae50c3ec0e12a5547747c87416739b18c4"
    ),
    segment!(
        "mainnet_checkpoint_aevm",
        "55c063c196b90986a4411806e26e71dc5da657eb86a3a3e1b934c58fcbe1a14c"
    ),
    segment!(
        "mainnet_checkpoint_oracles",
        "4043855e056a8149d086180f5d6c959ee781f75764fea3900660b2c5ff2b97f6"
    ),
    segment!(
        "mainnet_checkpoint_4714",
        "4ac85a5af68c932373188153da69acbe1064ea39cc002f1337fd56eb520e7795"
    ),
    segment!(
        "mainnet_checkpoint_5214",
        "f5003bfee0d16ec0e3dc48546b1aa58a5b405acc7126e11441c1e1a81741fb2d"
    ),
    segment!(
        "mainnet_checkpoint_5714",
        "b5cbe2128d18d14adb45d8f094eb7052f0d75abd73f3c71d81f6a41e3c72b2cd"
    ),
    segment!(
        "mainnet_checkpoint_6114",
        "a8b2ff3d8048348e436414837ad0fd73dd2f45690de74e5c46dd4d4ec8339bb7"
    ),
    segment!(
        "mainnet_checkpoint_6614",
        "bc1570bb7962be8706cbdcdbc8d393af6ca8f058f5300e131f25f873d6bbce08"
    ),
    segment!(
        "mainnet_checkpoint_6998",
        "a105c46367922c95cb0963b18c92a8fe98b244f1a27ee49962a59e6a5efde206"
    ),
    segment!(
        "mainnet_checkpoint_7013",
        "29298920cd393919dc936552ff03f4d4573f3609c8974ebcbe9157b77b14f822"
    ),
    segment!(
        "mainnet_checkpoint_7029",
        "5f17375527a2b7267b9ee4b40be9a63677eb48cf6b96898da4fb26e85b3140a2"
    ),
    segment!(
        "mainnet_checkpoint_7045",
        "3c5eef45dff292fd245ea2cbd6bab8b109afb7afbda0bbd70fc5cb9bfac63f87"
    ),
    segment!(
        "mainnet_checkpoint_7061",
        "c688c00854c4ff91edf93a9e5f48fe7074d32bdba025bede5e921b6a1aabd38f"
    ),
    segment!(
        "mainnet_checkpoint_7077",
        "886ffa78c60e8a2ed4ecdf20b49398ee600e067d3b605a3a64d330e592fc95c5"
    ),
    segment!(
        "mainnet_checkpoint_7093",
        "66e994fd4f85dfe80a59e3d16e7de1ea707e46247573c6c533e37bf8e3e74a76"
    ),
    segment!(
        "mainnet_checkpoint_7102",
        "5109330afc1d5ce94b49ade4760e38d5630a58ee21050c9e8dc5a99e455b010b"
    ),
    segment!(
        "mainnet_checkpoint_7106",
        "11eb3a07399e116d46a16071a89a9b541d39e18e7c1234736c960a41f419db18"
    ),
    segment!(
        "mainnet_checkpoint_7108",
        "49fb18cf7763c01fc7d45f11e71695d6a6a6057ab6a3621baef2b920fa06b569"
    ),
    segment!(
        "mainnet_checkpoint_7118",
        "ca5fea38735e691f65866d1ddebb486a41c2fd29c5b5e1fe3f2333a57f920a72"
    ),
    segment!(
        "mainnet_checkpoint_7134",
        "aa50f43510a04bda3dac9426edcaa6b396248d989c3415ee415e3a36244abb7e"
    ),
    segment!(
        "mainnet_checkpoint_7150",
        "25dc15a5cdbc2bff269e371ec35795147374b3c3060d31a50155e3daa67013d1"
    ),
    segment!(
        "mainnet_checkpoint_7182",
        "c4c52caf01caa1e0aa1ecc270cb636d368019042215031d1239a5e4840630478"
    ),
    segment!(
        "mainnet_checkpoint_7214",
        "295975009e7ba246f70573b7ac65c8b93139d28f2111c22daa0e2b85ae9e83c9"
    ),
    segment!(
        "mainnet_checkpoint_7278",
        "f541932ab069eb5b769d943fc9979e0b183ff86c086dc2f12a47086af5d3fd58"
    ),
    segment!(
        "mainnet_checkpoint_7316",
        "ba8b57ffe363274138c19546fd996186ceaa327f2d5a0079535c5caa3556c2fe"
    ),
    segment!(
        "mainnet_checkpoint_7344",
        "2c6ad99f109cfddea83339d9c9ecf8e459b7d173ec2d078b9b46221cc1aa100c"
    ),
    segment!(
        "mainnet_checkpoint_7353",
        "8256cdd663dcd31c5ab758deb75f0d6020278a489cfeab1b7b8dfbeeaeeec28c"
    ),
];

// The recovery suffix starts at key 7014, regardless of later extensions.
const AFTER_7013: usize = 13;

pub(super) fn channel_window() -> J {
    checked_json(
        "tests/fixtures/mainnet_checkpoint_9220.json",
        "bb632e59a77a82c0c198e1db6266b7a078a19c7b812bdc54fba0dd7c6411c94d",
    )
}

pub(super) fn after_6998_through_9050() -> impl Iterator<Item = J> {
    SEGMENTS[AFTER_7013 - 1..]
        .iter()
        .flat_map(|&(path, digest)| {
            std::mem::take(checked_json(path, digest)["rows"].as_array_mut().unwrap())
        })
        .chain(spend_windows::through_9050())
}

fn limits() -> ledger::Limits {
    ledger::Limits {
        history: 512,
        ancestry: 1024,
        siblings: 16,
        commit_bytes: 16 * 1024 * 1024,
        ..Default::default()
    }
}

type TreeStore<'db> = ae_trie::Overlay<Snapshot<'db>>;

fn check_stored<'db>(
    view: &repo::View<Snapshot<'db>>,
    row: &J,
    expected: &Block,
) -> Trees<TreeStore<'db>, TreeStore<'db>> {
    let id = hash(&row["hash"]);
    let record = view.require_record(id).unwrap();
    assert!(view.is_canonical(id).unwrap());
    assert_eq!(
        view.require_block(id).unwrap().encode().unwrap(),
        bytes(&row["block"])
    );
    assert_eq!(record.roots, roots(row));
    assert_eq!(record.fees, number(&row["fees"]));
    assert!(!record.fraud);
    assert_eq!(record.fork, view.identity().genesis);
    if row.get("cumulative_work").is_some() {
        assert_eq!(record.difficulty, number(&row["cumulative_work"]));
        assert_eq!(record.fraud, row["fraud"].as_bool().unwrap());
        assert_eq!(record.fork, hash(&row["single_branch_fork_id"]));
    }
    let trees = view.trees(id, Default::default()).unwrap();
    assert_eq!(Roots::of(&trees), record.roots);
    let generation = match expected {
        Block::Key(_) => id,
        Block::Micro(micro) => {
            for tx in &micro.transactions {
                let stored = view.transaction(tx.hash()).unwrap().unwrap();
                assert_eq!(stored.encode(), tx.encode());
                assert_eq!(view.location(tx.hash()).unwrap(), Some(id));
            }
            Hash256(micro.header.common.previous_key_hash)
        }
    };
    assert_eq!(
        view.canonical_key(expected.header().common().height)
            .unwrap(),
        Some(generation)
    );
    trees
}

#[test]
fn roma_genesis_through_spend_windows_commits_and_reopens_without_checkpoint_seeds() {
    let profile = NetworkProfile::mainnet();
    let genesis = genesis::header(Network::Mainnet).unwrap();
    let identity = Identity::new(&profile, genesis.hash().unwrap(), execution::fingerprint());
    let Header::Key(header) = genesis else {
        panic!()
    };
    let trees = Trees {
        accounts: genesis::state(Network::Mainnet).unwrap().0,
        contracts: ae_state::contracts::Contracts::new(Default::default()),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let directory = Temp::new();
    let mut keys = 0;
    let mut micros = 0;
    let mut txs = BTreeSet::new();
    let mut counts = HashMap::new();
    let mut rules = execution::rules();
    let db = execution::configured(|config| {
        let mut db = Database::open(&directory.0, identity.clone()).unwrap();
        for (path, digest) in SEGMENTS {
            let data = checked_json(path, digest);
            let rows = data["rows"].as_array().unwrap();
            for row in rows {
                let candidate = block(row);
                let id = hash(&row["hash"]);
                let view = db.view().unwrap();
                let before = view.status();
                assert_eq!(before.revision, keys + micros);
                assert!(view.block(id).unwrap().is_none());
                let update = if before.revision == 0 {
                    assert_eq!(id, identity.genesis);
                    ledger::bootstrap(&view, &profile, &header, &trees, Default::default()).unwrap()
                } else {
                    assert_eq!(
                        before.tip,
                        Some(Hash256(candidate.header().common().previous_hash))
                    );
                    use ae_chain::admission::PowError;
                    use ae_consensus::headers::{Error::FutureTimestamp, timestamp};
                    use ledger::InsertError;
                    let limits = limits();
                    // The native maximum timestamp is exclusive. Probe both
                    // sides using a separate synthetic clock for each header.
                    rules.admission.now_ms =
                        timestamp(&candidate.header()).checked_sub(540_000).unwrap();
                    let Err(error) = ledger::prepare(&view, &candidate, config, &rules, limits)
                    else {
                        panic!("accepted future block {id:?}");
                    };
                    assert!(!error.is_operational());
                    let future = match (&candidate, &error) {
                        (Block::Key(_), InsertError::Key(e)) => matches!(
                            e.as_ref(),
                            ae_chain::key::Error::Admission(PowError::Header(FutureTimestamp))
                        ),
                        (Block::Micro(_), InsertError::Micro(e)) => matches!(
                            e.as_ref(),
                            ae_chain::execution::Error::Admission(PowError::Header(
                                FutureTimestamp
                            ))
                        ),
                        _ => false,
                    };
                    assert!(future, "{id:?}: {error:?}");
                    let fresh = db.view().unwrap();
                    assert_eq!(fresh.status(), before);
                    assert!(fresh.block(id).unwrap().is_none());
                    rules.admission.now_ms += 1;
                    ledger::prepare(&fresh, &candidate, config, &rules, limits).unwrap_or_else(
                        |error| {
                            panic!("height {} {} {id:?}: {error:?}", row["height"], row["kind"])
                        },
                    )
                };
                let committed = db.commit(update).unwrap();
                let change = committed.change();
                assert_eq!(change.old_tip, before.tip);
                assert_eq!(change.revision, before.revision + 1);
                assert_eq!(change.new_tip, id);
                assert_eq!(change.attached, [id]);
                assert!(change.detached.is_empty());
                match &candidate {
                    Block::Key(key) => {
                        assert_eq!(key.common.height, keys);
                        keys += 1;
                    }
                    Block::Micro(micro) => {
                        micros += 1;
                        for tx in &micro.transactions {
                            assert!(txs.insert(tx.hash()));
                            *counts
                                .entry(tx.transaction().view().kind())
                                .or_insert(0usize) += 1;
                        }
                    }
                }
                let after = db.view().unwrap();
                assert_eq!(after.status().tip, Some(id));
                assert_eq!(after.require_record(id).unwrap().roots, roots(row));
            }
            if rows.last().unwrap()["height"] == 7150 {
                assert_eq!((keys, micros, txs.len()), (7151, 4466, 62346));
                assert_eq!(counts[&Spend], 62119);
                assert_eq!(counts[&ContractCall], 2);
                assert_eq!(counts[&ContractCreate], 5);
                assert_eq!(db.view().unwrap().status().revision, 11617);
            }
            if rows.last().unwrap()["height"] == 7182 {
                assert_eq!((keys, micros, txs.len()), (7183, 4509, 65167));
                assert_eq!(counts[&Spend], 64940);
                let view = db.view().unwrap();
                assert_eq!(view.status().revision, 11692);
                assert_eq!(view.canonical_key(7182).unwrap(), view.status().tip);
            }
            if rows.last().unwrap()["height"] == 7214 {
                assert_eq!((keys, micros, txs.len()), (7215, 4514, 65172));
                assert_eq!(counts[&Spend], 64945);
                let view = db.view().unwrap();
                assert_eq!(view.status().revision, 11729);
                assert_eq!(view.canonical_key(7214).unwrap(), view.status().tip);
            }
            if rows.last().unwrap()["height"] == 7278 {
                assert_eq!((keys, micros, txs.len()), (7279, 4516, 65174));
                assert_eq!(counts[&Spend], 64947);
                let view = db.view().unwrap();
                assert_eq!(view.status().revision, 11795);
                assert_eq!(view.canonical_key(7278).unwrap(), view.status().tip);
            }
            if rows.last().unwrap()["height"] == 7316 {
                assert_eq!((keys, micros, txs.len()), (7317, 4552, 65226));
                assert_eq!(counts[&Spend], 64999);
                let view = db.view().unwrap();
                assert_eq!(view.status().revision, 11869);
                assert_eq!(view.canonical_key(7316).unwrap(), view.status().tip);
            }
            if rows.last().unwrap()["height"] == 7344 {
                assert_eq!((keys, micros, txs.len()), (7345, 4604, 65306));
                assert_eq!(counts[&Spend], 65079);
                let view = db.view().unwrap();
                assert_eq!(view.status().revision, 11949);
                assert_eq!(view.canonical_key(7344).unwrap(), view.status().tip);
            }
            let status = db.view().unwrap().status();
            drop(db);
            db = Database::open(&directory.0, identity.clone()).unwrap();
            let view = db.view().unwrap();
            assert_eq!(view.status(), status);
            assert_eq!(status.revision, keys + micros);
            let last = rows.last().unwrap();
            check_stored(&view, last, &block(last));
            if keys > 256 {
                continuation::verify_history(&db, 0);
            }
        }
        db
    });
    assert_eq!((keys, micros, txs.len()), (7354, 4786, 65658));
    assert_eq!(
        counts,
        HashMap::from([
            (Spend, 65431),
            (NamePreclaim, 188),
            (NameClaim, 9),
            (NameUpdate, 9),
            (ChannelCreate, 1),
            (ContractCreate, 5),
            (ContractCall, 2),
            (OracleRegister, 3),
            (OracleExtend, 4),
            (OracleQuery, 3),
            (OracleResponse, 3),
        ])
    );
    // Read all generations, including old microstates, from the final reopened store.
    let view = db.view().unwrap();
    let mut seen = BTreeSet::new();
    let mut counts = [0usize; 8];
    let mut leaf_digest = [0u8; 32];
    let mut tail_accounts = Vec::new();
    assert_eq!(view.status().revision, 12140);
    assert_eq!(view.canonical_key(7353).unwrap(), view.status().tip);
    for (index, (path, digest)) in SEGMENTS.into_iter().enumerate() {
        if index == AFTER_7013 {
            // Keep the previous public prefix independently checked.
            assert_eq!(seen.len(), 10_782);
            assert_eq!(counts, [10_229_341, 4, 1, 12, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "8f70063aa9269e6a0a81c3e79afa2b7e5a2aeeeba6061f51b5d0f599d3f58ad6"
            );
        }
        if index == AFTER_7013 + 1 {
            assert_eq!(seen.len(), 10_808);
            assert_eq!(counts, [10_279_131, 4, 1, 12, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "f26672caa077d1b64fe3cf87f94c964e91022969151caf34a092feada1a40189"
            );
        }
        if index == AFTER_7013 + 2 {
            assert_eq!(seen.len(), 10_834);
            assert_eq!(counts, [10_328_921, 4, 1, 12, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "b50e4c64736f5132d7b1efb03079dba17c5f95cc3da53283592d56ac53684dd0"
            );
        }
        if index == AFTER_7013 + 3 {
            assert_eq!(seen.len(), 10_880);
            assert_eq!(counts, [10_413_263, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "6cf4b1c14cb902ac431f6d6bf7b9e0fde47eb43161f06a893e217093f9f7a261"
            );
        }
        if index == AFTER_7013 + 4 {
            assert_eq!(seen.len(), 10_912);
            assert_eq!(counts, [10_474_607, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "42894e4fecce7596166c59938bc92e08a7a0aa038e25a1094221921d799c778e"
            );
        }
        if index == AFTER_7013 + 5 {
            assert_eq!(seen.len(), 10_941);
            assert_eq!(counts, [10_530_232, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "bd2d69777ab3712b0d4e2bcc5db7f892d4fafd8daffd637f15693ac11b1af674"
            );
        }
        if index == AFTER_7013 + 6 {
            assert_eq!(seen.len(), 11_027);
            assert_eq!(counts, [10_695_379, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "91bf3cfe79b37ed58bb6b20225eb6dfe8f7c19dd7a1f7716f7cc49bc695b21c3"
            );
        }
        if index == AFTER_7013 + 7 {
            assert_eq!(seen.len(), 11_186);
            assert_eq!(counts, [11_000_818, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "6cbe87179433d166e6324ea5951b70a81e852750f22426877fb77e824b66be59"
            );
        }
        if index == AFTER_7013 + 8 {
            assert_eq!(seen.len(), 11_381);
            assert_eq!(counts, [11_375_413, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "884c923c037df00935829ac8e72427e1d691e28fb029f52b9e1d10c164186297"
            );
        }
        if index == AFTER_7013 + 9 {
            assert_eq!(seen.len(), 11_530);
            assert_eq!(counts, [11_661_642, 5, 1, 24, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "01ecea8905dd0b3762fb9c60eeac03e62f33fc176e151502698ab49733418834"
            );
        }
        if index == AFTER_7013 + 10 {
            assert_eq!(seen.len(), 11_556);
            assert_eq!(counts, [11_703_920, 7, 1, 66, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "9b17b38115687842075f74c2ea59ce86fa46f9d3804c4050466fb3a4b787b20d"
            );
        }
        if index == AFTER_7013 + 11 {
            assert_eq!(seen.len(), 11_597);
            assert_eq!(counts, [11_779_383, 8, 1, 92, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "39213495298b9020cc052c394923811f6540c61409549eb8d198e85bc2c8d780"
            );
        }
        if index == AFTER_7013 + 12 {
            assert_eq!(seen.len(), 11_672);
            assert_eq!(counts, [11_926_150, 8, 1, 92, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "3ff24591a54259afdf3b45c0579894f41dd696c2f07470d11bd02a4b5aaedd7f"
            );
        }
        if index == AFTER_7013 + 13 {
            assert_eq!(seen.len(), 11_709);
            assert_eq!(counts, [11_998_744, 8, 1, 92, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "80a4aff475c8624e6faa3a522437b0bc20f56219c012e81990b0c0abf67d1637"
            );
        }
        if index == AFTER_7013 + 14 {
            assert_eq!(seen.len(), 11_775);
            assert_eq!(counts, [12_128_236, 8, 1, 92, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "a7967675c4218c1f7a8b3610ebb7d96c6ed28dee3032fb4acf9ae534f42806f5"
            );
        }
        if index == AFTER_7013 + 15 {
            assert_eq!(seen.len(), 11_849);
            assert_eq!(counts, [12_273_770, 8, 1, 92, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "4e8f2d1742418dbc404db89c8830d3c1b8d5006bf395f5f31ce311ce08533a66"
            );
        }
        if index == AFTER_7013 + 16 {
            assert_eq!(seen.len(), 11_929);
            assert_eq!(counts, [12_432_094, 8, 1, 92, 995, 59, 1_400, 144]);
            assert_eq!(
                hex::encode(leaf_digest),
                "a9b9ed186a37bcb04e416112f2c45adaad45fe3cf52850ad5ddf8fdf2581a7fc"
            );
        }
        let data = checked_json(path, digest);
        for row in data["rows"].as_array().unwrap() {
            let state = check_stored(&view, row, &block(row));
            for (i, tree) in [
                state.accounts.tree(),
                state.calls.tree(),
                state.channels.tree(),
                state.contracts.tree(),
                state.names.tree(),
                state.oracles.tree(),
                state.names.cache(),
                state.oracles.cache(),
            ]
            .into_iter()
            .enumerate()
            {
                let root = &row["roots"][i];
                if root == "" {
                    continue;
                }
                let root = hash(root);
                if !seen.insert((i, root)) {
                    continue;
                }
                let mut encoded = Vec::new();
                encoded.extend_from_slice(&leaf_digest);
                encoded.push(i as u8);
                encoded.extend_from_slice(&root.0);
                let entries = continuation::entries(tree);
                assert!(!entries.is_empty());
                counts[i] += entries.len();
                for (key, value) in entries {
                    for field in [key, value] {
                        encoded
                            .extend_from_slice(&u32::try_from(field.len()).unwrap().to_be_bytes());
                        encoded.extend_from_slice(&field);
                    }
                }
                leaf_digest = ae_crypto::blake2b_256(&encoded).0;
            }
            if index >= AFTER_7013 {
                tail_accounts.push(state.accounts);
            }
        }
    }

    assert_eq!(seen.len(), 12_120);
    assert_eq!(counts, [12_812_698, 8, 1, 92, 995, 59, 1_400, 144]);
    assert_eq!(
        hex::encode(leaf_digest),
        "4c1e64f6e737c418d993d528b2eb5d145d790dafd961f8361e8cb8fa15a0a2e3"
    );
    // The suffix includes three creates and the later call at 7139.
    let mut tail = Vec::new();
    for &(path, digest) in &SEGMENTS[AFTER_7013..] {
        let mut data = checked_json(path, digest);
        tail.append(data["rows"].as_array_mut().unwrap());
    }
    recovery::check_accounts(&view, &tail, tail_accounts);
    drop(view);
    let db = spend_windows::extend(db, &directory, &identity, |rolled| {
        recovery::rollback_and_reapply(rolled, &directory, identity.clone(), &tail)
    });
    spend_windows::check_final(&db);
    let db = mixed::extend(db, &directory, &identity, false);
    mixed::check_reopened(&db, false);
    let db = spend_windows::after_mixed::extend(db, &directory, &identity, false);
    spend_windows::after_mixed::check_reopened(&db, false);
    let db = spend_windows::payouts::extend(db, &directory, &identity, false);
    spend_windows::payouts::check_reopened(&db, false);
    let db = spend_windows::issuance::extend(db, &directory, &identity, false);
    spend_windows::issuance::check_reopened(&db, false);
    let db = spend_windows::generations::extend(db, &directory, &identity, false);
    spend_windows::generations::check_reopened(&db, false);
    let db = spend_windows::rounding::extend(db, &directory, &identity, false);
    spend_windows::rounding::check_reopened(&db, false);
    let db = spend_windows::maturity::extend(db, &directory, &identity, false);
    spend_windows::maturity::check_reopened(&db, false);
    let db = spend_windows::selected::extend(db, &directory, &identity, false);
    spend_windows::selected::check_reopened(&db, false);
    let db = spend_windows::batches::extend(db, &directory, &identity, false);
    spend_windows::batches::check_reopened(&db, false);
    let db = spend_windows::zero_then_spend::extend(db, &directory, &identity, false);
    spend_windows::zero_then_spend::check_reopened(&db, false);
    let db = spend_windows::consecutive::extend(db, &directory, &identity, false);
    spend_windows::consecutive::check_reopened(&db, false);
    let db = spend_windows::existing_recipient::extend(db, &directory, &identity, false);
    spend_windows::existing_recipient::check_reopened(&db, false);
    let db = spend_windows::self_payments::extend(db, &directory, &identity, false);
    spend_windows::self_payments::check_reopened(&db, false);
    let db = spend_windows::pooled_credits::extend(db, &directory, &identity, false);
    spend_windows::pooled_credits::check_reopened(&db, false);
    let db = spend_windows::nonce_boundary::extend(db, &directory, &identity, false);
    spend_windows::nonce_boundary::check_reopened(&db, false);
    let db = spend_windows::pending_issuance::extend(db, &directory, &identity, false);
    spend_windows::pending_issuance::check_reopened(&db, false);
    let db = spend_windows::settlement::extend(db, &directory, &identity, false);
    spend_windows::settlement::check_reopened(&db, false);
}
