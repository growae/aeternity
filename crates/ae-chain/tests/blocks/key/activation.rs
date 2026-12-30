use super::*;
use ae_chain::repository::Roots;
use ae_protocol::MAINNET_GENESIS_HASH;
use ae_state::StateRoots;
use ae_trie::Overlay;

fn roots(v: &J) -> Roots {
    let [
        accounts,
        calls,
        channels,
        contracts,
        names,
        oracles,
        name_expiry,
        oracle_expiry,
    ] = std::array::from_fn(|i| {
        let value = &v[i];
        (!value.is_null()).then(|| Hash256(bytes(value).try_into().unwrap()))
    });
    Roots {
        state: StateRoots {
            accounts,
            calls,
            channels,
            contracts,
            names,
            oracles,
        },
        names: name_expiry,
        oracles: oracle_expiry,
    }
}

// Values from the opening account proofs and the original reward and
// oracle-refund callbacks. Decouple these checks from the overall root.
fn reward_case(height: u64) -> &'static J {
    static PAYMENTS: LazyLock<J> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../fixtures/mainnet_matured_rewards.json")).unwrap()
    });
    PAYMENTS.get(height.to_string()).unwrap()
}

fn check_account_balances<S: NodeReader>(height: u64, accounts: &Accounts<S>, column: &str) {
    for row in reward_case(height)["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(bytes(&row["key"]).try_into().unwrap());
        let account = accounts.lookup(key).unwrap().unwrap();
        assert_eq!(
            account.balance(),
            &unsigned(&row[column]),
            "{height} {key:?}"
        );
        assert_eq!(
            account.nonce(),
            &Unsigned::from(row["nonce"].as_u64().unwrap())
        );
        assert_eq!(
            account.flags(),
            &Unsigned::from(row["flags"].as_u64().unwrap())
        );
    }
}

fn check_matured_reward(
    height: u64,
    recent: &[ae_codec::headers::KeyHeader],
    award: &rewards::Award,
) {
    let row = reward_case(height);
    let closing = recent[1].common.height;
    assert_eq!(closing + 180, height);
    let subsidy = unsigned(&row["subsidy"]);
    assert_eq!(
        ae_protocol::coinbase::mining_reward(&closing.into()),
        subsidy
    );
    if height >= 283_820 {
        // The subsidy fell from 177 to 176 AE after these fees were earned.
        // At 283831 and 283832 the two beneficiaries also reverse roles.
        assert_ne!(
            ae_protocol::coinbase::mining_reward(&height.into()),
            subsidy
        );
    }
    assert_eq!(award.distribution.first, unsigned(&row["gross"][0]));
    assert_eq!(award.distribution.second, unsigned(&row["gross"][1]));
    assert_eq!(award.distribution.locked, num_bigint::BigInt::ZERO);
    let expected: Vec<_> = row["shares"]
        .as_array()
        .unwrap()
        .iter()
        .map(|share| {
            (
                AccountPublicKey(bytes(&share[0]).try_into().unwrap()),
                unsigned(&share[1]),
            )
        })
        .collect();
    assert_eq!(award.beneficiaries, expected);
    for (header, (recipient, _)) in recent[..2].iter().zip(&expected) {
        assert_eq!(header.beneficiary, recipient.0);
        assert_ne!(header.miner, recipient.0);
    }
    if height == 161_737 {
        // The two developer contributions are each rounded down. Pooling
        // the shares first would give the developer one extra aetto.
        let combined = magnitude(&award.distribution.first) + magnitude(&award.distribution.second);
        assert_eq!(
            combined * 109u64 / 1_000u64,
            magnitude(&expected[2].1) + 1u64
        );
    }
}

fn historical_keys<'a>(
    wires: impl Iterator<Item = &'a J>,
    height: u64,
    network: &NetworkProfile,
) -> (
    rewards::History,
    Vec<ae_codec::headers::KeyHeader>,
    Vec<Hash256>,
) {
    let mut history = rewards::History::new();
    let mut recent = Vec::new();
    let mut ids = Vec::new();
    for (pos, wire) in wires.enumerate() {
        let header = key_header(wire);
        let h = height - 181 + pos as u64;
        assert_eq!(header.common.height, h);
        assert_eq!(
            header.common.version,
            network.scheduled_protocol_at(h) as u32
        );
        if let Some(id) = ids.last() {
            assert_eq!(Hash256(header.common.previous_key_hash), *id);
        }
        let id = Header::Key(header.clone()).hash().unwrap();
        ids.push(id);
        recent.push(header.clone());
        assert!(
            history
                .insert(
                    id,
                    rewards::Record {
                        header,
                        fees: None,
                        reported_fraud: matches!(pos, 2 | 3).then_some(false),
                    }
                )
                .is_none()
        );
    }
    assert_eq!(recent.len(), 181);
    (history, recent, ids)
}

// The historical generation immediately before each activation has no
// microblocks. The fee record used for the reward is 180 keys older.
#[test]
fn fortuna_and_lima_reproduce_mainnet_state_with_pruning_and_delayed_rewards() {
    let raw = include_bytes!("../../fixtures/mainnet_fork_state.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "4978eafcca506acf9b4f1b6660a6e05d84893ae9aa9cfe3de22c9be87c4c4a41"
    );
    let states: [J; 2] = serde_json::from_slice(raw).unwrap();
    let migrations: [J; 3] =
        serde_json::from_str(include_str!("../../fixtures/mainnet_fork_credits.json")).unwrap();
    let network = NetworkProfile::mainnet();
    for ((row, migration), height) in states
        .iter()
        .zip(&migrations[1..])
        .zip([90_800u64, 161_150])
    {
        assert_eq!(row["height"], height);
        let current = key_header(&migration["header"]);
        assert_eq!(current.common.height, height);
        let wires = row["prior_keys"]
            .as_array()
            .unwrap()
            .iter()
            .chain([&migration["previous"]]);
        let (mut history, recent, ids) = historical_keys(wires, height, &network);
        let previous = Header::Key(recent[180].clone());
        assert_eq!(current.common.previous_hash, ids[180].0);
        assert_eq!(current.common.previous_key_hash, ids[180].0);
        let parent = ex::Parent {
            headers: ae_consensus::headers::Context {
                previous: &previous,
                previous_key: &recent[180],
                recent_keys: &recent,
            },
            previous_generation: ex::PreviousGeneration::Found(&recent[179]),
            fees: 0.into(),
            reported_fraud: false,
        };
        let mut store = MemoryStore::default();
        for entry in row["nodes"].as_array().unwrap() {
            let node = bytes(entry);
            store.put_node(ae_crypto::blake2b_256(&node), node).unwrap();
        }
        let opening = roots(&row["opening"]);
        assert_eq!(opening.state.hash().0, previous.common().state_hash);
        let mut state = opening
            .load(Overlay::new(store, Default::default()))
            .unwrap();
        let mut rules = transition::Rules::new(super::super::rules(), MAINNET_GENESIS_HASH);
        rules.admission.now_ms = current.time;
        configured(&json!({"protocol":current.common.version}), |vm| {
            let config = transactions::Config {
                fate: vm.fate,
                ..transactions::Config::primitives(&network)
            };
            check_account_balances(height, &state.accounts, "before");
            // The migration must roll back even if the missing fee is zero.
            let error =
                transition::pow_key(&current, &mut state, &parent, &history, &config, &rules)
                    .unwrap_err();
            assert!(error.is_operational());
            assert!(
                matches!(error,transition::Error::Rewards(rewards::Error::FeesMissing(id)) if id==ids[1])
            );
            assert_eq!(Roots::of(&state), opening);

            check_account_balances(height, &state.accounts, "before");
            history.get_mut(&ids[1]).unwrap().fees =
                Some(row["reward_fees"].as_u64().unwrap().into());
            let result =
                transition::pow_key(&current, &mut state, &parent, &history, &config, &rules)
                    .unwrap();
            let award = result.reward().unwrap();
            assert_eq!((award.first, award.second), (ids[0], ids[1]));
            check_matured_reward(height, &recent, award);
            check_account_balances(height, &state.accounts, "after");
            assert_eq!(result.closed_generation_fees(), &Unsigned::from(0u64));
            assert_eq!(result.state_hash().0, current.common.state_hash);
            let actual = Roots::of(&state);
            assert_eq!(actual, roots(&row["closing"]));
            assert_eq!(actual.state.hash().0, current.common.state_hash);
            assert_eq!(actual.state.calls, None);
            assert_ne!(actual.state.accounts, opening.state.accounts);
            assert_eq!(
                actual.state.contracts != opening.state.contracts,
                height == 161_150
            );
            assert_eq!(actual.state.names != opening.state.names, height == 161_150);
            assert_eq!(actual.names != opening.names, height == 161_150);
        });
    }
}

// These keys follow real microblocks. The first refunds open queries, the
// second only expires stale index entries, and the third removes six answers.
#[test]
fn lima_oracle_expiry_and_refunds_match_key_states_after_nonempty_generations() {
    let fixture: J =
        serde_json::from_str(include_str!("../../fixtures/lima_oracle_keys.json")).unwrap();
    replay_lima_keys(&fixture, [283820, 283831, 283832]);
}

#[test]
fn lima_stale_bid_deadlines_and_settlement_match_mainnet_key_states() {
    let fixture: J =
        serde_json::from_str(include_str!("../../fixtures/lima_auction_keys.json")).unwrap();
    replay_lima_keys(&fixture, [161737, 162204, 162211]);
}

fn replay_lima_keys(fixture: &J, heights: [u64; 3]) {
    use ae_state::names::hashing;
    use ae_types::AccountPublicKey;
    let name = hashing::name_hash(b"kryptokrauts.chain").0;
    let auction = hashing::auction_hash(name);
    let headers = fixture["headers"].as_array().unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 3);
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut store = MemoryStore::default();
    for raw in fixture["nodes"].as_array().unwrap() {
        let node = bytes(raw);
        store.put_node(ae_crypto::blake2b_256(&node), node).unwrap();
    }
    for (row, height) in cases.iter().zip(heights) {
        assert_eq!(row["height"], height);
        let index = row
            .get("index")
            .map(|i| i.as_u64().unwrap())
            .unwrap_or_else(|| height - 283639) as usize;
        let current = key_header(&headers[index]);
        assert_eq!(current.common.height, height);
        let (mut history, recent, ids) =
            historical_keys(headers[index - 181..index].iter(), height, &network);
        let previous = Header::decode(&bytes(&row["parent"]), HeaderMode::ProofOfWork).unwrap();
        assert!(matches!(previous, Header::Micro(_)));
        assert_eq!(current.common.previous_hash, previous.hash().unwrap().0);
        assert_eq!(current.common.previous_key_hash, ids[180].0);
        assert_eq!(previous.common().previous_key_hash, ids[180].0);
        let fees = row["fees"].as_u64().unwrap();
        let total = row["total"].as_u64().unwrap();
        let parent = ex::Parent {
            headers: ae_consensus::headers::Context {
                previous: &previous,
                previous_key: &recent[180],
                recent_keys: &recent,
            },
            previous_generation: ex::PreviousGeneration::Found(&recent[179]),
            fees: fees.into(),
            reported_fraud: false,
        };
        let opening = roots(&row["opening"]);
        assert_eq!(opening.state.hash().0, previous.common().state_hash);
        let mut state = opening
            .load(Overlay::new(store.clone(), Default::default()))
            .unwrap();
        let mut rules = transition::Rules::new(super::super::rules(), MAINNET_GENESIS_HASH);
        rules.admission.now_ms = current.time;
        assert_eq!(
            transition::gas_fees(&state.calls, 10_000).unwrap(),
            Unsigned::from(total - fees)
        );

        // Includes the non-payable oracle sender. Six unanswered queries
        // refund it at 283820. Stale and answered queries pay nothing.
        check_account_balances(height, &state.accounts, "before");
        let opening_bid = row.get("auction").map(|raw| {
            let bid = state.names.auction(auction).unwrap().unwrap();
            assert_eq!(bid.serialize().unwrap(), bytes(raw));
            assert_eq!(bid.expires_by, 162210u64.into());
            assert_eq!(bid.bid, 4_200_000_000_000_000_000u64.into());
            let locked = state
                .accounts
                .lookup(AccountPublicKey::ZERO)
                .unwrap()
                .unwrap();
            assert_eq!(
                locked.balance(),
                &Unsigned::from_decimal(row["locked"].as_str().unwrap()).unwrap()
            );
            (bid, locked.balance().clone())
        });

        // The delayed fee belongs to the key 180 generations back. Even
        // a one-unit discrepancy must roll back pruning and reward credits.
        let delayed = row["reward_fees"].as_u64().unwrap();
        history.get_mut(&ids[1]).unwrap().fees = Some((delayed + 1).into());
        let err = transition::pow_key(&current, &mut state, &parent, &history, &config, &rules)
            .unwrap_err();
        assert!(matches!(err, transition::Error::StateHash { .. }));
        assert_eq!(Roots::of(&state), opening);

        check_account_balances(height, &state.accounts, "before");
        history.get_mut(&ids[1]).unwrap().fees = Some(delayed.into());
        let result =
            transition::pow_key(&current, &mut state, &parent, &history, &config, &rules).unwrap();
        let award = result.reward().unwrap();
        assert_eq!((award.first, award.second), (ids[0], ids[1]));
        check_matured_reward(height, &recent, award);
        check_account_balances(height, &state.accounts, "after");
        assert_eq!(result.closed_generation_fees(), &Unsigned::from(total));
        assert_eq!(result.state_hash().0, current.common.state_hash);
        let closing = Roots::of(&state);
        assert_eq!(closing, roots(&row["closing"]));
        assert!(closing.state.calls.is_none());
        if let Some((bid, locked)) = opening_bid {
            assert_ne!(opening.names, closing.names);
            let balance = state
                .accounts
                .lookup(AccountPublicKey::ZERO)
                .unwrap()
                .unwrap();
            if height == 162211 {
                assert!(state.names.auction(auction).unwrap().is_none());
                let owned = state.names.name(name).unwrap().unwrap();
                assert_eq!(owned.serialize().unwrap(), bytes(&row["owned"]));
                assert_eq!(owned.owner, bid.bidder);
                assert_eq!(owned.expires_by, 212210u64.into());
                assert_eq!(balance.balance(), &locked.add(&bid.bid));
            } else {
                assert_eq!(state.names.auction(auction).unwrap(), Some(bid));
                assert_eq!(opening.state.names, closing.state.names);
                assert_eq!(balance.balance(), &locked);
            }
            continue;
        }
        assert_ne!(opening.oracles, closing.oracles);
        assert_eq!(
            opening.state.oracles == closing.state.oracles,
            height == 283831
        );
    }
}
