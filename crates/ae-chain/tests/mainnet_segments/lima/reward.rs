use super::*;
use ae_consensus::target::{Target, WorkSample, retarget};
use ae_state::accounts::Account;

const FIRST: u64 = 164403;

fn amount(s: &str) -> Unsigned {
    Unsigned::from_decimal(s).unwrap()
}
fn owner(row: &Value) -> AccountPublicKey {
    AccountPublicKey(bytes(&row["key"]).try_into().unwrap())
}
fn account(row: &Value, at: &str) -> Account {
    let mut a = Account::new(owner(row), amount(row[at]["balance"].as_str().unwrap()));
    a.set_nonce(row[at]["nonce"].as_u64().unwrap().into());
    a
}
fn seed(state: &mut Trees, rows: &Value) {
    for r in rows.as_array().unwrap() {
        state.accounts.enter(&account(r, "before")).unwrap();
    }
}
fn check(state: &Trees, rows: &Value) {
    for r in rows.as_array().unwrap() {
        assert_eq!(
            state.accounts.lookup(owner(r)).unwrap(),
            Some(account(r, "after"))
        );
    }
}
fn check_root(state: &Trees, expected: &Value) {
    assert_eq!(
        hex::encode(state.accounts.root_hash().unwrap().0),
        expected.as_str().unwrap()
    );
}
fn hash(k: &KeyHeader) -> Hash256 {
    Header::Key(k.clone()).hash().unwrap()
}

// Only the fee generation needs transaction bodies. The following two
// generations supply all the signed headers in the fraud-report window.
fn history(data: &Value, keys: &[KeyHeader], network: &NetworkProfile) -> rewards::History {
    let mut history = rewards::History::new();
    let mut samples = Vec::new();
    for (i, k) in keys.iter().enumerate() {
        assert_eq!((k.common.height, k.common.version), (FIRST + i as u64, 4));
        headers::validate_standalone(&Header::Key(k.clone()), network, k.time).unwrap();
        if i >= 18 {
            assert_eq!(retarget(&samples[i - 18..]).unwrap(), Target(k.target));
        }
        samples.push(WorkSample {
            height: k.common.height,
            target: Target(k.target),
            timestamp: k.time,
        });
        if i > 0 {
            assert_eq!(k.common.previous_key_hash, hash(&keys[i - 1]).0);
            let record = rewards::Record {
                header: keys[i - 1].clone(),
                fees: None,
                reported_fraud: None,
            };
            assert!(history.insert(hash(&keys[i - 1]), record).is_none());
        }
    }
    let mut state = Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    let accounts = &data["accounts"];
    assert_eq!(accounts.as_array().unwrap().len(), 4);
    seed(&mut state, accounts);
    let config = transactions::Config::primitives(network);
    let context = ae_execution::Context::transaction(FIRST, Protocol::Lima);
    let mut fees = BigInt::ZERO;
    let mut count = 0;
    for (i, total) in [102, 20, 39].into_iter().enumerate() {
        let leader = &keys[i];
        let mut previous = Header::Key(leader.clone());
        let rows = data["generations"][i].as_array().unwrap();
        assert_eq!(rows.len(), total);
        for row in rows {
            let current = header(&row["header"]);
            let Header::Micro(m) = &current else {
                panic!("expected micro header")
            };
            headers::validate_header(
                &current,
                network,
                m.time,
                &Context {
                    previous: &previous,
                    previous_key: leader,
                    recent_keys: &[],
                },
                &Checkpoints::new(),
            )
            .unwrap();
            assert!(m.proof_of_fraud.is_none());
            if i == 0 {
                let body = MicroBlock {
                    header: m.clone(),
                    proof: None,
                    transactions: row["transactions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| SignedTransaction::<Transaction>::decode(&bytes(v)).unwrap())
                        .collect(),
                };
                let policy = rules(m.time);
                admission::validate_pow_micro(&body, network, Some(&previous), &policy).unwrap();
                count += body.transactions.len();
                fees = transactions::batch::apply_micro(
                    &body.transactions,
                    &mut state,
                    &context,
                    &config,
                    policy.configured_gas_limit,
                    fees,
                )
                .unwrap()
                .fees;
                check_root(&state, &row["accounts_root"]);
            }
            previous = current;
        }
        let closing = &keys[i + 1];
        assert_eq!(closing.common.previous_hash, previous.hash().unwrap().0);
        let record = history.get_mut(&hash(closing)).unwrap();
        if i == 0 {
            assert_eq!(count, 130);
            assert_eq!(fees, BigInt::from(2_512_820_000_000_000u64));
            check(&state, accounts);
            record.fees = Some(u64::try_from(&fees).unwrap().into());
        } else {
            record.reported_fraud = Some(false);
        }
    }
    history
}

pub(super) fn settle(state: &Trees, parent: &Parent<'_>, next: &KeyHeader) -> transition::Prepared {
    let data: Value =
        serde_json::from_slice(include_bytes!("../../fixtures/mainnet_lima_reward.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let mut keys: Vec<_> = data["keys"].as_array().unwrap().iter().map(key).collect();
    keys.push(parent.headers.previous_key.clone());
    headers::validate_header(
        &Header::Key(next.clone()),
        &network,
        next.time,
        &Context {
            previous: parent.headers.previous,
            previous_key: parent.headers.previous_key,
            recent_keys: &keys[keys.len() - 18..],
        },
        &Checkpoints::new(),
    )
    .unwrap();
    keys.push(next.clone());
    assert_eq!(keys.len(), 182);
    let history = history(&data, &keys, &network);
    assert_eq!(history.len(), 181);

    // This projects the calls and two paid accounts, without the unrelated
    // mainnet subtrees required to verify the global state commitment.
    let accounts = &data["credits"];
    let mut projected = state.clone();
    seed(&mut projected, accounts);
    check_root(&projected, &data["before"]);
    let roots = projected.roots();
    let config = transactions::Config::primitives(&network);
    let defaults = transition::Rules::new(rules(next.time), ae_protocol::MAINNET_GENESIS_HASH);
    assert_eq!(defaults.reward_delay, 180);
    let prepare = |h: &rewards::History, p: &transition::Rules| {
        transition::prepare(&projected, next, parent, h, &config, p)
    };
    assert!(
        matches!(prepare(&Default::default(),&defaults),Err(transition::Error::Rewards(
        rewards::Error::HistoryMissing(id)
    )) if id.0==next.common.previous_key_hash)
    );
    let mut bounded = defaults.clone();
    bounded.max_calls = 7;
    assert!(matches!(
        prepare(&history, &bounded),
        Err(transition::Error::GasFees(
            transition::GasFeesError::ResourceLimit
        ))
    ));
    bounded.max_calls = 8;
    bounded.max_reward_history = 180;
    assert!(matches!(
        prepare(&history, &bounded),
        Err(transition::Error::Rewards(rewards::Error::ResourceLimit))
    ));
    bounded.max_reward_history = 181;
    let exact = prepare(&history, &bounded).unwrap();
    let result = prepare(&history, &defaults).unwrap();
    assert_eq!(exact.trees().roots(), result.trees().roots());
    assert_eq!(exact.fees(), result.fees());
    assert_eq!(projected.roots(), roots);

    let award = result.reward().unwrap();
    assert_eq!(
        (award.first, award.second),
        (hash(&keys[0]), hash(&keys[1]))
    );
    assert_eq!(
        award.distribution,
        rewards::Distribution {
            first: 1_005_128_000_000_000.into(),
            second: amount("258001507692000000000"),
            locked: BigInt::ZERO,
        }
    );
    let miner = owner(&accounts[0]);
    let developer = owner(&accounts[1]);
    assert_eq!(
        award.beneficiaries,
        vec![
            (miner, 895_569_048_000_000.into()),
            (miner, amount("229879343353572000000")),
            (developer, amount("28122273897380000000")),
        ]
    );
    check(result.trees(), accounts);
    check_root(result.trees(), &data["after"]);
    result
}
