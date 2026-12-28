use super::*;
use ae_chain::forks;
use ae_protocol::MAINNET_GENESIS_HASH;
use ae_state::accounts::Account;

fn opening(rows: &J) -> Trees {
    let mut trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    for row in rows.as_array().unwrap() {
        let key = AccountPublicKey(bytes(&row[0]).try_into().unwrap());
        let mut account = Account::new(key, unsigned(&row[1]));
        account.set_nonce(row[2].as_u64().unwrap().into());
        assert!(trees.accounts.lookup(key).unwrap().is_none());
        trees.accounts.enter(&account).unwrap();
    }
    trees
}

#[test]
fn mainnet_fork_credits_and_lima_deployment_match_projected_original_roots() {
    // The original VM began with just the affected accounts and the Lima lock
    // account. These are projected roots, not the headers' complete states.
    let rows: [J; 3] =
        serde_json::from_str(include_str!("../../fixtures/mainnet_fork_credits.json")).unwrap();
    let network = NetworkProfile::mainnet();
    for (row, (height, grants)) in rows
        .iter()
        .zip([(47_800, 325), (90_800, 304), (161_150, 703)])
    {
        let previous = Header::decode(&bytes(&row["previous"]), HeaderMode::ProofOfWork).unwrap();
        let Header::Key(previous_key) = &previous else {
            panic!()
        };
        let key = key_header(&row["header"]);
        assert_eq!(key.common.height, height);
        assert_eq!(previous_key.common.height + 1, height);
        assert_eq!(key.common.previous_hash, previous.hash().unwrap().0);
        assert_eq!(key.common.previous_key_hash, key.common.previous_hash);
        assert_eq!(key.common.version, previous_key.common.version + 1);
        assert_eq!(
            key.common.version,
            network.scheduled_protocol_at(height) as u32
        );
        let parent = ex::Parent {
            headers: ae_consensus::headers::Context {
                previous: &previous,
                previous_key,
                recent_keys: &[],
            },
            previous_generation: ex::PreviousGeneration::Unavailable,
            fees: 0.into(),
            reported_fraud: false,
        };
        let state = opening(&row["opening"]);
        let before = state.roots();
        assert_eq!(hex::encode(before.hash().0), row["before"]);
        let mut rules = transition::Rules::new(super::super::rules(), MAINNET_GENESIS_HASH);
        // Isolate protocol changes just as aec_trees:perform_pre_transformations does.
        rules.reward_delay = height;
        let options = json!({"protocol":key.common.version});
        configured(&options, |vm| {
            let execution = transactions::Config {
                fate: vm.fate,
                ..transactions::Config::primitives(&network)
            };
            let run = |rules: &transition::Rules| {
                transition::prepare(
                    &state,
                    &key,
                    &parent,
                    &Default::default(),
                    &execution,
                    rules,
                )
            };
            rules.fork_limits.max_accounts = grants - 1;
            let error = run(&rules).err().expect("allocation limit");
            assert!(error.is_operational());
            assert!(matches!(
                error,
                transition::Error::Migration(forks::Error::ResourceLimit)
            ));
            assert_eq!(state.roots(), before);
            rules.fork_limits.max_accounts = grants;
            rules.fork_limits.max_contracts = usize::from(height == 161_150);
            let prepared = run(&rules).unwrap();
            assert!(prepared.reward().is_none());
            assert_eq!(prepared.fees(), &0.into());
            let result = prepared.trees();
            let roots = result.roots();
            assert_eq!(hex::encode(roots.hash().0), row["after"]);
            assert_eq!(hex::encode(roots.accounts.unwrap().0), row["accounts"]);
            assert_eq!(
                roots
                    .contracts
                    .map(|r| hex::encode(r.0))
                    .unwrap_or_default(),
                row["contracts"]
            );
            assert!(roots.calls.is_none());
            if height == 161_150 {
                let owner = |t: &Trees| t.accounts.lookup(AccountPublicKey::ZERO).unwrap().unwrap();
                let lock = owner(result);
                assert_eq!(lock.balance(), owner(&state).balance());
                assert_eq!(lock.nonce(), &1.into());
            }
            assert_eq!(state.roots(), before);
        });
    }
}
