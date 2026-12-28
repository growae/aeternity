use ae_execution::{Context, Event, names};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{
    accounts::{Account, Accounts},
    names::{Names, hashing},
};
use ae_tx::{NameTransaction, SignedTransaction};
use ae_types::AccountPublicKey;
use serde_json::Value;

#[path = "mainnet_roma_names/deadlines.rs"]
mod deadlines;
#[path = "mainnet_roma_names/batch.rs"]
mod preclaims;
#[path = "mainnet_roma_names/updates.rs"]
mod updates;

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}

// Each case isolates three signed mainnet transactions and their two signers.
// The claim and replacement were in consecutive microblocks of one generation.
// Other transactions in those microblocks did not touch either signer.
// Only the three post-history expiry snapshots are isolated OTP projections.
#[test]
fn roma_claim_then_another_owner_preclaims_in_the_next_microblock() {
    let cases: Vec<Value> =
        serde_json::from_slice(include_bytes!("fixtures/roma_adjacent_preclaims.json")).unwrap();
    assert_eq!(cases.len(), 4);
    for case in cases {
        let mut state = Names::default();
        let mut accounts = Accounts::default();
        let profile = NetworkProfile::mainnet();
        let steps = case["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 3);
        assert_eq!(steps[1]["height"], steps[2]["height"]);
        assert_eq!(steps[1]["micro"].as_u64().unwrap() + 1, steps[2]["micro"]);
        let name = hashing::name_hash(case["name"].as_str().unwrap().as_bytes()).0;
        let commitment: [u8; 32] = bytes(&case["commitment"]).try_into().unwrap();
        let locked =
            Account::deserialize(AccountPublicKey::ZERO, &bytes(&case["locked_before"])).unwrap();
        accounts.enter(&locked).unwrap();
        let mut first = None;
        for (i, step) in steps.iter().enumerate() {
            let wire = bytes(&step["signed"]);
            let tx = SignedTransaction::<NameTransaction>::decode(&wire).unwrap();
            assert_eq!(tx.encode(), wire);
            let who = tx.transaction().account();
            let before = Account::deserialize(who, &bytes(&step["before"])).unwrap();
            if i == 1 {
                assert_eq!(first, Some(who));
                assert_eq!(
                    accounts.lookup(who).unwrap().unwrap().serialize().unwrap(),
                    bytes(&step["before"])
                );
            } else {
                assert_ne!(first, Some(who));
                assert!(accounts.lookup(who).unwrap().is_none());
                accounts.enter(&before).unwrap();
                if i == 0 {
                    first = Some(who);
                }
            }
            let ctx = Context::transaction(step["height"].as_u64().unwrap(), Protocol::Roma);
            let receipt =
                names::execute_signed(&tx, &mut accounts, &mut state, &profile, &ctx).unwrap();
            assert_eq!(receipt.transaction_hash, Some(tx.hash()));
            assert_eq!(receipt.fee, 20_000.into());
            let locks: Vec<_> = receipt
                .events
                .iter()
                .filter_map(|e| match e {
                    Event::NameFeeLocked { amount } => Some(amount.to_u64().unwrap()),
                    _ => None,
                })
                .collect();
            assert_eq!(locks, if i == 1 { vec![3] } else { vec![] });
            assert_eq!(
                accounts.lookup(who).unwrap().unwrap().serialize().unwrap(),
                bytes(&step["after"])
            );
            let current = state.commitment(commitment).unwrap();
            if i == 1 {
                assert!(current.is_none());
            } else {
                let field = if i == 0 {
                    "first_raw"
                } else {
                    "closing_commitment"
                };
                assert_eq!(current.unwrap().serialize().unwrap(), bytes(&case[field]));
            }
            if i == 0 {
                assert!(state.name(name).unwrap().is_none());
            } else {
                assert_eq!(
                    state.name(name).unwrap().unwrap().serialize().unwrap(),
                    bytes(&case["closing_name"])
                );
            }
        }
        // The zero account also received unrelated fees in some original
        // blocks. Only the claim above contributes here.
        assert_eq!(
            accounts
                .lookup(AccountPublicKey::ZERO)
                .unwrap()
                .unwrap()
                .balance(),
            &locked.balance().add(&3.into())
        );
        let funds = accounts.root_hash();
        let snapshots = case["expiry"].as_array().unwrap();
        assert_eq!(snapshots.len(), 3);
        for (i, snapshot) in snapshots.iter().enumerate() {
            let height = snapshot[0].as_u64().unwrap();
            assert!(
                names::prune(&mut accounts, &mut state, height, Protocol::Roma)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(accounts.root_hash(), funds);
            assert_eq!(state.commitment(commitment).unwrap().is_some(), i == 0);
            assert_eq!(
                state.name(name).unwrap().unwrap().serialize().unwrap(),
                bytes(&case["closing_name"])
            );
            assert_eq!(hex::encode(state.root_hash().unwrap().0), snapshot[1]);
            assert_eq!(hex::encode(state.cache_root_hash().unwrap().0), snapshot[2]);
        }
    }
}
