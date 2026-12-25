use super::*;
use ae_chain::rewards;
use ae_consensus::target::{Target, WorkSample, retarget};
use ae_state::{Trees, accounts::Account};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
pub(super) fn amount(s: &str) -> Unsigned {
    Unsigned::from_decimal(s).unwrap()
}
pub(super) fn owner(row: &Value) -> AccountPublicKey {
    AccountPublicKey(bytes(&row["key"]).try_into().unwrap())
}
fn account(row: &Value, at: &str) -> Account {
    let mut a = Account::new(owner(row), amount(row[at]["balance"].as_str().unwrap()));
    a.set_nonce(row[at]["nonce"].as_u64().unwrap().into());
    a
}
pub(super) fn seed(state: &mut Trees, rows: &Value) {
    for r in rows.as_array().unwrap() {
        state.accounts.enter(&account(r, "before")).unwrap();
    }
}
pub(super) fn check(state: &Trees, rows: &Value) {
    for r in rows.as_array().unwrap() {
        assert_eq!(
            state.accounts.lookup(owner(r)).unwrap(),
            Some(account(r, "after"))
        );
    }
}
pub(super) fn check_root(state: &Trees, expected: &Value) {
    assert_eq!(
        hex::encode(state.accounts.root_hash().unwrap().0),
        expected.as_str().unwrap()
    );
}
pub(super) fn hash(k: &KeyHeader) -> Hash256 {
    Header::Key(k.clone()).hash().unwrap()
}

// Only the key chain is continuous here. Each case supplies the specific
// fee and fraud-report windows it can reconstruct from microblocks.
pub(super) fn key_history(
    first: u64,
    keys: &[KeyHeader],
    network: &NetworkProfile,
) -> rewards::History {
    let mut history = rewards::History::new();
    let mut samples = Vec::new();
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(k.common.height, first + i as u64);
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

    history
}
