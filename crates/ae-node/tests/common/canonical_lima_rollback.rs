// The same synthetic heights and public Lima allocations as the forward fixture.
use super::*;
use ae_storage::Database;

const FORTUNA: usize = 201;
const MIGRATION: usize = 202;
const TIP: usize = 214;

fn check_allocations<S: NodeReader>(before: &Trees<S, S>, after: &Trees<S, S>) {
    let preset =
        ae_chain::forks::public(&ae_protocol::NetworkProfile::mainnet(), Protocol::Lima).unwrap();
    let grants = &preset.allocations;
    assert_eq!((grants.accounts.len(), grants.extra.len()), (702, 1));
    let mut existing = 0;
    for (key, amount) in grants.accounts.iter().chain(&grants.extra) {
        let prior = before.accounts.lookup(*key).unwrap();
        let (balance, nonce) = if let Some(account) = prior {
            existing += 1;
            (account.balance().clone(), account.nonce().clone())
        } else {
            (0u64.into(), 0u64.into())
        };
        let current = after.accounts.lookup(*key).unwrap().unwrap();
        assert_eq!(current.balance(), &balance.add(amount));
        assert_eq!(current.nonce(), &nonce);
    }
    assert_eq!(existing, 35);
}

fn check_lima(db: &Database, fixture: &J, last: usize) {
    let rows = &fixture["blocks"];
    let view = db.view().unwrap();
    let before = view
        .trees(hash(&rows[FORTUNA]["hash"]), Default::default())
        .unwrap();
    let migration = &fixture["migration"];
    let deployed = hash(&migration["contract"]["pubkey"]).0;
    let owner = AccountPublicKey(hash(&migration["owner"]["public"]).0);
    let fate = hash(&fixture["fate_contract"]).0;
    let aevm = hash(&rows[206]["receipts"][0]["contract"]["pubkey"]).0;
    assert!(before.accounts.lookup(owner).unwrap().is_none());
    for key in [deployed, aevm, fate] {
        assert!(!before.contracts.is_contract(key).unwrap());
        assert!(
            before
                .accounts
                .lookup(AccountPublicKey(key))
                .unwrap()
                .is_none()
        );
    }
    if last == FORTUNA {
        assert_eq!(view.canonical_key(189).unwrap(), None);
        return;
    }

    assert_eq!(last, TIP);
    let fork = view
        .trees(hash(&rows[MIGRATION]["hash"]), Default::default())
        .unwrap();
    check_allocations(&before, &fork);
    // The synthetic deployment leaves no call object or fee debit.
    assert!(entries(fork.calls.tree()).is_empty());
    let tip = view
        .trees(hash(&rows[TIP]["hash"]), Default::default())
        .unwrap();
    for trees in [&fork, &tip] {
        verify_contract(trees, deployed, &migration["contract"]);
        let account = trees
            .accounts
            .lookup(AccountPublicKey(deployed))
            .unwrap()
            .unwrap();
        assert_eq!(
            account.serialize().unwrap(),
            bytes(&migration["account"]["encoded"])
        );
        let lock = trees.accounts.lookup(owner).unwrap().unwrap();
        assert_eq!(lock.nonce(), &Unsigned::from(1u64));
        assert_eq!(lock.balance(), &number(&migration["owner_balance_before"]));
    }
    // A full snapshot binds the raw leaves. Also check the decoded contract
    // stores after the final calls to the two contracts created under Lima.
    verify_contract(&tip, aevm, &rows[210]["receipts"][0]["contract"]);
    verify_contract(&tip, fate, &rows[212]["receipts"][0]["contract"]);
    let caller = hash(&fixture["owner"]).0;
    for (i, nonce, value) in [(208usize, 19u64, 43i64), (211, 21, 43), (212, 22, 44)] {
        let trees = view
            .trees(hash(&rows[i]["hash"]), Default::default())
            .unwrap();
        let id = call_id(caller, &nonce.into(), fate);
        let call = trees.calls.lookup(&fate, id.0).unwrap().unwrap();
        assert_eq!(
            ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
            ae_vm_fate::value::Value::Integer(value.into())
        );
    }
    let end = view
        .trees(hash(&rows[213]["hash"]), Default::default())
        .unwrap();
    let id = call_id(caller, &23.into(), deployed);
    let call = end.calls.lookup(&deployed, id.0).unwrap().unwrap();
    assert_eq!(call.return_value, bytes(&fixture["migration_return"]));
}

async fn replay(profile: usize) {
    let input = include_bytes!("../fixtures/fortuna_lima_canonical.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(input).0),
        "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204"
    );
    let chain = Box::pin(replay_phases(
        serde_json::from_slice(input).unwrap(),
        Protocol::Lima,
        profile,
        None,
        false,
    ))
    .await;
    let rows = chain.2["blocks"].as_array().unwrap();
    assert_eq!(rows.len(), TIP + 1);
    assert_eq!(rows[FORTUNA]["kind"], "micro");
    assert_eq!(rows[FORTUNA]["height"], 188);
    assert_eq!(rows[FORTUNA]["protocol"], 3);
    assert_eq!(rows[FORTUNA]["owner"]["nonce"], 13);
    assert_eq!(rows[MIGRATION]["kind"], "key");
    assert_eq!(rows[MIGRATION]["height"], 189);
    assert_eq!(rows[MIGRATION]["owner"]["nonce"], 13);
    assert!(rows[MIGRATION..].iter().all(|row| row["protocol"] == 4));
    assert_eq!(
        rows[MIGRATION..]
            .iter()
            .filter(|row| row["kind"] == "micro")
            .count(),
        10
    );
    // VM6 and FATE deployments fail before Lima. VM3 and VM4 deployments
    // fail after activation, even though existing contracts remain callable.
    minerva_rollback::replay_suffix(&chain, Protocol::Lima, FORTUNA, 4, check_lima).await;
}

#[tokio::test]
async fn fortuna_micro_rollback_restores_lima_migration_and_receipts_profile_0() {
    replay(0).await;
}

#[tokio::test]
async fn fortuna_micro_rollback_restores_lima_migration_and_receipts_profile_1() {
    replay(1).await;
}
