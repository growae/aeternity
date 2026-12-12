// Original canonical auction deadlines, refunds, cache transitions and expiry.
use super::*;

fn check_name<S: NodeReader>(trees: &Trees<S, S>, key: [u8; 32], expected: &J) {
    let actual = trees.names.name(key).unwrap();
    if expected["status"] == "absent" {
        assert!(actual.is_none());
    } else {
        let actual = actual.unwrap();
        assert_eq!(actual.serialize().unwrap(), bytes(&expected["encoded"]));
        assert_eq!(actual.owner.value, hash(&expected["owner"]).0);
        assert_eq!(
            actual.status,
            expected["status"].as_str().unwrap().as_bytes()
        );
        assert_eq!(actual.expires_by, number(&expected["ttl"]));
    }
}

pub(super) fn verify(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let observed = &fixture["auction"];
    let name = hash(&observed["hash"]).0;
    let old_name = hash(&fixture["naming"]["hash"]).0;
    let auction: [u8; 33] = bytes(&observed["auction_hash"]).try_into().unwrap();
    assert_eq!(&auction[..32], name);
    assert_eq!(auction[32], 0);
    let rows = fixture["blocks"].as_array().unwrap();
    let steps = observed["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 17);
    for step in steps {
        let row = rows.iter().find(|row| row["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        check_name(&trees, name, &step["name"]);
        check_name(&trees, old_name, &step["previous_name"]);
        let expected = &step["auction"];
        let actual = trees.names.auction(auction).unwrap();
        if expected["status"] == "absent" {
            assert!(actual.is_none());
        } else {
            let actual = actual.unwrap();
            assert_eq!(actual.serialize().unwrap(), bytes(&expected["encoded"]));
            assert_eq!(actual.name_hash, name);
            assert_eq!(actual.bidder.value, hash(&expected["bidder"]).0);
            assert_eq!(actual.bid, number(&expected["bid"]));
            assert_eq!(actual.started, number(&expected["started"]));
            assert_eq!(actual.expires_by, number(&expected["ttl"]));
        }
        for role in ["owner", "miner", "lock"] {
            let expected = &step[role];
            let public = AccountPublicKey(hash(&expected["public"]).0);
            let actual = trees.accounts.lookup(public).unwrap().unwrap();
            assert_eq!(actual.serialize().unwrap(), bytes(&expected["encoded"]));
            assert_eq!(actual.balance(), &number(&expected["balance"]));
            assert_eq!(actual.nonce(), &number(&expected["nonce"]));
        }
        if let Some(value) = step.get("value") {
            let caller = hash(&step["owner"]["public"]).0;
            let contract = hash(&step["contract"]).0;
            let target = if step["label"] == "named_call" {
                name
            } else {
                contract
            };
            let id = call_id(caller, &number(&step["owner"]["nonce"]), target);
            let call = trees.calls.lookup(&target, id.0).unwrap().unwrap();
            assert_eq!(call.contract, contract);
            assert_eq!(call.target(), target);
            assert_eq!(
                ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
                ae_vm_fate::value::Value::Integer(value.as_i64().unwrap().into())
            );
        }
    }
    let step = |label: &str| steps.iter().find(|s| s["label"] == label).unwrap();
    let balance = |label: &str, role: &str| number(&step(label)[role]["balance"]);
    assert_eq!(
        balance("early_bid", "owner"),
        balance("initial", "owner").add(&number(&observed["first_bid"]))
    );
    assert_eq!(
        balance("late_bid", "miner"),
        balance("early_bid", "miner").add(&number(&observed["early_bid"]))
    );
    assert_eq!(balance("initial", "lock"), balance("late_bid", "lock"));
    assert_eq!(
        balance("settled", "lock"),
        balance("late_bid", "lock").add(&number(&observed["final_bid"]))
    );
    assert_eq!(balance("final", "lock"), balance("settled", "lock"));
    assert_eq!(step("initial")["auction"]["ttl"], 684);
    assert_eq!(step("early_bid")["auction"]["ttl"], 684);
    assert_eq!(step("late_bid")["auction"]["ttl"], 840);
    assert_eq!(step("stale_deadline")["auction"]["ttl"], 840);
    assert_eq!(step("before_settle")["name"]["status"], "absent");
    assert_eq!(step("settled")["name"]["ttl"], 180840);
    assert_eq!(step("updated")["name"]["ttl"], 843);
    assert_eq!(step("before_expire")["name"]["status"], "claimed");
    assert_eq!(step("expired")["name"]["status"], "revoked");
    assert_eq!(step("expired")["name"]["ttl"], 2859);
    assert_eq!(step("old_protected")["previous_name"]["status"], "revoked");
    assert_eq!(step("old_deleted")["previous_name"]["status"], "absent");
    assert_eq!(step("protected")["name"]["status"], "revoked");
    assert_eq!(step("deleted")["name"]["status"], "absent");
    let final_trees = view
        .trees(hash(&rows.last().unwrap()["hash"]), Default::default())
        .unwrap();
    assert!(final_trees.names.name(name).unwrap().is_none());
    assert!(final_trees.names.name(old_name).unwrap().is_none());
    assert!(final_trees.names.auction(auction).unwrap().is_none());
    let miner = &observed["final_miner"];
    assert_eq!(
        final_trees
            .accounts
            .lookup(AccountPublicKey(hash(&miner["public"]).0))
            .unwrap()
            .unwrap()
            .serialize()
            .unwrap(),
        bytes(&miner["encoded"])
    );
    let migrated = &fixture["migration"];
    verify_contract(
        &final_trees,
        hash(&migrated["contract"]["pubkey"]).0,
        &migrated["contract"],
    );
}
