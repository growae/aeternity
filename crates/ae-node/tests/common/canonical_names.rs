// Original canonical naming observations, including named receipt namespaces.
use super::*;

pub(super) fn verify(db: &ae_storage::Database, fixture: &J) {
    let view = db.view().unwrap();
    let naming = &fixture["naming"];
    let name_hash = hash(&naming["hash"]).0;
    let commitment = hash(&naming["commitment"]).0;
    let rows = fixture["blocks"].as_array().unwrap();
    let steps = naming["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 13);
    for step in steps {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let trees = view.trees(hash(&row["hash"]), Default::default()).unwrap();
        let expected = &step["name"];
        let name = trees.names.name(name_hash).unwrap();
        if expected["status"] == "absent" {
            assert!(name.is_none());
        } else {
            let name = name.unwrap();
            assert_eq!(name.serialize().unwrap(), bytes(&expected["encoded"]));
            assert_eq!(name.owner.value, hash(&expected["owner"]).0);
            assert_eq!(name.status, expected["status"].as_str().unwrap().as_bytes());
            assert_eq!(name.expires_by, number(&expected["ttl"]));
            assert_eq!(name.client_ttl, number(&expected["client_ttl"]));
            if step["label"] != "claim" {
                assert_eq!(name.pointers.len(), 2);
                assert!(name.pointers.iter().any(|p| p.key == b"metadata"
                    && matches!(&p.value, ae_state::names::PointerValue::Data(v) if v == b"canonical-name-owner")));
            }
        }
        if step["label"] == "preclaim" {
            assert!(trees.names.commitment(commitment).unwrap().is_some());
        } else {
            assert!(trees.names.commitment(commitment).unwrap().is_none());
        }
        let actor = &step["actor"];
        let public = hash(&actor["public"]).0;
        let account = trees
            .accounts
            .lookup(AccountPublicKey(public))
            .unwrap()
            .unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&actor["encoded"]));
        assert_eq!(account.nonce(), &number(&actor["nonce"]));
        if let Some(value) = step.get("value") {
            let contract = hash(&step["contract"]).0;
            let target = if step["label"].as_str().unwrap().starts_with("named_") {
                name_hash
            } else {
                contract
            };
            let id = call_id(public, &number(&actor["nonce"]), target);
            let call = trees.calls.lookup(&target, id.0).unwrap().unwrap();
            assert_eq!(call.contract, contract);
            assert_eq!(call.target(), target);
            if target != contract {
                assert!(trees.calls.lookup(&contract, id.0).unwrap().is_none());
            }
            assert_eq!(
                ae_vm_fate::encoding::decode(&call.return_value, Default::default()).unwrap(),
                ae_vm_fate::value::Value::Integer(value.as_i64().unwrap().into())
            );
        }
    }
    let last = if fixture.get("auction").is_some() {
        rows.iter()
            .find(|r| r["height"] == 203 && r["kind"] == "key")
            .unwrap()
    } else {
        rows.last().unwrap()
    };
    let trees = view.trees(hash(&last["hash"]), Default::default()).unwrap();
    let name = trees.names.name(name_hash).unwrap().unwrap();
    assert_eq!(
        name.serialize().unwrap(),
        bytes(&naming["final_name"]["encoded"])
    );
    assert_eq!(name.status, b"revoked");
    assert!(name.expires_by > number(&last["height"]));
    assert!(trees.names.commitment(commitment).unwrap().is_none());
    let miner = &naming["final_miner"];
    let account = trees
        .accounts
        .lookup(AccountPublicKey(hash(&miner["public"]).0))
        .unwrap()
        .unwrap();
    assert_eq!(account.serialize().unwrap(), bytes(&miner["encoded"]));
    assert_eq!(account.nonce(), &2.into());

    // The name claim legitimately credits its fee to the lock account after Lima.
    let migrated = &fixture["migration"];
    let lock = AccountPublicKey(hash(&migrated["owner"]["public"]).0);
    let account = trees.accounts.lookup(lock).unwrap().unwrap();
    assert_eq!(account.nonce(), &number(&migrated["owner"]["nonce"]));
    assert_eq!(
        account.balance(),
        &number(&migrated["owner"]["balance"]).add(&number(&naming["name_fee"]))
    );
    let contract = hash(&migrated["contract"]["pubkey"]).0;
    verify_contract(&trees, contract, &migrated["contract"]);
    assert_eq!(
        trees
            .accounts
            .lookup(AccountPublicKey(contract))
            .unwrap()
            .unwrap()
            .serialize()
            .unwrap(),
        bytes(&migrated["account"]["encoded"])
    );
}
