use super::*;
use ae_chain::transaction_info::{self, Error, Info, repository::Reader};
use ae_codec::api::{self, ApiType};
use ae_state::contracts::{Nonce, contract_id};

pub(super) fn receipt(
    view: &repo::View<Snapshot<'_>>,
    block: Hash256,
    tx: &ae_tx::ContractTransaction,
    receipt: &J,
    state: &State<'_>,
) -> ([u8; 32], u64) {
    let public = &receipt["public"];
    let contract = &receipt["contract"];
    let owner = tx.signer();
    let key = hash(&contract["pubkey"]).0;
    let height = view.require_header(block).unwrap().common().height;
    assert_eq!(
        public["caller_id"],
        api::encode(ApiType::AccountPubkey, &owner.0)
    );
    assert_eq!(
        public["contract_id"],
        api::encode(ApiType::ContractPubkey, &key)
    );
    assert_eq!(public["height"], height);
    assert_eq!(public["caller_nonce"], tx.nonce().to_u64().unwrap());
    assert_eq!(public["gas_price"], 1);
    assert_eq!(tx.gas_price(), &1u64.into());
    assert_eq!(public["return_type"], "ok");
    assert!(public["log"].as_array().unwrap().is_empty());
    let used = public["gas_used"].as_u64().unwrap();
    assert!(used > 0 && &Unsigned::from(used) <= tx.gas());
    let id = ae_state::calls::call_id(owner.0, tx.nonce(), key).0;
    assert_eq!(hash(&receipt["id"]).0, id);
    let call = state.calls.lookup(&key, id).unwrap().unwrap();
    assert_eq!(call.serialize().unwrap(), bytes(&receipt["encoded"]));
    assert_eq!(call.id, id);
    assert_eq!(call.contract, key);
    assert_eq!(call.caller, tx.actor());
    assert_eq!(&call.nonce, tx.nonce());
    assert_eq!(call.height, height.into());
    assert_eq!(&call.gas_price, tx.gas_price());
    assert_eq!(call.gas_used, used.into());
    assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
    assert_eq!(
        api::encode(ApiType::ContractBytearray, &call.return_value),
        public["return_value"]
    );
    assert!(call.log.is_empty());

    let (loaded, code) = state
        .contracts
        .lookup_with_code(key, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        loaded.contract.serialize().unwrap(),
        bytes(&contract["encoded"])
    );
    assert_eq!(loaded.contract.owner, owner);
    assert_eq!(loaded.contract.deposit, 4u64.into());
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (1, 1)
    );
    assert_eq!(contract["vm_version"], 1);
    assert_eq!(contract["abi_version"], 1);
    assert_eq!(code, bytes(&contract["code"]));
    let store = loaded.store.unwrap().contents().unwrap();
    assert_eq!(
        store.into_iter().collect::<continuation::Pairs>(),
        continuation::pairs(&contract["store"])
    );
    match tx.operation() {
        ae_tx::ContractOperation::Create {
            version,
            code: sent,
            deposit,
            ..
        } => {
            assert_eq!(contract_id(owner, Nonce::Number(tx.nonce())).0, key);
            assert_eq!(&loaded.contract.version, version);
            assert_eq!(&loaded.contract.deposit, deposit);
            assert_eq!(&code, sent);
            assert_eq!(tx.amount(), &1u64.into());
            assert!(call.return_value.is_empty());
        }
        ae_tx::ContractOperation::Call {
            contract,
            abi_version,
            ..
        } => {
            assert_eq!(contract.tag, IdTag::Contract);
            assert_eq!(contract.value, key);
            assert_eq!(abi_version, &1u64.into());
            assert!(!call.return_value.is_empty());
        }
    }

    // Resolve using the persisted location, then test the same call before
    // inclusion and after its generation's calls tree has been cleared.
    let hash = hash(&receipt["transaction_hash"]);
    let signed = view.transaction(hash).unwrap().unwrap();
    assert_eq!(view.location(hash).unwrap(), Some(block));
    let mut reader = Reader::new(view, Default::default()).unwrap();
    let selected =
        transaction_info::select(&signed, block, &mut reader, Default::default()).unwrap();
    assert_eq!(selected, Info::Call(Box::new(call)));
    for absent in [
        Hash256(view.require_header(block).unwrap().common().previous_hash),
        view.canonical_key(height + 1).unwrap().unwrap(),
        view.status().tip.unwrap(),
    ] {
        assert_eq!(
            transaction_info::select(&signed, absent, &mut reader, Default::default()),
            Err(Error::CallNotFound)
        );
    }
    (key, used)
}
