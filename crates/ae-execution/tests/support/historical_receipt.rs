use super::{number, transactions};
use ae_codec::api::{self, ApiType};
use ae_state::calls::ReturnType;
use serde_json::Value as J;

pub(super) fn check_receipt(receipt: &transactions::Receipt, step: &J) {
    assert_eq!(receipt.gas, number(&step["used_gas"]));
    if step["call"].is_null() {
        assert!(receipt.call.is_none());
        return;
    }
    let call = receipt.call.as_ref().unwrap();
    let public = &step["call"]["public"];
    assert_eq!(
        hex::encode(call.serialize().unwrap()),
        step["call"]["encoded"]
    );
    assert_eq!(hex::encode(call.id), step["call"]["id"]);
    assert_eq!(
        call.caller.value.as_slice(),
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(
        call.contract.as_slice(),
        api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(call.gas_used, number(&public["gas_used"]));
    assert_eq!(call.gas_price, number(&public["gas_price"]));
    assert_eq!(call.nonce, number(&public["caller_nonce"]));
    assert_eq!(call.height, number(&public["height"]));
    assert_eq!(call.return_type, ReturnType::Ok);
    assert_eq!(public["return_type"], "ok");
    assert_eq!(
        call.return_value,
        api::decode_as(
            ApiType::ContractBytearray,
            public["return_value"].as_str().unwrap()
        )
        .unwrap()
    );
    let logs = public["log"].as_array().unwrap();
    assert_eq!(call.log.len(), logs.len());
    for (actual, expected) in call.log.iter().zip(logs) {
        assert_eq!(
            actual.address,
            api::decode_as(
                ApiType::ContractPubkey,
                expected["address"].as_str().unwrap()
            )
            .unwrap()
        );
        assert_eq!(
            actual.data,
            api::decode_as(
                ApiType::ContractBytearray,
                expected["data"].as_str().unwrap()
            )
            .unwrap()
        );
        let topics = expected["topics"].as_array().unwrap();
        assert_eq!(actual.topics.len(), topics.len());
        for (actual, expected) in actual.topics.iter().zip(topics) {
            let number = number(expected);
            let raw = number.as_bytes();
            assert!(raw.len() <= 32);
            let mut word = [0; 32];
            word[32 - raw.len()..].copy_from_slice(raw);
            assert_eq!(actual, &word);
        }
    }
}
