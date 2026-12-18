use ae_chain::transaction_info::Info;
use ae_codec::api::{self, ApiType};
use ae_node::http::transaction::{self, Location, calls};
use ae_state::calls::Call;
use ae_tx::{SignedTransaction, Transaction, TransactionKind};
use ae_types::Hash256;
use serde_json::Value;

#[test]
fn roma_mined_contract_transactions_and_receipts_match_public_v3() {
    // The storage replay checks these same call IDs and bytes in the
    // canonical microstates after opening the database again.
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../ae-storage/tests/fixtures/roma_call_info.json"
    ))
    .unwrap();
    let limits = transaction::Limits {
        json_bytes: 8 << 20,
        work_bytes: 64 << 20,
        ..Default::default()
    };
    let mut counts = [0; 2];
    for case in cases {
        let expected = &case["transaction"];
        let decode =
            |kind, field: &str| api::decode_as(kind, expected[field].as_str().unwrap()).unwrap();
        let signed =
            SignedTransaction::<Transaction>::decode(&decode(ApiType::Transaction, "encoded_tx"))
                .unwrap();
        let kind = signed.transaction().view().kind();
        match kind {
            TransactionKind::ContractCreate => counts[0] += 1,
            TransactionKind::ContractCall => counts[1] += 1,
            _ => panic!("unexpected transaction {kind:?}"),
        }
        let block = Hash256(
            decode(ApiType::MicroBlockHash, "block_hash")
                .try_into()
                .unwrap(),
        );
        let height = expected["block_height"].as_u64().unwrap();
        assert_eq!(
            transaction::signed(&signed, Location::Mined { height, block }, limits).unwrap(),
            *expected
        );

        let id = hex::decode(case["call_id"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let encoded = hex::decode(case["call"].as_str().unwrap()).unwrap();
        let call = Call::deserialize(id, &encoded).unwrap();
        assert_eq!(call.serialize().unwrap(), encoded);
        assert_eq!(call.height, height.into());
        let info = Info::Call(Box::new(call));
        assert_eq!(calls::info(&info, kind, limits).unwrap(), case["info"]);
    }
    assert_eq!(counts, [5, 2]);
}
