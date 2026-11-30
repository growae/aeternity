use super::*;

#[test]
fn gas_price_parser_and_success_match_native_schema_update_and_cached_reads() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_admin_gas_price.json"
    ))
    .unwrap();
    for row in fixture["cases"].as_array().unwrap() {
        let args = row["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        let parsed = Request::parse(args);
        assert_eq!(parsed.is_ok(), row["accepted"].as_bool().unwrap(), "{row}");
        if let Ok(request) = parsed {
            assert!(request.operation.mutates());
            assert_eq!(
                request.timeout.as_millis(),
                row["timeout"].as_u64().unwrap() as u128
            );
            let admission::Decoded::SetMinerGasPrice(price) =
                admission::decode(request.operation).unwrap()
            else {
                panic!()
            };
            assert_eq!(Response::gas(&price).text, row["price"]);
            assert_eq!(Response::updated_gas(&price).text, row["stdout"]);
            assert_eq!(row["preserved_unrelated"], true);
            assert_eq!(row["cached_read_matches"], true);
            assert_eq!(row["notification"], true);
        }
    }
    for number in [
        "9".repeat(2468),
        (num_bigint::BigUint::from(1u8) << 8192usize).to_str_radix(10),
    ] {
        assert!(
            Request::parse(vec![
                "tx_pool".into(),
                "miner_gas_price".into(),
                "set".into(),
                number
            ])
            .is_err()
        );
    }
}
