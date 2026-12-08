use super::*;
use std::sync::Arc;
use tokio::sync::Semaphore;
#[path = "../../../tests/common/commitment.rs"]
mod fixture;

fn check(response: &Response, expected: &Value, kind: &Value) {
    assert_eq!(
        u64::from(response.status),
        expected["code"].as_u64().unwrap(),
        "{expected}"
    );
    if kind == "stream_error" {
        assert!(response.body.is_empty(), "{expected}");
        assert!(!response.headers.contains_key("x-ae-height"));
        assert!(!response.headers.contains_key("access-control-allow-origin"));
    } else {
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            expected["body"],
            "{expected}"
        );
        for (k, v) in expected["headers"].as_object().unwrap() {
            match k.as_str() {
                "date" | "server" => (),
                "content-length" => {
                    assert_eq!(response.body.len().to_string(), v.as_str().unwrap())
                }
                _ => assert_eq!(response.headers.get(k).map(String::as_str), v.as_str()),
            }
        }
    }
}
#[test]
fn native_commitment_dispatch_preserves_unicode_errors_legacy_salts_and_positive_truncation() {
    let rows = fixture::corpus()["core"].as_array().unwrap();
    assert_eq!(rows.len(), 1171);
    for row in rows {
        let input = &row["input"];
        let failure = input["failure"].as_str().unwrap();
        let ready = failure != "unstable";
        let update = internal::admit(
            ready,
            Arc::new(Semaphore::new(usize::from(failure != "overload"))),
        );
        assert_eq!(
            row["queue"],
            if ready {
                json!("http_update")
            } else {
                Value::Null
            }
        );
        let response = match update {
            Ok(_permit) => body(
                &hex::decode(input["name_hex"].as_str().unwrap()).unwrap(),
                &input["salt"].as_str().unwrap().parse().unwrap(),
            ),
            Err(response) => response,
        };
        check(&response, row, &json!("reply"));
    }
}
#[test]
fn native_commitment_http_composition_preserves_raw_parameters_validation_order_and_schemas() {
    let fixture = fixture::corpus();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3070);
    for row in rows {
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let parsed = request(input["query_base"].as_str().unwrap(), v3);
        assert_eq!(
            row["logic_reads"],
            u64::from(parsed.is_ok()),
            "{input} {row}"
        );
        let mut response = match parsed {
            Err(response) => response,
            Ok(parsed) => {
                let mut params = json!({"name":parsed.name.as_ref().map(|b|json!({"binary":hex::encode_upper(b)})).unwrap_or(json!({"atom":"true"})),"salt":{"integer":parsed.salt.to_string()}});
                if v3 {
                    params["int-as-string"] =
                        json!({"atom":if parsed.strings {"true"}else {"false"}});
                }
                assert_eq!(row["logic_params"]["params"], params, "{input} {row}");
                let response = if input["kind"] == "stub" {
                    Response::json(
                        input["code"].as_u64().unwrap() as u16,
                        input["body"].clone(),
                    )
                } else {
                    let failure = input["failure"].as_str().unwrap();
                    match internal::admit(
                        failure != "unstable",
                        Arc::new(Semaphore::new(usize::from(failure != "overload"))),
                    ) {
                        Ok(_permit) => dispatch(&parsed),
                        Err(response) => response,
                    }
                };
                check(
                    &response,
                    &row["logic_params"]["dispatcher"],
                    &json!("reply"),
                );
                internal::finish(
                    internal::Operation::Commitment,
                    v3,
                    parsed.strings,
                    response,
                )
            }
        };
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        check(
            &response,
            &row["result"]["response"],
            &row["result"]["kind"],
        );
    }
    for version in ["v2", "v3"] {
        let spec = &fixture["catalog"][version];
        let operation = internal::Operation::Commitment;
        assert_eq!(spec["path"], operation.path());
        assert_eq!(spec["tags"], json!(operation.tags()));
    }
}
#[test]
fn commitment_service_bounds_do_not_change_accepted_integer_or_name_semantics() {
    assert_eq!(
        request(
            &format!("name=a.chain&salt={}", "1".repeat(SALT_BYTES + 1)),
            true
        )
        .unwrap_err()
        .status,
        503
    );
    assert_eq!(
        request(&format!("name={}&salt=1", "a".repeat(NAME_BYTES + 1)), true)
            .unwrap_err()
            .status,
        503
    );
    assert_eq!(
        request(&"a".repeat(QUERY_BYTES + 1), false)
            .unwrap_err()
            .status,
        503
    );
    let widest = request(
        &format!("name=a.chain&salt={}", "1".repeat(SALT_BYTES)),
        true,
    )
    .unwrap();
    assert_eq!(dispatch(&widest).status, 200);
    let positive = request(
        &format!("name=a.chain&salt={}", BigInt::from(1u8) << 256),
        false,
    )
    .unwrap();
    assert_eq!(dispatch(&positive).status, 200);
    assert_eq!(
        dispatch(&request("name=a.chain&salt=0", false).unwrap()).status,
        400
    );
    assert_eq!(
        dispatch(&request("name=a.test&salt=0", false).unwrap()).status,
        200
    );
}
#[tokio::test]
async fn commitment_work_credit_is_retained_until_response_release() {
    let mut config = Config {
        body_bytes: 1024,
        ..Default::default()
    };
    config.submissions.work_bytes = (128 << 20) + 1024 * 24;
    let jobs =
        crate::http::jobs::Owner::new(crate::http::jobs::Policy::default(), Default::default())
            .unwrap();
    let service = post::Service::new(&config, jobs.handle()).unwrap();
    let weight = WORK_BYTES + 4096 * 32;
    let reservation = service.reserve_query(weight).unwrap();
    assert_eq!(service.reserve_query(weight).err().unwrap().status, 503);
    let retained = reservation
        .submit(|_| body(b"name.chain", &1.into()))
        .unwrap()
        .retained()
        .await
        .unwrap();
    assert_eq!(retained.value.status, 200);
    assert_eq!(service.reserve_query(weight).err().unwrap().status, 503);
    drop(retained);
    assert!(service.reserve_query(weight).is_ok());
    service.finish().await;
    assert_eq!(
        service.reserve_query(weight).err().unwrap().headers["retry-after"],
        "30"
    );
}
