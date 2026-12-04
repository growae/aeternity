use super::*;
use serde_json::Value;

#[test]
fn original_channel_count_wrappers_ignore_queries_and_preserve_schemas_and_errors() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_channel_count.json"
    ))
    .unwrap();
    let operation = internal::Operation::ChannelCount;
    for version in ["v2", "v3"] {
        assert_eq!(fixture["catalog"][version]["path"], operation.path());
        assert_eq!(fixture["catalog"][version]["tags"], json!(operation.tags()));
        assert!(operation.available(version == "v3") && operation.debug());
    }
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 1456);
    for row in fixture["rows"].as_array().unwrap() {
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        assert_eq!(row["logic_reads"], 1, "{row}");
        let mut response = Response::json(
            input["code"].as_u64().unwrap() as u16,
            input["body"].clone(),
        );
        response.headers.extend(
            input["headers"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap().into())),
        );
        let mut response = internal::finish(operation, v3, false, response);
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"].as_u64().unwrap(),
            "{row}"
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            assert!(!response.headers.contains_key("x-ae-height"));
            assert!(!response.headers.contains_key("access-control-allow-origin"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{row}"
            );
            for (key, value) in expected["headers"].as_object().unwrap() {
                match key.as_str() {
                    "date" | "server" => (),
                    "content-length" => {
                        assert_eq!(response.body.len().to_string(), value.as_str().unwrap())
                    }
                    _ => assert_eq!(
                        response.headers.get(key).map(String::as_str),
                        value.as_str(),
                        "{row}"
                    ),
                }
            }
        }
    }
    for row in fixture["counter"]["faults"].as_array().unwrap() {
        let response = Response::unavailable(row["failure"] == "overload");
        assert_eq!(u64::from(response.status), row["code"].as_u64().unwrap());
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"]
        );
        // Dispatcher headers precede the HTTP layer's content-type header.
        for (key, value) in row["headers"].as_object().unwrap() {
            assert_eq!(
                response.headers.get(key).map(String::as_str),
                value.as_str()
            );
        }
    }
}
