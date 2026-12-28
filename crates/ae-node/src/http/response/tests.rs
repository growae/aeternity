use super::*;

pub(crate) fn corpus() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_surface.json"
    ))
    .unwrap()
}

#[test]
fn json_preserves_jsx_line_separators_in_oracle_text() {
    let text = json!({"query_format":"ask\u{2028}price\u{2029}€\\u2028"});
    let reply = Response::json(200, text.clone());
    assert_eq!(
        reply.body,
        r#"{"query_format":"ask\u2028price\u2029€\\u2028"}"#.as_bytes()
    );
    assert_eq!(serde_json::from_slice::<Value>(&reply.body).unwrap(), text);
    let control = json!(["text", "普通の文字", 7, "\\u2029"]);
    assert_eq!(
        Response::json(200, control.clone()).body,
        serde_json::to_vec(&control).unwrap()
    );
}

#[test]
fn dispatcher_error_pairs_keep_jsx_field_order() {
    for (status, reason, code, expected) in [
        (
            404,
            "Name not found",
            "name_not_found",
            r#"{"reason":"Name not found","error_code":"name_not_found"}"#,
        ),
        (
            400,
            "Invalid hash",
            "invalid_encoding",
            r#"{"reason":"Invalid hash","error_code":"invalid_encoding"}"#,
        ),
        (
            400,
            "a\"b\\c\n\u{2028}",
            "x\u{2029}",
            r#"{"reason":"a\"b\\c\n\u2028","error_code":"x\u2029"}"#,
        ),
    ] {
        let body = json!({"error_code":code,"reason":reason});
        let response = Response::json(status, body.clone());
        assert_eq!(response.body, expected.as_bytes());
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            body
        );
    }
    for (status, body) in [
        (200, json!({"reason":"value","error_code":"test"})),
        (
            400,
            json!({"reason":"value","error_code":"test","details":[]}),
        ),
        (404, json!({"error_code":"test","message":"value"})),
        (500, json!({"reason":"Internal server error"})),
    ] {
        assert_eq!(
            Response::json(status, body.clone()).body,
            serde_json::to_vec(&body).unwrap()
        );
    }
}

#[test]
fn original_cors_and_height_headers_match_preflight_and_normal_requests() {
    let corpus = corpus();
    let rows = corpus["cors"].as_array().unwrap();
    assert_eq!(rows.len(), 192);
    for row in rows {
        let mut config = Config::default();
        let native = &row["config"];
        if let Some(domains) = native["allow_domains"].as_array() {
            config.cors.domains = domains
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
        }
        if let Some(methods) = native["allow_methods"].as_array() {
            config.cors.methods = methods
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect::<Vec<_>>()
                .join(", ");
        }
        config.cors.headers = native["allow_headers"].as_str().map(str::to_owned);
        if let Some(age) = native["max_age"].as_u64() {
            config.cors.max_age = age.into();
        }
        assert!(config.cors.valid());
        let headers = row["request_headers"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
            .collect();
        let mut response = Response::empty(200);
        response.stamp(&config, &headers, row["height"].as_u64());
        assert_eq!(
            serde_json::to_value(response.headers).unwrap(),
            row["headers"],
            "{row}"
        );
        assert_eq!(
            row["action"],
            if row["method"] == "OPTIONS" {
                "stop"
            } else {
                "continue"
            }
        );
    }
}

#[test]
fn original_recursive_integer_conversion_preserves_floats_booleans_and_null() {
    for row in corpus()["converted"].as_array().unwrap() {
        let mut value = row["input"].clone();
        integers_as_strings(&mut value);
        assert_eq!(value, row["output"]);
    }
}

#[test]
fn cors_budget_keeps_the_byte_boundary_and_charges_empty_domain_entries() {
    let mut cors = Cors::default();
    let fixed = cors.methods.len() + cors.max_age.to_string().len();
    cors.domains = vec!["x".repeat((16 << 10) - fixed)];
    assert!(
        cors.valid(),
        "the existing exact byte boundary remains usable"
    );
    cors.domains[0].push('x');
    assert!(
        !cors.valid(),
        "one additional byte still exceeds the budget"
    );

    cors.domains = vec![String::new(); 257];
    assert!(cors.valid(), "empty origins consume bounded list work");
    let input = Headers::from([("origin".into(), String::new())]);
    let mut output = Headers::new();
    cors.apply(&input, &mut output);
    assert_eq!(output["access-control-allow-origin"], "");
    cors.domains = vec![String::new(); 16 << 10];
    assert!(!cors.valid(), "empty entries cannot bypass the work budget");

    cors.domains = vec!["*".into()];
    cors.headers = Some("x".repeat(16 << 10));
    assert!(
        !cors.valid(),
        "configured headers share the original byte limit"
    );
    cors.headers = None;
    cors.max_age = num_bigint::BigInt::from(1) << 4097;
    assert!(!cors.valid(), "the existing integer bound is unchanged");
}

#[test]
fn integer_strings_keep_full_transaction_amounts_and_leave_exponents_numeric() {
    let mut body: Value = serde_json::from_str(
        r#"{"block_height":-1,"tx":{"amount":18446744073709551616000000000000000001},
            "values":[0,1e12,-2E-7,1.0,"003",null]}"#,
    )
    .unwrap();
    let expected: Value = serde_json::from_str(
        r#"{"block_height":"-1","tx":{"amount":"18446744073709551616000000000000000001"},
            "values":["0",1e12,-2E-7,1.0,"003",null]}"#,
    )
    .unwrap();
    integers_as_strings(&mut body);
    assert_eq!(body, expected);
    integers_as_strings(&mut body);
    assert_eq!(body, expected);
}
