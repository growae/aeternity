use super::*;
#[path = "../../../../tests/common/pool_check.rs"]
mod fixture;
#[test]
fn pool_check_native_http_queries_schemas_and_dispatch_errors_match_original() {
    let f = fixture::corpus();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 820);
    let config = Config {
        target: super::super::super::Target::Internal,
        groups: ["internal".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let raw = input["bindings"]["hash"].as_str().unwrap();
        let v3 = row["module"] == "oas_endpoints";
        let request = Request {
            method: "GET".into(),
            path: format!(
                "/{}/debug/check-tx/pool/{raw}",
                if v3 { "v3" } else { "v2" }
            ),
            query: input["query_base"].as_str().unwrap().into(),
            headers: Default::default(),
        };
        let native = &f["core"][input["core_index"].as_u64().unwrap() as usize];
        let body = if input["kind"] == "stub" {
            &input["body"]
        } else {
            &native["response"]["body"]
        };
        let code = if input["kind"] == "stub" {
            input["code"].as_u64().unwrap()
        } else {
            native["response"]["code"].as_u64().unwrap()
        } as u16;
        let mut response = Response::json(code, body.clone());
        if input["kind"] == "real" {
            for (k, v) in native["response"]["headers"].as_object().unwrap() {
                response
                    .headers
                    .insert(k.clone(), v.as_str().unwrap().into());
            }
            if native["input"]["failure"] == "none"
                && let Err(decoded) =
                    super::super::super::delete_transaction::decode(raw.as_bytes())
            {
                assert_eq!(
                    (
                        decoded.status,
                        serde_json::from_slice::<serde_json::Value>(&decoded.body).unwrap()
                    ),
                    (code, body.clone())
                );
            }
        }
        let mut actual =
            super::super::dispatch(plan_checked(&request, &config, || Ok(())), Err(response));
        actual.stamp(
            &config,
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(actual.status),
            expected["code"],
            "{} {}",
            row["id"],
            row["module"]
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(actual.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&actual.body).unwrap(),
                expected["body"],
                "{}",
                row["id"]
            );
        }
        for (k, v) in expected["headers"].as_object().unwrap() {
            if !matches!(k.as_str(), "date" | "server" | "content-length") {
                assert_eq!(
                    actual.headers.get(k).map(String::as_str),
                    v.as_str(),
                    "{} {k}",
                    row["id"]
                );
            }
        }
        assert_eq!(
            plan_checked(&request, &config, || Err(Response::empty(403)))
                .err()
                .unwrap()
                .status,
            403
        );
    }
}
