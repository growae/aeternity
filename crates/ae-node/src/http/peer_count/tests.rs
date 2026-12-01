use super::*;

fn corpus() -> Value {
    fn unpack(v: &Value, pool: &Value) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            Value::Object(m) => m
                .iter()
                .map(|(k, v)| (k.clone(), unpack(v, pool)))
                .collect(),
            Value::Array(a) => a.iter().map(|v| unpack(v, pool)).collect(),
            _ => v.clone(),
        }
    }
    let f: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_peer_count.json"
    ))
    .unwrap();
    unpack(&f["root"], &f["values"])
}

#[tokio::test]
async fn original_peer_count_dispatch_preserves_sequential_selection_and_first_failure() {
    let fixture = corpus();
    let rows = fixture["dispatch"].as_array().unwrap();
    assert_eq!(rows.len(), 27);
    for row in rows {
        let input = &row["input"];
        let updates = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let held =
            (input["failure"] == "overload").then(|| updates.clone().try_acquire_owned().unwrap());
        let mut reads = vec![];
        let response = match internal::admit(input["failure"] != "unstable", updates.clone()) {
            Err(r) => r,
            Ok(_permit) => collect(|selection| {
                let n = SELECTIONS.iter().position(|s| *s == selection).unwrap() + 1;
                reads.push(n);
                std::future::ready(if input["fail_at"] == n {
                    Err(match input["mode"].as_str().unwrap() {
                        "rejected" => failure(network::Error::Busy),
                        "timeout" => Response::unavailable(false),
                        _ => failure(network::Error::Closed),
                    })
                } else {
                    Ok(input["counts"][n - 1].as_u64().unwrap() as usize)
                })
            })
            .await
            .map(|c| Response::json(200, body(c)))
            .unwrap_or_else(|r| r),
        };
        assert_eq!(json!(reads), row["reads"], "{row}");
        assert_eq!(u64::from(response.status), row["code"]);
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"]
        );
        for (k, v) in row["headers"].as_object().unwrap() {
            assert_eq!(response.headers.get(k).map(String::as_str), v.as_str());
        }
        assert_eq!(
            row["queue"],
            if input["failure"] == "unstable" {
                Value::Null
            } else {
                json!("http_update")
            }
        );
        drop(held);
        assert_eq!(updates.available_permits(), 1);
    }
}

#[test]
fn original_peer_count_http_wrapper_matches_integer_modes_schemas_and_stream_errors() {
    let fixture = corpus();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1144);
    for row in rows {
        assert_eq!(row["module"], "oas_endpoints");
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        let strings = super::super::transport::strings(row["query"]["query"].as_str().unwrap());
        assert_eq!(row["logic_reads"], u64::from(strings.is_ok()));
        let mut response = strings
            .map(|s| {
                let mut r = Response::json(
                    input["code"].as_u64().unwrap() as u16,
                    input["body"].clone(),
                );
                r.headers.extend(
                    input["headers"]
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_str().unwrap().into())),
                );
                internal::finish(internal::Operation::PeerCount, true, s, r)
            })
            .unwrap_or_else(|r| r);
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"],
            "{row} {input}"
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
            for (k, v) in expected["headers"].as_object().unwrap() {
                if k == "content-length" {
                    assert_eq!(response.body.len().to_string(), v.as_str().unwrap());
                } else if !matches!(k.as_str(), "date" | "server") {
                    assert_eq!(response.headers.get(k).map(String::as_str), v.as_str());
                }
            }
        }
    }
    let op = internal::Operation::PeerCount;
    assert_eq!(fixture["catalog"]["v2"], json!({}));
    assert_eq!(fixture["catalog"]["v3"][op.id()]["path"], op.path());
    assert_eq!(fixture["catalog"]["v3"][op.id()]["tags"], json!(op.tags()));
    assert!(!op.debug() && !op.available(false) && op.available(true));
}
