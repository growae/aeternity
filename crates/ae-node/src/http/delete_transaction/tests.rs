use super::*;
use std::sync::Arc;
#[path = "../../../tests/common/delete_transaction.rs"]
mod fixture;

fn replay(input: &Value, request: &Value) -> Response {
    let updates = Arc::new(tokio::sync::Semaphore::new(usize::from(
        input["failure"] != "overload",
    )));
    let _permit = match internal::admit(input["failure"] != "unstable", updates) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let Some(hash) = request.get("hash") else {
        return Response::internal();
    };
    if hash == "$undefined" {
        return Response::json(400, json!({"reason":"Not found: hash"}));
    }
    let raw = if let Some(raw) = hash.as_str() {
        raw.as_bytes().to_vec()
    } else if let Some(bytes) = hash["bytes"].as_str() {
        hex::decode(bytes).unwrap()
    } else {
        vec![]
    };
    let hash = match decode(&raw) {
        Ok(h) => h,
        Err(r) => return r,
    };
    if input["fault"] == true {
        return result(Err(worker::Error::Disconnected));
    }
    let target =
        ae_mempool::pool::Signed::decode(&hex::decode(input["target"].as_str().unwrap()).unwrap())
            .unwrap();
    let other =
        ae_mempool::pool::Signed::decode(&hex::decode(input["other"].as_str().unwrap()).unwrap())
            .unwrap();
    let location = if hash == other.hash() {
        "pool"
    } else if hash == target.hash() {
        input["location"].as_str().unwrap()
    } else {
        "unknown"
    };
    result(match location {
        "pool" => Ok(()),
        "included" => Err(worker::Error::Service(Failure::Policy(
            ae_mempool::pool::Error::AlreadyAccepted,
        ))),
        _ => Err(worker::Error::Service(Failure::Policy(
            ae_mempool::pool::Error::NotFound,
        ))),
    })
}
#[test]
fn original_delete_dispatch_preserves_hash_errors_stability_and_storage_results() {
    let f = fixture::corpus();
    let rows = f["core"].as_array().unwrap();
    assert_eq!(rows.len(), 75);
    for row in rows {
        let response = replay(&row["input"], &row["request"]);
        assert_eq!(
            u64::from(response.status),
            row["first"]["code"],
            "{}",
            row["input"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["first"]["body"]
        );
        for (k, v) in row["first"]["headers"].as_object().unwrap() {
            assert_eq!(response.headers.get(k).map(String::as_str), v.as_str());
        }
    }
}
#[test]
fn native_delete_http_ignores_queries_and_validates_v3_responses() {
    let f = fixture::corpus();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 402);
    assert!(f["catalog"]["v2"].as_array().unwrap().is_empty());
    for row in rows {
        assert_eq!(row["module"], "oas_endpoints");
        assert_eq!(row["logic_reads"], 1);
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let response = if input["kind"] == "real" {
            replay(&input["core"], &input["bindings"])
        } else {
            Response::json(
                input["code"].as_u64().unwrap() as u16,
                input["body"].clone(),
            )
        };
        let mut response = finish(response);
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"],
            "{}",
            input["id"]
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            assert!(!response.headers.contains_key("x-ae-height"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{}",
                input["id"]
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
}
#[test]
fn deletion_capacity_and_lost_receipts_do_not_claim_consensus_rejection_or_success() {
    assert_eq!(decode(&[b'1'; 129]).unwrap_err().status, 400);
    for e in [worker::Error::Saturated, worker::Error::RequestTooLarge] {
        let r = result(Err(e));
        assert_eq!(r.status, 503);
        assert_eq!(r.headers["retry-after"], "3");
    }
    for e in [worker::Error::Timeout, worker::Error::Disconnected] {
        assert_eq!(result(Err(e)).status, 500);
    }
    let r = result(Err(worker::Error::Stopped));
    assert_eq!(r.status, 503);
    assert_eq!(r.headers["retry-after"], "30");
}
