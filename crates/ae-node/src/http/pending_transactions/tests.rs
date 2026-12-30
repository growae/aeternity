use super::*;
use ae_mempool::pool::{Key, Signed};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
#[path = "../../../tests/common/pending_transactions.rs"]
mod fixture;

fn replay(i: &Value) -> Result<transaction::PendingPage, Response> {
    let updates = Arc::new(tokio::sync::Semaphore::new(usize::from(
        i["failure"] != "overload",
    )));
    let _permit = internal::admit(i["failure"] != "unstable", updates)?;
    if i["kind"] != "real" {
        return Err(Response::internal());
    }
    // Reconstruct the controlled tables. The policy crate independently
    // compares its actual complete/visited merge with these native captures.
    let mut txs = Vec::new();
    for field in ["active", "visited"] {
        let mut table = BTreeMap::new();
        for wire in i[field].as_array().unwrap() {
            let tx =
                Arc::new(Signed::decode(&hex::decode(wire.as_str().unwrap()).unwrap()).unwrap());
            table.insert(Key::of(&tx).unwrap(), tx);
        }
        txs.extend(table);
    }
    txs.sort_by(|a, b| a.0.cmp(&b.0));
    render(&txs.into_iter().map(|(_, tx)| tx).collect::<Vec<_>>())
}
#[test]
fn original_pending_dispatch_preserves_complete_transaction_clients_and_failures() {
    let f = fixture::corpus();
    let rows = f["dispatch"].as_array().unwrap();
    assert_eq!(rows.len(), 88);
    for row in rows {
        let r = replay(&row["input"])
            .map(|page| Response::json(200, page.body))
            .unwrap_or_else(|error| error);
        assert_eq!(
            u64::from(r.status),
            row["code"],
            "{}",
            row["input"]["label"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&r.body).unwrap(),
            row["body"]
        );
        for (k, v) in row["headers"].as_object().unwrap() {
            assert_eq!(r.headers.get(k).map(String::as_str), v.as_str());
        }
    }
}
#[test]
fn native_pending_http_preserves_version_queries_schemas_and_response_errors() {
    let f = fixture::corpus();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 932);
    for row in rows {
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let strings = if v3 {
            super::super::transport::strings(input["query_base"].as_str().unwrap())
        } else {
            Ok(false)
        };
        assert_eq!(row["logic_reads"], u64::from(strings.is_ok()));
        let mut response = match strings {
            Err(r) => r,
            Ok(strings) if input["kind"] == "real" => finish(replay(&input["core"]), v3, strings),
            Ok(strings) => internal::finish(
                internal::Operation::PendingTransactions,
                v3,
                strings,
                Response::json(
                    input["code"].as_u64().unwrap() as u16,
                    input["body"].clone(),
                ),
            ),
        };
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"],
            "{} {v3}",
            input["id"]
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            assert!(!response.headers.contains_key("x-ae-height"));
            assert!(!response.headers.contains_key("access-control-allow-origin"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{} {v3}",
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
    for version in ["v2", "v3"] {
        let op = internal::Operation::PendingTransactions;
        assert_eq!(f["catalog"][version]["path"], op.path());
        assert_eq!(f["catalog"][version]["spec"]["tags"], json!(op.tags()));
        assert!(op.debug());
    }
}
#[test]
fn pending_local_capacity_and_owner_failures_are_distinct_from_invalid_transactions() {
    for e in [
        worker::Error::Saturated,
        worker::Error::RequestTooLarge,
        worker::Error::Service(ae_storage::pool::Failure::Policy(
            ae_mempool::pool::Error::ResourceLimit,
        )),
    ] {
        let r = failure(e);
        assert_eq!(r.status, 503);
        assert_eq!(r.headers["retry-after"], "3");
    }
    let stopped = failure(worker::Error::Stopped);
    assert_eq!(stopped.status, 503);
    assert_eq!(stopped.headers["retry-after"], "30");
    assert_eq!(failure(worker::Error::Disconnected).status, 500);
}

#[path = "../../../tests/common/pending_oracle.rs"]
mod oracle_pages;

#[test]
fn pending_oracle_pool_preserves_complete_native_pages() {
    oracle_pages::check(|pool, _, v3, strings| {
        let page = pool.pending(Default::default()).unwrap();
        let response = finish(render(&page), v3, strings);
        (response.status, response.body)
    });
}

#[tokio::test]
async fn pending_list_retains_submission_capacity_until_response_release() {
    let config = Config::default();
    let jobs =
        crate::http::jobs::Owner::new(crate::http::jobs::Policy::default(), Default::default())
            .unwrap();
    let service = post::Service::new(&config, jobs.handle()).unwrap();
    let capacity = config.submissions.work_bytes / REQUEST_BYTES;
    assert_eq!(capacity, 4);
    let mut jobs_pending = Vec::new();
    for i in 0..capacity {
        let tx = oracle_pages::oracle(ae_types::AccountPublicKey([1; 32]), &[0; 4096], 1);
        let ticket = service
            .reserve_query(REQUEST_BYTES)
            .unwrap()
            .submit(move |_| finish(render(&[tx]), true, i % 2 == 0))
            .unwrap();
        jobs_pending.push(ticket);
    }
    // Both queued requests and unread results retain their reservations.
    assert_eq!(
        service.reserve_query(REQUEST_BYTES).err().unwrap().status,
        503
    );
    let mut replies = Vec::new();
    for ticket in jobs_pending {
        let held = ticket.retained().await.unwrap();
        assert_eq!(held.value.status, 200);
        replies.push(held);
    }
    assert_eq!(
        service.reserve_query(REQUEST_BYTES).err().unwrap().status,
        503
    );
    drop(replies.pop().unwrap());
    let replacement = service.reserve_query(REQUEST_BYTES).unwrap();
    assert_eq!(
        service.reserve_query(REQUEST_BYTES).err().unwrap().status,
        503
    );
    drop((replacement, replies));
    service.finish().await;
}

#[test]
fn pending_oracle_exact_snapshot_limit_and_one_byte_over() {
    use ae_mempool::pool::{Pool, accounts::Limits};
    let sender = ae_types::AccountPublicKey([1; 32]);
    let limits = Limits::default();
    for (extra, expected) in [
        (
            0,
            "8deffb7cea3fc983222197e08b8e4d8972cdf5150647bc173a2ff330d2bfb6a5",
        ),
        (
            1,
            "f3eea165d13b65b9aa5984aa6f8a7450363ca4f03de03809b5393631a34a7d03",
        ),
    ] {
        let mut pool = Pool::new(Default::default(), Default::default(), 0);
        for nonce in 1..=12u8 {
            let size = if nonce == 12 {
                698_791 + extra
            } else {
                698_783
            };
            let tx = oracle_pages::oracle(sender, &vec![b'T'; size], nonce);
            pool.force_push(tx, Default::default()).unwrap();
        }
        // The original 64-bit fixture counts one pointer per stored record.
        let weight = limits.bytes + extra - 12 * 8 + 12 * std::mem::size_of::<Arc<Signed>>();
        for owner in [None, Some(sender)] {
            let read = |bytes| {
                pool.pending_snapshot(owner, Limits { bytes, ..limits }, |n| {
                    assert_eq!(n, weight);
                    Ok(())
                })
            };
            assert!(read(weight - 1).is_err());
            let page = read(weight).unwrap();
            assert_eq!(page.len(), 12);
            assert_eq!(read(limits.bytes).is_ok(), weight <= limits.bytes);
            if owner.is_none() {
                let response = finish(render(&page), true, false);
                assert_eq!(response.status, 200);
                assert_eq!(hex::encode(ae_crypto::sha256(&response.body).0), expected);
            }
        }
    }
}
