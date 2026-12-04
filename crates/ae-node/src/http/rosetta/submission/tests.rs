use super::*;

struct Captured<'a> {
    mode: &'a str,
    calls: Vec<Value>,
}
impl Sink for Captured<'_> {
    fn push(&mut self, tx: Arc<Signed>) -> Result<(), Error> {
        self.calls.push(json!({"push":hex::encode_upper(tx.encode()),"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())}));
        match self.mode {
            "ok" => Ok(()),
            "error" => Err(Error::Rejected),
            _ => Err(Error::Native),
        }
    }
}
#[test]
fn original_submit_decoding_canonicalization_and_pool_rejections() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_rosetta_chain.json"
    ))
    .unwrap();
    let mut accepted = 0;
    for row in fixture["rows"].as_array().unwrap() {
        if row["failure"] != "none" || row["operation"] != "constructionSubmit" {
            continue;
        }
        let mut sink = Captured {
            mode: row["settings"]["push"].as_str().unwrap(),
            calls: vec![],
        };
        let response = match execute(&row["input"], 5_000_000, &mut sink) {
            Ok((code, body)) => Response::json(code, body),
            Err(response) => response,
        };
        assert_eq!(
            json!({"code":response.status,"body":serde_json::from_slice::<Value>(&response.body).unwrap(),"headers":{}}),
            row["response"],
            "{row}"
        );
        assert_eq!(json!(sink.calls), row["calls"], "{row}");
        assert!(sink.calls.len() <= 1);
        assert_eq!(row["queue"], "http_update");
        if response.status == 200 {
            accepted += 1;
        }
    }
    assert_eq!(accepted, 149);
}
#[test]
fn accepted_reply_uncertainty_is_not_reported_as_pool_rejection() {
    for error in [
        worker::Error::Timeout,
        worker::Error::Disconnected,
        worker::Error::Stopped,
        worker::Error::Panicked,
    ] {
        assert!(matches!(failure(error, true), Error::Native));
    }
    assert!(matches!(failure(worker::Error::Stopped,false),Error::Operational(r)if r.status==503));
    assert!(matches!(
        failure(
            worker::Error::Service(pool::Failure::Policy(policy::Error::TooLowFee)),
            true
        ),
        Error::Rejected
    ));
    assert!(
        matches!(failure(worker::Error::Service(pool::Failure::Policy(policy::Error::ResourceLimit)),true),Error::Operational(r)if r.status==503)
    );
    let mut sink = Captured {
        mode: "ok",
        calls: vec![],
    };
    let body = json!({"network_identifier":{"blockchain":"aeternity","network":"ignored"},"signed_transaction":format!("nm_{}","1".repeat(4097))});
    assert_eq!(
        execute(&body, 5_000_000, &mut sink).unwrap_err().status,
        503
    );
    assert!(sink.calls.is_empty());
}
