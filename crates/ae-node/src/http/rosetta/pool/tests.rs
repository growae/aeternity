use super::*;
use std::collections::BTreeMap;

struct Captured<'a> {
    settings: &'a Value,
    transactions: &'a BTreeMap<u64, Arc<Signed>>,
    calls: Vec<&'static str>,
}
fn number(v: &Value) -> Unsigned {
    Unsigned::from_decimal(v.as_number().unwrap().as_str()).unwrap()
}
impl Source for Captured<'_> {
    fn fee(&mut self) -> Result<Unsigned> {
        self.calls.push("fee");
        if self.settings["fee"] == "error" {
            Err(SourceError::Native)
        } else {
            Ok(number(&self.settings["fee"]))
        }
    }
    fn nonce(&mut self, _account: [u8; 32]) -> Result<Option<Unsigned>> {
        self.calls.push("account");
        match self.settings["account"].as_str().unwrap() {
            "missing" => return Ok(None),
            "error" => return Err(SourceError::Native),
            "ga" => return Ok(Some(0.into())),
            _ => (),
        }
        self.calls.push("max_nonce");
        if self.settings["pool_nonce"] == "error" {
            return Err(SourceError::Native);
        }
        let state = number(&self.settings["state_nonce"]);
        let maximum = if self.settings["pool_nonce"].is_null() {
            state
        } else {
            state.max(number(&self.settings["pool_nonce"]))
        };
        Ok(Some(maximum.add(&1.into())))
    }
    fn pending(&mut self) -> Result<Vec<Arc<Signed>>> {
        self.calls.push("pending");
        let Some(nonces) = self.settings["pending"].as_array() else {
            return Err(SourceError::Native);
        };
        Ok(nonces
            .iter()
            .map(|n| self.transactions[&n.as_u64().unwrap()].clone())
            .collect())
    }
}
#[test]
fn original_metadata_nonce_fee_order_and_mempool_hashes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_rosetta_pool.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 66);
    let transactions: BTreeMap<_, _> = fixture["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let tx = Signed::decode(&hex::decode(row["bytes"].as_str().unwrap()).unwrap()).unwrap();
            assert_eq!(
                api::encode(ApiType::TxHash, tx.hash().as_ref()),
                row["hash"]
            );
            (row["nonce"].as_u64().unwrap(), Arc::new(tx))
        })
        .collect();
    for row in fixture["rows"].as_array().unwrap() {
        if row["failure"] != "none" {
            continue;
        }
        let operation = if row["operation"] == "mempool" {
            Operation::Mempool
        } else {
            Operation::Metadata
        };
        let mut source = Captured {
            settings: &row["settings"],
            transactions: &transactions,
            calls: vec![],
        };
        let response = match execute(operation, &row["input"], 5_000_000, &mut source) {
            Ok((code, body)) => Response::json(code, body),
            Err(response) => response,
        };
        assert_eq!(
            json!({"code":response.status,"body":serde_json::from_slice::<Value>(&response.body).unwrap(),"headers":{}}),
            row["response"],
            "{row}"
        );
        assert_eq!(json!(source.calls), row["calls"], "{row}");
        assert_eq!(operation.update(), row["queue"] == "http_update");
    }
}
struct Unavailable;
impl Source for Unavailable {
    fn fee(&mut self) -> Result<Unsigned> {
        Err(SourceError::Operational(Response::unavailable(false)))
    }
    fn nonce(&mut self, _: [u8; 32]) -> Result<Option<Unsigned>> {
        panic!("unavailable fee must short-circuit nonce")
    }
    fn pending(&mut self) -> Result<Vec<Arc<Signed>>> {
        Err(SourceError::Capacity)
    }
}
#[test]
fn operational_failures_do_not_become_native_errors_or_partial_results() {
    let net = json!({"blockchain":"aeternity","network":"ignored"});
    let metadata = json!({"network_identifier":net,"options":{"from":api::encode(ApiType::AccountPubkey,&[1;32])}});
    let result = execute(Operation::Metadata, &metadata, 5_000_000, &mut Unavailable).unwrap_err();
    assert_eq!(result.status, 503);
    assert_eq!(
        execute(
            Operation::Mempool,
            &json!({"network_identifier":net}),
            5_000_000,
            &mut Unavailable
        )
        .unwrap_err()
        .status,
        503
    );
    assert_eq!(
        execute(
            Operation::Metadata,
            &json!({"network_identifier":net,"options":{"from":"bad"}}),
            5_000_000,
            &mut Unavailable
        )
        .unwrap(),
        (500, error(6))
    );
    let large = Unsigned::from_field_bytes(&vec![1; 2049]).unwrap();
    assert!(matches!(decimal(&large), Err(SourceError::Capacity)));
}
