use super::*;
use crate::http::construction::tests::{Mock, hex, order};
use ae_protocol::{NetworkProfile, Protocol};
use ae_tx::{CanonicalTransaction, TransactionLeaf, channels::SignerRequirement};
fn signer(n: u8) -> ae_types::AccountPublicKey {
    let mut seed = [0; 32];
    seed[31] = n;
    ae_crypto::Ed25519SecretKey::from_seed(&seed).public_key()
}
impl Authentication for Mock {
    fn authenticate(
        &mut self,
        _payer: [u8; 32],
        signed: &SignedTransaction<Transaction>,
    ) -> Result<bool, SourceError<Self::Error>> {
        self.trace
            .extend([json!("top_block_hash"), json!("header")]);
        self.failure()?;
        if matches!(self.mode.as_str(), "header_missing" | "header_error") {
            return Err(SourceError::Native);
        }
        self.trace.push(json!("block_state"));
        if self.mode == "state_missing" {
            return Err(SourceError::Native);
        }
        let signers = match signed.transaction().view().leaf() {
            TransactionLeaf::Channel(tx) => match tx.signer_requirement().unwrap() {
                SignerRequirement::Accounts(a) => a,
                SignerRequirement::Channel(key) => {
                    self.trace.push(json!({"channel":hex(&key)}));
                    if self.mode == "channel_error" {
                        return Err(SourceError::Native);
                    }
                    if self.mode == "channel_missing" {
                        return Ok(false);
                    }
                    vec![signer(1), signer(2)]
                }
            },
            leaf => vec![leaf.origin().unwrap()],
        };
        Ok(ae_tx::verify_signatures(
            &signed.transaction().encode(),
            signed.signatures(),
            &signers,
            &NetworkProfile::mainnet(),
            Protocol::try_from(self.protocol).unwrap(),
            true,
        )
        .is_ok())
    }
}
fn corpus() -> Value {
    fn unpack(v: &Value, pool: &[Value]) -> Value {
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
    let v: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_http_paying_construction.json"
    ))
    .unwrap();
    unpack(&v["root"], v["values"].as_array().unwrap())
}
#[test]
fn original_paying_for_construction_bytes_authentication_and_read_order() {
    let corpus = corpus();
    let order = order();
    let keys: Vec<String> = serde_json::from_str(include_str!("../service/keys.json")).unwrap();
    let keys = keys.into_iter().collect();
    let config = Config {
        existing_keys: &keys,
        order: &order,
        limits: Limits::default(),
    };
    let mut failures = vec![];
    let rows = corpus["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3395);
    for row in rows {
        let input = &row["input"];
        let mut source = Mock::new(input["state"].as_str().unwrap());
        source.protocol = input["protocol"].as_u64().unwrap() as u32;
        let undefined = input["undefined"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        let (code, body) = match prepare(&row["body"], &undefined, &mut source, &config) {
            Ok(v) => (200, v),
            Err(Error::Rejected { code, reason }) => (code, json!({"reason":reason})),
            Err(e) => panic!("{}: {e:?}", input["id"]),
        };
        if row["code"] != code || row["result"] != body || row["trace"] != json!(source.trace) {
            failures.push(format!(
                "{} {} {}: {code} {body} vs {} {}; trace {:?} vs {}",
                input["id"],
                input["operation"],
                input["scenario"],
                row["code"],
                row["result"],
                source.trace,
                row["trace"]
            ));
        }
        assert_eq!(row["queue"], "http_update");
        assert_eq!(row["headers"], json!({}));
    }
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures.into_iter().take(35).collect::<Vec<_>>().join("\n")
    );
}

#[test]
fn paying_for_capacity_and_backend_failures_are_not_authentication_rejections() {
    let data = corpus();
    let input = &data["rows"][0]["body"];
    let order = order();
    let keys: Vec<String> = serde_json::from_str(include_str!("../service/keys.json")).unwrap();
    let keys = keys.into_iter().collect();
    for limits in [
        Limits {
            work_bytes: 1,
            ..Default::default()
        },
        Limits {
            input_bytes: 1,
            ..Default::default()
        },
        Limits {
            items: 1,
            ..Default::default()
        },
        Limits {
            output_bytes: 1,
            ..Default::default()
        },
    ] {
        let config = Config {
            existing_keys: &keys,
            order: &order,
            limits,
        };
        assert!(matches!(
            build_paying_for(input, &mut Mock::new("present"), &config),
            Err(Error::Capacity)
        ));
    }
    let config = Config {
        existing_keys: &keys,
        order: &order,
        limits: Default::default(),
    };
    let mut source = Mock::new("present");
    source.operational = true;
    assert!(matches!(
        build_paying_for(input, &mut source, &config),
        Err(Error::Source("storage unavailable"))
    ));
    let mut source = Mock::new("present");
    source.capacity = true;
    assert!(matches!(
        build_paying_for(input, &mut source, &config),
        Err(Error::Capacity)
    ));
}
