use super::*;
use ae_codec::headers::HeaderMode;
use num_traits::ToPrimitive;

struct Captured<'a> {
    settings: &'a Value,
    headers: &'a [Header],
    calls: Vec<Value>,
}
fn raw_hash(h: Hash256) -> Value {
    json!(hex::encode_upper(h.as_ref()))
}
fn numeric(n: &BigInt) -> Value {
    serde_json::from_str(&n.to_string()).unwrap()
}
impl Captured<'_> {
    fn missing(&self, n: usize) -> bool {
        self.settings["missing"]
            .as_array()
            .unwrap()
            .contains(&json!(n))
    }
}
impl Source for Captured<'_> {
    fn top_key(&mut self) -> Result<Option<Header>> {
        self.calls.push(json!("top"));
        Ok(self.settings["top"]
            .as_u64()
            .map(|n| self.headers[n as usize].clone()))
    }
    fn header(&mut self, h: Hash256) -> Result<Option<Header>> {
        self.calls.push(json!({"hash":raw_hash(h)}));
        Ok(self
            .headers
            .iter()
            .enumerate()
            .find(|(i, k)| hash(k).unwrap() == h && !self.missing(*i))
            .map(|(_, k)| k.clone()))
    }
    fn key(&mut self, height: &BigInt) -> Result<Option<Header>> {
        self.calls.push(json!({"height":numeric(height)}));
        Ok(height
            .to_usize()
            .filter(|n| *n < 3 && !self.missing(*n))
            .map(|n| self.headers[n].clone()))
    }
    fn genesis(&mut self) -> Result<Header> {
        self.calls.push(json!("genesis"));
        Ok(self.headers[0].clone())
    }
    fn balance(&mut self, key: [u8; 32], selection: Selection) -> Result<Unsigned> {
        let key = hex::encode_upper(key);
        let height = match selection {
            Selection::Height(h) => {
                self.calls
                    .push(json!({"account_height":numeric(&h),"key":key}));
                h.to_usize()
            }
            Selection::Hash(h) => {
                self.calls
                    .push(json!({"account_hash":raw_hash(h),"key":key}));
                self.headers.iter().position(|k| hash(k).unwrap() == h)
            }
        };
        if self.settings["account"] != "present" {
            return Err(Error::Native);
        };
        height
            .filter(|n| *n < 3)
            .map(|n| Unsigned::from((n * 100 + 7) as u64))
            .ok_or(Error::Native)
    }
    fn sync(&mut self) -> Result<Value> {
        self.calls.push(json!("sync"));
        let s = self.settings["sync"].as_array().ok_or(Error::Native)?;
        Ok(sync_status(s[0].as_bool().unwrap(), &s[1], s[2].clone()))
    }
    fn peers(&mut self) -> Result<Vec<Peer>> {
        self.calls.push(json!("peers"));
        let peers = self.settings["peers"].as_array().ok_or(Error::Native)?;
        Ok(peers
            .iter()
            .map(|p| {
                let mut key = [0; 32];
                key[24..].copy_from_slice(&p["key"].as_u64().unwrap().to_be_bytes());
                Peer {
                    key,
                    host: p["host"].clone(),
                    port: p["port"].clone(),
                }
            })
            .collect())
    }
}
#[test]
fn original_chain_selection_closing_balances_and_status_lookup_order() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_rosetta_chain.json"
    ))
    .unwrap();
    let headers: Vec<_> = fixture["headers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            let h = Header::decode(
                &hex::decode(v["bytes"].as_str().unwrap()).unwrap(),
                HeaderMode::ProofOfWork,
            )
            .unwrap();
            assert_eq!(
                identifier(&h).unwrap(),
                json!({"hash":v["hash"],"index":v["height"]})
            );
            h
        })
        .collect();
    let mut count = 0;
    for row in fixture["rows"].as_array().unwrap() {
        if row["failure"] != "none" || row["operation"] == "constructionSubmit" {
            continue;
        }
        count += 1;
        let op = if row["operation"] == "networkStatus" {
            Operation::NetworkStatus
        } else {
            Operation::AccountBalance
        };
        let mut source = Captured {
            settings: &row["settings"],
            headers: &headers,
            calls: vec![],
        };
        let response = match execute(op, &row["input"], b"ae_mainnet", &mut source) {
            Ok((code, body)) => Response::json(code, body),
            Err(response) => response,
        };
        assert_eq!(
            json!({"code":response.status,"body":serde_json::from_slice::<Value>(&response.body).unwrap(),"headers":{}}),
            row["response"],
            "{row}"
        );
        assert_eq!(json!(source.calls), row["calls"], "{row}");
        assert!(!op.update());
        assert_eq!(row["queue"], "http_read");
    }
    assert!(count > 100);
}
#[test]
fn invalid_network_and_resource_bounds_precede_chain_reads() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_rosetta_chain.json"
    ))
    .unwrap();
    let settings = &fixture["rows"][0]["settings"];
    let mut source = Captured {
        settings,
        headers: &[],
        calls: vec![],
    };
    let mut body = json!({"network_identifier":{"blockchain":"aeternity","network":"wrong"},"account_identifier":{"address":"bad"}});
    assert_eq!(
        execute(Operation::AccountBalance, &body, b"ae_mainnet", &mut source).unwrap(),
        (500, error(2))
    );
    body["network_identifier"]["network"] = json!("ae_mainnet");
    body["account_identifier"]["address"] = json!(format!("ak_{}", "1".repeat(4097)));
    assert_eq!(
        execute(Operation::AccountBalance, &body, b"ae_mainnet", &mut source)
            .unwrap_err()
            .status,
        503
    );
    assert!(source.calls.is_empty());
    assert_eq!(
        sync_status(false, &json!(100), json!(9)),
        json!({"synced":false,"target_index":9})
    );
    assert_eq!(
        sync_status(false, &json!(100.0), json!(9)),
        json!({"synced":true})
    );
}

mod progress;
