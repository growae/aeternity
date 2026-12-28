use super::*;
use ae_tx::CanonicalTransaction;

struct Fixture<'a> {
    row: &'a Value,
    headers: Vec<Header>,
    txs: Vec<Arc<Signed>>,
    micro: Header,
    calls: Vec<Value>,
}
impl Fixture<'_> {
    fn settings(&self) -> &Value {
        &self.row["settings"]
    }
    fn located(&self) -> Location {
        match self.settings()["location"].as_str().unwrap() {
            "pool" => Location::Pool,
            "none" => Location::Unknown,
            "missing_block" => {
                let mut h = [0; 32];
                h[31] = 99;
                Location::Block(Hash256(h))
            }
            _ => Location::Block(hash(&self.micro).unwrap()),
        }
    }
    fn lookup(&self, h: Hash256) -> Option<Arc<Signed>> {
        self.txs.iter().find(|t| t.hash() == h).cloned()
    }
    fn header_value(&self, h: Hash256) -> Option<Header> {
        self.headers
            .iter()
            .enumerate()
            .find(|(n, k)| {
                hash(k).unwrap() == h
                    && !self.settings()["missing"]
                        .as_array()
                        .unwrap()
                        .contains(&json!(*n))
            })
            .map(|(_, h)| h.clone())
            .or_else(|| {
                (hash(&self.micro).unwrap() == h && self.settings()["micro_available"] == true)
                    .then(|| self.micro.clone())
            })
    }
}
impl Source for Fixture<'_> {
    fn height(&mut self, h: &BigInt) -> Result<Option<Header>> {
        self.calls
            .push(json!({"height":h.to_string().parse::<serde_json::Number>().unwrap()}));
        Ok(self
            .headers
            .iter()
            .enumerate()
            .find(|(n, _)| {
                h == &BigInt::from(*n)
                    && !self.settings()["missing"]
                        .as_array()
                        .unwrap()
                        .contains(&json!(*n))
            })
            .map(|(_, h)| h.clone()))
    }
    fn header(&mut self, h: Hash256) -> Result<Option<Header>> {
        self.calls.push(json!({"block":hex::encode_upper(h.0)}));
        Ok(self.header_value(h))
    }
    fn find(&mut self, h: Hash256) -> Result<Option<(Location, Arc<Signed>)>> {
        self.calls.push(json!({"find":hex::encode_upper(h.0)}));
        let location = self.located();
        Ok(self
            .lookup(h)
            .and_then(|tx| (location != Location::Unknown).then_some((location, tx))))
    }
    fn location(&mut self, h: Hash256) -> Result<Location> {
        self.calls.push(json!({"location":hex::encode_upper(h.0)}));
        Ok(if self.lookup(h).is_some() {
            self.located()
        } else {
            Location::Unknown
        })
    }
    fn signed(&mut self, h: Hash256) -> Result<Option<Arc<Signed>>> {
        self.calls.push(json!({"signed":hex::encode_upper(h.0)}));
        Ok(if self.settings()["signed"] == false {
            None
        } else {
            self.lookup(h)
        })
    }
    fn block(&mut self, h: Hash256) -> Result<Option<Block>> {
        self.calls.push(json!({"block":hex::encode_upper(h.0)}));
        Ok(self.header_value(h).map(|header| Block {
            transactions: matches!(header, Header::Micro(_)).then(|| {
                self.settings()["micro_txs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|i| self.txs[i.as_u64().unwrap() as usize].clone())
                    .collect()
            }),
            header,
        }))
    }
    fn pending_before(
        &mut self,
        account: Option<AccountPublicKey>,
        nonce: &Unsigned,
    ) -> Result<Vec<Arc<Signed>>> {
        self.calls.push(
            json!({"peek":hex::encode_upper(account.unwrap().0),"nonce":nonce.to_u64().unwrap()-1}),
        );
        if self.settings()["pool"] == "error" {
            return Err(Error::Native);
        }
        Ok(self.settings()["pool"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| self.txs[i.as_u64().unwrap() as usize].clone())
            .filter(|t| {
                t.transaction().view().origin().ok() == account
                    && &t.transaction().view().nonce() < nonce
            })
            .collect())
    }
}
#[test]
fn mempool_transaction_requires_origin_before_peek_even_at_nonce_zero() {
    let records = crate::http::json_fixture("erlang_transaction_client.json");
    let blocks = crate::http::json_fixture("erlang_rosetta_transactions.json");
    let micro = Header::decode(
        &hex::decode(blocks["rows"][0]["micro"].as_str().unwrap()).unwrap(),
        ae_codec::headers::HeaderMode::ProofOfWork,
    )
    .unwrap();
    // Inject stored records directly. A missing origin fails in aeapi before
    // either the pool peek or dry-run, including off-chain round zero.
    let row = json!({"settings":{"location":"pool"}});
    let mut compared = 0;
    for record in records["rows"].as_array().unwrap() {
        let tx = &record["inner"]["tx"];
        match tx["type"].as_str() {
            Some("ChannelOffchainTx") => {}
            Some("ChannelCloseMutualTx") if !tx["from_id"].as_str().unwrap().starts_with("ak_") => {
            }
            _ => continue,
        }
        let signed =
            Signed::decode(&hex::decode(record["canonical"].as_str().unwrap()).unwrap()).unwrap();
        let mut source = Fixture {
            row: &row,
            headers: vec![],
            txs: vec![Arc::new(signed)],
            micro: micro.clone(),
            calls: vec![],
        };
        let input = json!({
            "network_identifier":{"blockchain":"aeternity","network":"ae_mainnet"},
            "transaction_identifier":{"hash":record["metadata"]["hash"]}
        });
        let result = select(Operation::MempoolTransaction, &input, &mut source);
        assert!(matches!(result, Err(Error::Native)), "{}", record["id"]);
        assert_eq!(
            source.calls,
            [
                json!({"location":record["hash"]}),
                json!({"signed":record["hash"]}),
            ],
            "{}",
            record["id"]
        );
        compared += 1;
    }
    assert_eq!(compared, 46);
}

#[test]
fn original_selection_prefixes_ties_failures_and_signed_hashes_match_both_transaction_routes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_rosetta_transactions.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 123);
    let header = |v: &Value| {
        Header::decode(
            &hex::decode(v.as_str().unwrap()).unwrap(),
            ae_codec::headers::HeaderMode::ProofOfWork,
        )
        .unwrap()
    };
    let mut compared = 0;
    for row in fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["failure"] == "none")
    {
        let op = if row["operation"] == "blockTransaction" {
            Operation::BlockTransaction
        } else {
            Operation::MempoolTransaction
        };
        let mut source = Fixture {
            row,
            headers: fixture["headers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| header(&v["bytes"]))
                .collect(),
            txs: fixture["transactions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    Arc::new(
                        Signed::decode(&hex::decode(v["signed"].as_str().unwrap()).unwrap())
                            .unwrap(),
                    )
                })
                .collect(),
            micro: header(&row["micro"]),
            calls: vec![],
        };
        let result=select(op,&row["input"],&mut source).and_then(|selection| {
            source.calls.push(json!({"replay":selection.transactions.iter().map(|t|hex::encode_upper(t.transaction().encode())).collect::<Vec<_>>(),"profile":"replay","events":true,"top":selection.micro.map_or_else(||"top".into(),|h|hex::encode_upper(h.0))}));
            match row["settings"]["replay"].as_str().unwrap() {
                "error"|"list_error"=>return Err(Error::Operational(native("fixture failure"))),
                "ok"=>(),_=>return Err(Error::Native),
            }
            // Controlled native dry-run callback emits one fee delta. Real
            // execution and worker transport are covered in separate fixtures.
            last(Value::Array(selection.transactions.iter().map(|tx| {
                let view=tx.transaction().view();
                let amount=-BigInt::from_bytes_be(num_bigint::Sign::Plus,view.fee().as_bytes());
                json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())},"operations":[{"operation_identifier":{"index":0},"type":"Chain.fee","status":"SUCCESS","account":{"address":api::encode(ApiType::AccountPubkey,view.origin().unwrap().as_ref())},"amount":{"value":amount.to_string(),"currency":{"symbol":"AE","decimals":18}}}]})
            }).collect()))
        });
        let response = match result {
            Ok(body) => Response::json(200, body),
            Err(e) => e.response(),
        };
        assert_eq!(
            response.status,
            row["response"]["code"].as_u64().unwrap() as u16,
            "{row}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["response"]["body"],
            "{row}"
        );
        assert_eq!(
            source.calls,
            row["calls"].as_array().unwrap().as_slice(),
            "{row}"
        );
        assert!(!op.update());
        compared += 1;
    }
    assert_eq!(compared, 119);
}

#[test]
fn native_replay_errors_pass_through_the_original_http_response_schema() {
    for op in [Operation::BlockTransaction, Operation::MempoolTransaction] {
        let core = native("fixture failure");
        assert_eq!(core.status, 403);
        // Native dispatcher returns 403, but its schema has no such response:
        // Cowboy terminates the stream with an empty 500. Keep both layers.
        let wire = finish_response(op, core, Default::default());
        assert_eq!(wire.status, 500);
        assert!(wire.body.is_empty());
    }
}
