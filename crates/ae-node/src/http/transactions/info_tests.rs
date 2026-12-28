use super::*;
use ae_chain::transaction_info::{self as info, Ga, Lookup};
use ae_state::calls::{Call, ReturnType};
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Hash256, Id, IdTag};

fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}
struct Provider<'a> {
    scenario: &'a str,
    trace: Vec<Value>,
}
impl Provider<'_> {
    fn before(&mut self, method: &str, args: &[[u8; 32]]) -> Result<(), info::Error> {
        self.trace.push(
            json!({"method":method,"args":args.iter().map(hex::encode_upper).collect::<Vec<_>>()}),
        );
        match self.scenario {
            "call_not_found" => Err(info::Error::CallNotFound),
            "garbage_collected" => Err(info::Error::GarbageCollected),
            "no_state_trees" => Err(info::Error::NoStateTrees),
            "call_fault" => Err(info::Error::Backend(ae_chain::repository::Error::Backend(
                "injected_call_read".into(),
            ))),
            _ => Ok(()),
        }
    }
}
impl Lookup for Provider<'_> {
    fn contract(
        &mut self,
        contract: [u8; 32],
        id: Hash256,
        block: Hash256,
    ) -> Result<Call, info::Error> {
        self.before("get_contract_call", &[contract, id.0, block.0])?;
        let mut c = Call::new(
            Id::new(IdTag::Account, key(1)),
            3.into(),
            contract,
            None,
            77.into(),
            5.into(),
        );
        c.id = id.0;
        c.gas_used = 6.into();
        c.return_value = vec![0, 255];
        Ok(c)
    }
    fn ga(
        &mut self,
        owner: AccountPublicKey,
        auth: Hash256,
        block: Hash256,
    ) -> Result<Ga, info::Error> {
        self.before("get_ga_call", &[owner.0, auth.0, block.0])?;
        let result = match self.scenario {
            "ga_error" => ReturnType::Error,
            "ga_revert" => ReturnType::Revert,
            _ => ReturnType::Ok,
        };
        // The original diagnostic provider passes its lookup argument directly.
        Ga::new(
            Id::new(IdTag::Account, owner.0),
            auth,
            77.into(),
            5.into(),
            6.into(),
            result,
            vec![0, 255],
        )
    }
}
#[test]
fn native_transaction_info_selection_identifiers_and_dispatch_errors_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_transaction_info.json"
    ))
    .unwrap();
    let transactions = fixture["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            SignedTransaction::<Transaction>::decode(
                &hex::decode(x["canonical"].as_str().unwrap()).unwrap(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(transactions.len(), 145);
    let mut selected = 0;
    for row in fixture["rows"].as_array().unwrap() {
        let i = &row["input"];
        let scenario = i["scenario"].as_str().unwrap();
        // Queue/stability and absent REST bindings are covered by live/parser
        // tests. This comparison executes real hash parsing and selection.
        if matches!(scenario, "overload" | "unstable") || i["hash_kind"] == "absent" {
            continue;
        }
        let tx = &transactions[i["transaction"].as_u64().unwrap() as usize];
        let op = Operation::Info(row["params"]["hash"].as_str().unwrap().as_bytes().to_vec());
        let mut trace = vec![];
        let response = match op.request() {
            Err(r) => r,
            Ok(Request::Info(hash)) => {
                trace.push(
                    json!({"method":"find_tx_with_location","args":[hex::encode_upper(hash.0)]}),
                );
                let reply = match scenario {
                    "missing" => Reply::MissingTransaction,
                    "mempool" => Reply::NotMined,
                    "storage" => {
                        assert_eq!(row["code"], 500);
                        assert_eq!(trace, *row["calls"].as_array().unwrap());
                        continue;
                    }
                    _ => {
                        let mut provider = Provider {
                            scenario,
                            trace: vec![],
                        };
                        let result =
                            info::select(tx, Hash256(key(9)), &mut provider, Default::default());
                        trace.extend(provider.trace);
                        Reply::Info {
                            kind: tx.transaction().view().kind(),
                            info: result,
                        }
                    }
                };
                // Dispatcher comparison is before HTTP response-schema validation.
                match body(&op, reply) {
                    Ok(body) => Response::json(200, body),
                    Err(r) => r,
                }
            }
            _ => panic!(),
        };
        assert_eq!(
            u64::from(response.status),
            row["code"].as_u64().unwrap(),
            "{i}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"],
            "{i}"
        );
        assert_eq!(trace, *row["calls"].as_array().unwrap(), "{i}");
        selected += 1;
    }
    assert_eq!(selected, 1310);
}
#[test]
fn lima_fate_receipts_preserve_log_topics_in_each_transaction_info_mode() {
    use ae_state::calls::Calls;

    struct Receipts(Hash256, Calls);
    impl Lookup for Receipts {
        fn contract(
            &mut self,
            key: [u8; 32],
            id: Hash256,
            block: Hash256,
        ) -> Result<Call, info::Error> {
            assert_eq!(block, self.0);
            self.1
                .lookup(&key, id.0)
                .unwrap()
                .ok_or(info::Error::CallNotFound)
        }
        fn ga(&mut self, _: AccountPublicKey, _: Hash256, _: Hash256) -> Result<Ga, info::Error> {
            unreachable!("Lima contract transactions")
        }
    }

    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../ae-execution/tests/fixtures/mainnet_fate_calls.json"
    ))
    .unwrap();
    let bytes = |v: &Value| hex::decode(v.as_str().unwrap()).unwrap();
    let mut seen = 0;
    for row in fixture["rows"].as_array().unwrap() {
        let block = crate::http::blocks::hash(
            row["public_header_hash"].as_str().unwrap().as_bytes(),
            ApiType::MicroBlockHash,
            true,
        )
        .unwrap();
        for step in row["steps"].as_array().unwrap() {
            let tx = SignedTransaction::<Transaction>::decode(&bytes(&step["signed"])).unwrap();
            let op = Operation::Info(step["public_hash"].as_str().unwrap().as_bytes().to_vec());
            let Request::Info(hash) = op.request().unwrap() else {
                unreachable!()
            };
            assert_eq!(hash, tx.hash());
            let call = &step["call"];
            let receipt = Call::deserialize(
                bytes(&call["id"]).try_into().unwrap(),
                &bytes(&call["encoded"]),
            )
            .unwrap();
            let mut source = Receipts(block, Calls::default());
            source.1.insert(&receipt).unwrap();
            let mut expected = json!({"call_info":call["public"]});
            for (v3, strings) in [(false, false), (true, false), (true, true)] {
                if strings {
                    let info = &mut expected["call_info"];
                    for key in ["height", "caller_nonce", "gas_price", "gas_used"] {
                        info[key] = Value::String(info[key].to_string());
                    }
                    for entry in info["log"].as_array_mut().unwrap() {
                        for topic in entry["topics"].as_array_mut().unwrap() {
                            *topic = Value::String(topic.to_string());
                        }
                    }
                }
                let reply = Reply::Info {
                    kind: tx.transaction().view().kind(),
                    info: info::select(&tx, block, &mut source, Default::default()),
                };
                let response = render(&op, reply, v3, strings);
                assert_eq!(response.status, 200);
                assert_eq!(
                    serde_json::from_slice::<Value>(&response.body).unwrap(),
                    expected
                );
                seen += 1;
            }
        }
    }
    assert_eq!(seen, 12);
}

#[test]
fn iris_and_ceres_account_receipts_preserve_transaction_info() {
    use ae_codec::api;
    use ae_state::calls::{Calls, ga_call_id};

    struct Receipts {
        block: Hash256,
        contract: [u8; 32],
        tree: Calls,
    }
    impl Lookup for Receipts {
        fn contract(
            &mut self,
            key: [u8; 32],
            id: Hash256,
            block: Hash256,
        ) -> Result<Call, info::Error> {
            assert_eq!((block, key), (self.block, self.contract));
            self.tree
                .lookup(&key, id.0)
                .unwrap()
                .ok_or(info::Error::CallNotFound)
        }
        fn ga(
            &mut self,
            owner: AccountPublicKey,
            auth: Hash256,
            block: Hash256,
        ) -> Result<Ga, info::Error> {
            assert_eq!(block, self.block);
            let id = ga_call_id(auth.0, self.contract);
            let call = self
                .tree
                .lookup(&owner.0, id.0)
                .unwrap()
                .ok_or(info::Error::CallNotFound)?;
            Ga::from_call(call)
        }
    }

    let cases: Value = serde_json::from_str(include_str!(
        "../../../../ae-execution/tests/fixtures/mainnet_fate_accounts.json"
    ))
    .unwrap();
    let mut counts = [0; 5];
    for case in cases.as_array().unwrap() {
        let step = &case["step"];
        let kind = step["kind"].as_str().unwrap();
        let height = case["context"]["height"].as_u64().unwrap();
        let group = match (height, kind) {
            (613646..=614451, "GAAttachTx") => 0,
            (614417..=614577, "GAMetaTx") => 1,
            (716366..=719157, "PayingForTx") => 2,
            (942613..=951270, "PayingForTx") => 3,
            (942739..=951273, "GAMetaTx") => 4,
            _ => continue,
        };
        counts[group] += 1;
        let index = step["index"].as_u64().unwrap() as usize;
        let wire = api::decode_as(
            ApiType::Transaction,
            step["signed"][index].as_str().unwrap(),
        )
        .unwrap();
        let tx = SignedTransaction::<Transaction>::decode(&wire).unwrap();
        assert_eq!(tx.encode(), wire);
        let op = Operation::Info(step["hashes"][index].as_str().unwrap().as_bytes().to_vec());
        let Request::Info(hash) = op.request().unwrap() else {
            unreachable!()
        };
        assert_eq!(tx.hash(), hash);
        let block = crate::http::blocks::hash(
            step["hash"].as_str().unwrap().as_bytes(),
            ApiType::MicroBlockHash,
            true,
        )
        .unwrap();
        let contract: [u8; 32] =
            api::decode_as(ApiType::ContractPubkey, step["contract"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();

        let [entry] = step["calls"].as_array().unwrap().as_slice() else {
            panic!("expected a single receipt")
        };
        let key = hex::decode(entry[0].as_str().unwrap()).unwrap();
        let raw = hex::decode(entry[1].as_str().unwrap()).unwrap();
        let call = Call::deserialize(key[32..].try_into().unwrap(), &raw).unwrap();
        assert_eq!(call.serialize().unwrap(), raw);
        assert_eq!(call.contract, contract);
        let mut source = Receipts {
            block,
            contract,
            tree: Calls::default(),
        };
        let field = if kind == "GAMetaTx" {
            assert_eq!(key[..32], call.caller.value);
            // A Ceres receipt includes an event that the public GA projection omits.
            if case["context"]["protocol"] == 6 {
                assert_eq!(call.log.len(), 1);
            }
            source.tree.enter_auth(&call).unwrap();
            "ga_info"
        } else {
            assert_eq!(key[..32], contract);
            source.tree.insert(&call).unwrap();
            "call_info"
        };
        let mut expected = step["info"].clone();
        assert_eq!(expected[field]["height"], height);
        for (v3, strings) in [(false, false), (true, false), (true, true)] {
            if strings {
                for value in expected[field].as_object_mut().unwrap().values_mut() {
                    if value.is_number() {
                        *value = Value::String(value.to_string());
                    }
                }
            }
            let reply = Reply::Info {
                kind: tx.transaction().view().kind(),
                info: info::select(&tx, block, &mut source, Default::default()),
            };
            let response = render(&op, reply, v3, strings);
            assert_eq!(response.status, 200);
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected
            );
        }
    }
    assert_eq!(counts, [10, 16, 7, 3, 3]);
}

#[test]
fn all_native_transaction_info_http_schemas_match_exact_integer_and_gc_behavior() {
    let fixture: Value = crate::http::json_fixture("erlang_transaction_info_schemas.json");
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8276);
    let mut path_rejections = 0;
    for r in rows {
        let input = &fixture["inputs"][r["id"].as_u64().unwrap() as usize];
        if r["logic_reads"] == 0 {
            assert!(input["bindings"].get("hash").is_none());
            path_rejections += 1;
            continue;
        }
        let op = Operation::Info(vec![]);
        let v3 = r["module"] == "oas_endpoints";
        let strings = v3 && r["query"]["id"] == "true";
        let mut body = input["body"].clone();
        if strings {
            response::integers_as_strings(&mut body)
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let mut response = if code == 200 {
            finish(&op, input["body"].clone(), v3, strings)
        } else if code == 410 {
            render(
                &op,
                Reply::Info {
                    kind: ae_tx::TransactionKind::ContractCall,
                    info: Err(info::Error::GarbageCollected),
                },
                v3,
                strings,
            )
        } else {
            Response::json(code, body)
        };
        let expected = &r["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"].as_u64().unwrap(),
            "input {} v3 {v3} strings {strings}",
            r["id"]
        );
        if r["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            response.stamp(
                &Config::default(),
                &std::collections::BTreeMap::from([(
                    "origin".into(),
                    "https://client.example".into(),
                )]),
                Some(7),
            );
            assert!(response.headers.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"]
            )
        }
    }
    assert_eq!(path_rejections, 12);
}

#[test]
fn transaction_info_limits_reject_before_lookup_and_routes_use_transaction_group() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_transaction_info.json"
    ))
    .unwrap();
    let tx = fixture["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            SignedTransaction::<Transaction>::decode(
                &hex::decode(x["canonical"].as_str().unwrap()).unwrap(),
            )
            .unwrap()
        })
        .find(|t| !t.transaction().view().layers().is_empty())
        .unwrap();
    for limits in [
        info::Limits {
            layers: 0,
            ..Default::default()
        },
        info::Limits {
            work_bytes: 0,
            ..Default::default()
        },
    ] {
        let mut provider = Provider {
            scenario: "present",
            trace: vec![],
        };
        assert_eq!(
            info::select(&tx, Hash256::ZERO, &mut provider, limits),
            Err(info::Error::ResourceLimit)
        );
        assert!(provider.trace.is_empty());
    }
    let operation = route(&[b"transactions", b"bad", b"info"]).unwrap();
    assert_eq!(operation.group(), "transaction");
    assert_eq!(operation.name(), "GetTransactionInfoByHash");
    assert!(route(&[b"transactions", b"bad", b"info", b"extra"]).is_none());
}
