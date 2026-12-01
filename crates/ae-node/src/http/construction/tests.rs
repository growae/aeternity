use super::*;
use ae_vm_fate::maps::order::{Atom, Mixing, Otp26, WordSize};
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
fn corpus() -> Value {
    let v: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_construction.json"
    ))
    .unwrap();
    unpack(&v["root"], v["values"].as_array().unwrap())
}
pub(super) fn order() -> Otp26 {
    // These maps have only binary keys, so atom indices cannot affect order.
    Otp26::new(
        WordSize::Bits64,
        Mixing::Crc32c,
        Atom::ALL
            .into_iter()
            .enumerate()
            .map(|(i, a)| (a, i as u32))
            .collect(),
    )
    .unwrap()
}
pub(super) struct Mock {
    pub(super) mode: String,
    pub(super) protocol: u32,
    pub(super) trace: Vec<Value>,
    pub(super) operational: bool,
    pub(super) capacity: bool,
}
impl Mock {
    pub(super) fn new(mode: &str) -> Self {
        Self {
            mode: mode.into(),
            protocol: 6,
            trace: Vec::new(),
            operational: false,
            capacity: false,
        }
    }
    pub(super) fn failure(&self) -> Result<(), SourceError<&'static str>> {
        if self.operational {
            Err(SourceError::Operational("storage unavailable"))
        } else if self.capacity {
            Err(SourceError::Capacity)
        } else {
            Ok(())
        }
    }
}
pub(super) fn hex(v: &[u8]) -> String {
    v.iter().map(|v| format!("{v:02X}")).collect()
}
impl Source for Mock {
    type Error = &'static str;
    type State = ();
    fn nonce(&mut self, key: [u8; 32]) -> Result<Option<Unsigned>, SourceError<Self::Error>> {
        self.trace.push(json!({"nonce":hex(&key)}));
        self.failure()?;
        match self.mode.as_str() {
            "nonce_missing" => Ok(None),
            "nonce_error" => Err(SourceError::Native),
            _ => Ok(Some(17.into())),
        }
    }
    fn top_state(&mut self) -> Result<(), SourceError<Self::Error>> {
        self.trace
            .extend([json!("top_block_hash"), json!("block_state")]);
        self.failure()?;
        if self.mode == "state_missing" {
            Err(SourceError::Native)
        } else {
            Ok(())
        }
    }
    fn resolve_contract(
        &mut self,
        _: &(),
        key: [u8; 32],
    ) -> Result<Option<Id>, SourceError<Self::Error>> {
        self.trace.push(json!({"name":hex(&key)}));
        self.failure()?;
        let mut pk = [0; 32];
        pk[31] = 2;
        Ok((self.mode != "name_missing").then_some(Id::new(IdTag::Contract, pk)))
    }
    fn contract_code_exists(
        &mut self,
        _: &(),
        key: [u8; 32],
    ) -> Result<bool, SourceError<Self::Error>> {
        self.trace.push(json!({"contract":hex(&key)}));
        self.failure()?;
        Ok(self.mode != "contract_missing")
    }
    fn oracle_exists(&mut self, _: &(), key: [u8; 32]) -> Result<bool, SourceError<Self::Error>> {
        self.trace.push(json!({"oracle":hex(&key)}));
        self.failure()?;
        Ok(self.mode != "oracle_missing")
    }
    fn query_exists(
        &mut self,
        _: &(),
        key: [u8; 32],
        query: [u8; 32],
    ) -> Result<bool, SourceError<Self::Error>> {
        self.trace
            .push(json!({"oracle_query":[hex(&key),hex(&query)]}));
        self.failure()?;
        Ok(self.mode != "query_missing")
    }
}
fn keys(v: &Value) -> BTreeSet<String> {
    v["keys_before"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, v)| v == &&Value::Bool(true))
        .map(|(k, _)| k.clone())
        .collect()
}
#[test]
fn original_internal_builders_preserve_unsigned_bytes_errors_and_read_order() {
    let corpus = corpus();
    assert_eq!(corpus["keys_before"], corpus["keys_after"]);
    let keys = keys(&corpus);
    let order = order();
    let config = Config {
        existing_keys: &keys,
        order: &order,
        limits: Limits::default(),
    };
    let mut count = 0;
    let mut deferred_queue_rows = 0;
    let mut ops = BTreeSet::new();
    let mut failures = Vec::new();
    for row in corpus["rows"].as_array().unwrap() {
        let input = &row["input"];
        if input["failure"] != "none" {
            // These rows exercise the native dispatcher queue before any
            // construction helper. They are retained for HTTP integration.
            assert_eq!(row["code"], 503);
            assert_eq!(row["trace"], json!([]));
            deferred_queue_rows += 1;
            continue;
        }
        let op = Operation::ALL
            .into_iter()
            .find(|op| input["operation"] == op.id())
            .unwrap();
        ops.insert(op.id());
        let undefined = input["undefined"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        let mut source = Mock::new(input["state"].as_str().unwrap());
        let result = prepare(op, &input["body"], &undefined, &mut source, &config);
        let (code, body) = match result {
            Ok(v) => (200, v),
            Err(Error::Rejected { code, reason }) => (code, json!({"reason":reason})),
            Err(e) => panic!("row {}: {e:?}", input["id"]),
        };
        if row["code"].as_u64() != Some(u64::from(code))
            || body != row["body"]
            || Value::from(source.trace.clone()) != row["trace"]
        {
            failures.push(format!(
                "row {} {} {}: actual {code} {body}, expected {} {}; trace {:?} vs {}",
                input["id"],
                op.id(),
                input["scenario"],
                row["code"],
                row["body"],
                source.trace,
                row["trace"]
            ));
        }
        assert_eq!(row["queue"], "http_update");
        assert_eq!(row["headers"], json!({}));
        count += 1;
    }
    assert_eq!(count, 2277);
    assert_eq!(deferred_queue_rows, 42);
    assert_eq!(ops.len(), 21);
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures
            .iter()
            .take(40)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}
#[test]
fn construction_limits_and_source_failures_remain_operational() {
    let corpus = corpus();
    let keys = keys(&corpus);
    let order = order();
    let input = corpus["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["input"]["operation"] == "PostSpend"
                && r["input"]["scenario"] == "state:nonce_missing"
        })
        .unwrap()["input"]["body"]
        .clone();
    for limits in [
        Limits {
            input_bytes: 1,
            ..Default::default()
        },
        Limits {
            items: 1,
            ..Default::default()
        },
        Limits {
            work_bytes: 1,
            ..Default::default()
        },
        Limits {
            key_bytes: 1,
            ..Default::default()
        },
        Limits {
            base58_bytes: 1,
            ..Default::default()
        },
    ] {
        let mut source = Mock::new("present");
        let config = Config {
            existing_keys: &keys,
            order: &order,
            limits,
        };
        assert!(matches!(
            build(Operation::Spend, &input, &mut source, &config),
            Err(Error::Capacity)
        ));
        assert!(source.trace.is_empty());
    }
    let config = Config {
        existing_keys: &keys,
        order: &order,
        limits: Limits::default(),
    };
    let mut source = Mock::new("present");
    source.operational = true;
    assert!(matches!(
        build(Operation::Spend, &input, &mut source, &config),
        Err(Error::Source("storage unavailable"))
    ));
    let mut source = Mock::new("present");
    source.capacity = true;
    assert!(matches!(
        build(Operation::Spend, &input, &mut source, &config),
        Err(Error::Capacity)
    ));
    let mut source = Mock::new("nonce_error");
    assert!(matches!(
        build(Operation::Spend, &input, &mut source, &config),
        Err(Error::Rejected { code: 500, .. })
    ));
}

#[test]
fn construction_bounds_complete_output_and_retry_preserves_canonical_bytes() {
    let corpus = corpus();
    let keys = keys(&corpus);
    let order = order();
    for op in [Operation::Spend, Operation::ContractCreate] {
        let row = corpus["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["input"]["operation"] == op.id() && r["input"]["scenario"] == "base")
            .unwrap();
        let bytes = serde_json::to_vec(&row["body"]).unwrap().len();
        for (bound, works) in [(bytes - 1, false), (bytes, true)] {
            let config = Config {
                existing_keys: &keys,
                order: &order,
                limits: Limits {
                    output_bytes: bound,
                    ..Default::default()
                },
            };
            let mut source = Mock::new("present");
            let result = build(op, &row["input"]["body"], &mut source, &config);
            if works {
                assert_eq!(result.unwrap(), row["body"]);
            } else {
                assert!(matches!(result, Err(Error::Capacity)));
            }
        }
    }
    let row = &corpus["rows"][0];
    let mut input = row["input"]["body"].clone();
    input["amount"] = "100000000000000000000000000000000".into();
    let config = Config {
        existing_keys: &keys,
        order: &order,
        limits: Limits {
            number_chars: 8,
            ..Default::default()
        },
    };
    let mut source = Mock::new("present");
    assert!(matches!(
        build(Operation::Spend, &input, &mut source, &config),
        Err(Error::Capacity)
    ));
    assert!(source.trace.is_empty());
    let config = Config {
        limits: Limits::default(),
        ..config
    };
    assert!(build(Operation::Spend, &input, &mut source, &config).is_ok());
}

#[test]
fn construction_rejects_invalid_map_order_and_bounds_nested_input_before_lookups() {
    struct Broken;
    impl MapOrder for Broken {
        fn indices(
            &self,
            keys: &[&Fate],
            _: Traversal,
            _: ae_vm_fate::Limits,
        ) -> Result<Vec<usize>, ae_vm_fate::Error> {
            Ok(vec![0; keys.len()])
        }
    }
    let corpus = corpus();
    let keys = keys(&corpus);
    let mut input = corpus["rows"][0]["input"]["body"].clone();
    let config = Config {
        existing_keys: &keys,
        order: &Broken,
        limits: Limits::default(),
    };
    let mut source = Mock::new("present");
    assert!(matches!(
        build(Operation::Spend, &input, &mut source, &config),
        Err(Error::InvalidOrder)
    ));
    assert!(source.trace.is_empty());
    let order = order();
    let config = Config {
        existing_keys: &keys,
        order: &order,
        limits: Limits {
            depth: 4,
            ..Default::default()
        },
    };
    input["payload"] = json!({"gas":{"gas":{"gas":{"gas":{"gas":0}}}}});
    assert!(matches!(
        build(Operation::Spend, &input, &mut source, &config),
        Err(Error::Capacity)
    ));
    assert!(source.trace.is_empty());
}
