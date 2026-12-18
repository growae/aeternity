use super::*;
use crate::configuration::{
    Configuration,
    resolution::{Context, Directories},
};
use ae_codec::headers::HeaderMode;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn policy(row: &Value, raw: bool) -> Arc<Policy> {
    let mut context = Context::new(Directories {
        home: "/cache-fixture".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    if let Some(application) = row.get("application") {
        context
            .set("aehttp".into(), "cache".into(), application.clone())
            .unwrap();
    }
    let mut cache = row
        .get("cache")
        .cloned()
        .unwrap_or_else(|| json!({"aged_blocks_time":86400,"aged_blocks_cache_time":86400}));
    if raw {
        cache["enabled"] = json!(true);
    } else if row["enabled"] == "absent" {
        cache.as_object_mut().unwrap().remove("enabled");
    } else {
        cache["enabled"] = row["enabled"].clone();
    }
    let configuration = Configuration::from_value(json!({"http":{"cache":cache},"mining":{
        "expected_mine_rate":row.get("mine_ms").cloned().unwrap_or(json!(180000)),
        "micro_block_cycle":row.get("micro_ms").cloned().unwrap_or(json!(3000)),
    }}))
    .unwrap();
    Arc::new(Policy::resolve(&configuration.resolve(&context).unwrap()))
}
fn endpoint(row: &Value) -> Endpoint {
    let binding = &row["bindings"];
    let raw = binding["hash"].as_str().unwrap().as_bytes().to_vec();
    match row["input"]["operation"].as_str().unwrap() {
        "GetTopBlock" => Endpoint::Top,
        "GetCurrentKeyBlock" => Endpoint::CurrentKey,
        "GetKeyBlockByHash" => Endpoint::Hash {
            raw,
            kind: ApiType::KeyBlockHash,
            micro: false,
        },
        "GetMicroBlockHeaderByHash"
        | "GetMicroBlockTransactionsByHash"
        | "GetMicroBlockTransactionByHashAndIndex"
        | "GetMicroBlockTransactionsCountByHash" => Endpoint::Hash {
            raw,
            kind: ApiType::MicroBlockHash,
            micro: true,
        },
        "GetKeyBlockByHeight" | "GetGenerationByHeight" => Endpoint::Height {
            raw: binding["height"].as_str().unwrap().as_bytes().to_vec(),
            generation: row["input"]["operation"] == "GetGenerationByHeight",
        },
        "GetGenerationByHash" => Endpoint::Generation(raw),
        "GetTransactionByHash" | "GetTransactionInfoByHash" => Endpoint::Transaction(raw),
        _ => Endpoint::None,
    }
}
// These are the disclosed original chain-adapter inputs. Actual header bytes
// and hashes are decoded, not manufactured from Rust output. Real repository
// admission/read-credit behavior is tested separately through HTTP sockets.
struct Fixture {
    headers: BTreeMap<Hash256, Header>,
    top: Hash256,
    key: Hash256,
    heights: BTreeMap<u64, Hash256>,
    generations: BTreeMap<Hash256, Hash256>,
    transaction: Hash256,
    location: Option<Location>,
    reads: Vec<&'static str>,
}
impl Fixture {
    fn new(row: &Value, set: &Value) -> Self {
        let headers: BTreeMap<_, _> = set
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, bytes)| {
                let h = Hash256(hex::decode(key).unwrap().try_into().unwrap());
                let header = Header::decode(
                    &hex::decode(bytes.as_str().unwrap()).unwrap(),
                    HeaderMode::ProofOfWork,
                )
                .unwrap();
                assert_eq!(header.hash().unwrap(), h);
                (h, header)
            })
            .collect();
        let find = |root: u8| {
            *headers
                .iter()
                .find(|(_, h)| h.common().state_hash[31] == root)
                .unwrap()
                .0
        };
        let (k, m, m2, k2, alt) = (find(3), find(4), find(6), find(8), find(9));
        let state = row["input"]["state"].as_str().unwrap();
        let (top, key, heights, generations) = match state {
            "empty" => (k, k, BTreeMap::from([(1, k)]), BTreeMap::from([(k, k)])),
            "micro" => (m, k, BTreeMap::from([(1, k)]), BTreeMap::from([(k, m)])),
            "append" => (m2, k, BTreeMap::from([(1, k)]), BTreeMap::from([(k, m2)])),
            "closed" => (
                k2,
                k2,
                BTreeMap::from([(1, k), (2, k2)]),
                BTreeMap::from([(k, m2), (k2, k2)]),
            ),
            "reorg" => (
                alt,
                alt,
                BTreeMap::from([(1, alt)]),
                BTreeMap::from([(alt, alt)]),
            ),
            _ => panic!("unknown captured state"),
        };
        let location = match row["input"]["location"].as_str().unwrap_or("pending") {
            "pending" => Some(Location::Pool),
            "mined" => Some(Location::Block(m)),
            "moved" => Some(Location::Block(m2)),
            "missing" => None,
            _ => panic!("location"),
        };
        let mut tx = [0; 32];
        tx[31] = 42;
        Self {
            headers,
            top,
            key,
            heights,
            generations,
            transaction: Hash256(tx),
            location,
            reads: vec![],
        }
    }
}
impl Reader for Fixture {
    fn top_block(&mut self) -> Result<Option<Header>, chain::Error> {
        self.reads.push("top_block");
        Ok(self.headers.get(&self.top).cloned())
    }
    fn top_key_block(&mut self) -> Result<Option<Header>, chain::Error> {
        self.reads.push("top_key_block");
        Ok(self.headers.get(&self.key).cloned())
    }
    fn top_header(&mut self) -> Result<Option<Header>, chain::Error> {
        self.reads.push("top_header");
        Ok(self.headers.get(&self.top).cloned())
    }
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>, chain::Error> {
        self.reads.push("header");
        Ok(self.headers.get(&hash).cloned())
    }
    fn key_at(&mut self, height: u64) -> Result<Option<Header>, chain::Error> {
        self.reads.push("key_at");
        Ok(self
            .heights
            .get(&height)
            .and_then(|h| self.headers.get(h))
            .cloned())
    }
    fn generation(&mut self, hash: Hash256) -> Result<Option<Hash256>, chain::Error> {
        self.reads.push("generation");
        Ok(self.generations.get(&hash).copied())
    }
    fn transaction(&mut self, hash: Hash256) -> Result<Option<Location>, chain::Error> {
        self.reads.push("transaction");
        Ok(if hash == self.transaction {
            self.location
        } else {
            None
        })
    }
}
fn run(mut flow: Flow, reader: &mut Fixture, now: i64) -> Outcome {
    loop {
        match flow.advance().unwrap() {
            Step::Done(value) => return value,
            Step::Policy => panic!("explicit fixture policy"),
            Step::Query => flow.complete(reader, &mut || now.into()).unwrap(),
        }
    }
}
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_cache_callbacks.json"
    ))
    .unwrap()
}

#[test]
fn roma_call_age_uses_erlang_comparison_and_live_overrides() {
    use crate::configuration::{runtime, updates::Owner};
    use ae_chain::block::Block;
    use ae_sync::resilience;

    let checkpoint: Value = serde_json::from_str(include_str!(
        "../../../../ae-storage/tests/fixtures/mainnet_checkpoint_7150.json"
    ))
    .unwrap();
    let block = |index: usize| {
        let bytes = hex::decode(checkpoint["rows"][index]["block"].as_str().unwrap()).unwrap();
        Block::decode(&bytes, Default::default()).unwrap()
    };
    let (start, mined, end) = (block(20), block(21), block(38));
    let (key, micro, top) = (
        start.hash().unwrap(),
        mined.hash().unwrap(),
        end.hash().unwrap(),
    );
    let Block::Micro(body) = &mined else {
        panic!("7139 microblock")
    };
    assert_eq!(body.transactions.len(), 1);
    let transaction = body.transactions[0].hash();
    let tx = api::encode(ApiType::TxHash, &transaction.0);
    assert_eq!(tx, "th_2jxG8XWsJoUq1BmgNUAxrmktCjdunjvUzdzUQNX8cs1ksPCamv");
    let mh = api::encode(ApiType::MicroBlockHash, &micro.0);
    let mut reader = Fixture {
        headers: BTreeMap::from([
            (key, start.header()),
            (micro, mined.header()),
            (top, end.header()),
        ]),
        top,
        key: top,
        heights: BTreeMap::from([(7139, key), (7150, top)]),
        generations: BTreeMap::from([(key, micro), (top, top)]),
        transaction,
        location: Some(Location::Block(micro)),
        reads: vec![],
    };
    let mut config = Config::default();
    config.groups.insert("transaction".into());
    // At key 7150 the call is 1592 seconds old, its generation key is 2184.
    const NOW: i64 = 1_544_630_855;
    const NEXT: &str = "Wed, 12 Dec 2018 16:10:35 GMT";
    const AGED: &str = "Wed, 12 Dec 2018 16:07:59 GMT";
    const TAG: &str = "3B3792B5A6AEC384096DB8AE585826FA";
    for (age, after, generation) in [
        (json!(1592.5), AGED, "Wed, 12 Dec 2018 16:07:58 GMT"),
        (json!("later"), NEXT, NEXT),
    ] {
        // These are application values. User configuration requires integers.
        assert!(
            Configuration::from_value(json!({"http":{"cache":{"aged_blocks_time":age}}})).is_err()
        );
        let mut context = Context::new(Directories {
            home: "/cache-fixture".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        context
            .set(
                "aehttp".into(),
                "cache".into(),
                json!([
                    ["enabled", true],
                    ["aged_blocks_time", age],
                    ["aged_blocks_cache_time", 23]
                ]),
            )
            .unwrap();
        let initial = Configuration::empty();
        let db = ae_storage::Database::open_in_memory(
            ae_chain::repository::Identity::new(
                &ae_protocol::NetworkProfile::mainnet(),
                Hash256::ZERO,
                Hash256::ZERO,
            ),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let parent = resilience::Parent::new(
            Arc::new(db),
            resilience::Config {
                initial: runtime::resilience(&initial.resolve(&context).unwrap()).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        let owner = Owner::new(initial, Arc::new(context), parent.source()).unwrap();
        let client = owner.client();
        let check = |reader: &mut Fixture, path: &str, now, tag: &str, expires: &str| {
            let (_, operation) = crate::http::response::route(path, &config).unwrap();
            let mut flow = Flow::new(Endpoint::of(&operation), "GET", &Headers::new());
            flow.policy = Some(client.http_cache_policy().unwrap());
            let Outcome::Continue(headers) = run(flow, reader, now) else {
                panic!("{path}")
            };
            assert_eq!(headers["etag"], format!("\"{tag}\""), "{path}");
            assert_eq!(headers["expires"], expires, "{path} at {now}");
        };
        reader.top = top;
        reader.key = top;
        for version in ["v2", "v3"] {
            for suffix in ["", "/info"] {
                let path = format!("/{version}/transactions/{tx}{suffix}");
                check(&mut reader, &path, NOW - 1, TAG, NEXT);
                check(&mut reader, &path, NOW, TAG, NEXT);
                check(&mut reader, &path, NOW + 1, TAG, after);
            }
        }
        check(
            &mut reader,
            &format!("/v3/micro-blocks/hash/{mh}/header"),
            NOW + 1,
            &mh,
            after,
        );
        check(
            &mut reader,
            "/v3/generations/height/7139",
            NOW,
            "55EC2E67BAAFC71063F4B8274529771AF4D8E99FDAFC715F74CE08912FEBD214",
            generation,
        );
        let update = |patch: Value| {
            let patch = Configuration::from_value(json!({"http":{"cache":patch}})).unwrap();
            client.update(patch, false, None, || true).unwrap();
        };
        update(json!({"aged_blocks_time":1592}));
        let path = format!("/v3/transactions/{tx}/info");
        check(&mut reader, &path, NOW, TAG, NEXT);
        check(&mut reader, &path, NOW + 1, TAG, AGED);
        update(json!({"aged_blocks_cache_time":49}));
        check(&mut reader, &path, NOW, TAG, NEXT);
        update(json!({"aged_blocks_time":1591}));
        check(
            &mut reader,
            &path,
            NOW,
            TAG,
            "Wed, 12 Dec 2018 16:08:24 GMT",
        );
        // Restoring the call's generation to the tip bypasses age entirely.
        reader.key = key;
        reader.top = micro;
        check(
            &mut reader,
            &path,
            NOW,
            TAG,
            "Wed, 12 Dec 2018 15:41:06 GMT",
        );
    }
}

#[test]
fn original_callback_mappings_and_conditions_match_captured_rows() {
    let fixture = fixture();
    let mut compared = 0;
    for capture in fixture["captures"].as_array().unwrap() {
        for row in capture["rows"].as_array().unwrap() {
            let input = &row["input"];
            let headers: Headers = serde_json::from_value(row["request_headers"].clone()).unwrap();
            let mut flow = Flow::new(
                endpoint(row),
                input["method"].as_str().unwrap_or("GET"),
                &headers,
            );
            flow.policy = Some(policy(input, false));
            let mut reader = Fixture::new(
                row,
                &fixture["header_sets"][row["header_set"].as_u64().unwrap() as usize],
            );
            let before = row["handler"]["before_seconds"].as_i64().unwrap();
            assert_eq!(
                before,
                row["handler"]["after_seconds"].as_i64().unwrap(),
                "captured handler interval must remain exact"
            );
            let (status, headers) = match run(flow, &mut reader, before) {
                Outcome::Continue(headers) => (200, headers),
                Outcome::Terminal(response) => {
                    assert!(response.body.is_empty());
                    (response.status, response.headers)
                }
            };
            let expected = &row["handler"]["response"];
            assert_eq!(
                u64::from(status),
                expected["status"].as_u64().unwrap(),
                "{}:{}",
                capture["name"],
                row["id"]
            );
            let cache: Headers = expected["headers"]
                .as_object()
                .unwrap()
                .iter()
                .filter(|(k, _)| matches!(k.as_str(), "etag" | "expires"))
                .map(|(k, v)| (k.clone(), v.as_str().unwrap().into()))
                .collect();
            assert_eq!(headers, cache, "{}:{}", capture["name"], row["id"]);
            if input["enabled"] == false || input["method"] == "POST" {
                assert!(reader.reads.is_empty());
            }
            compared += 1;
        }
    }
    assert_eq!(compared, 588);
}

#[test]
fn original_raw_callbacks_preserve_disabled_gate_boundary_and_expiry_intervals() {
    let fixture = fixture();
    let mut compared = 0;
    for capture in fixture["captures"].as_array().unwrap() {
        for row in capture["rows"].as_array().unwrap() {
            let policy = policy(&row["input"], true);
            let endpoint = endpoint(row);
            let set = &fixture["header_sets"][row["header_set"].as_u64().unwrap() as usize];
            let mut reader = Fixture::new(row, set);
            let tag = match prepare_tag(&endpoint, &policy).unwrap() {
                Prepared::Value(value) => value,
                Prepared::Query(q) => read_tag(q, &mut reader).unwrap(),
            };
            assert_eq!(
                tag.as_deref(),
                row["raw_callback"]["etag"]["value"].as_str(),
                "tag {}",
                row["id"]
            );
            let raw = &row["raw_callback"];
            let before = raw["before_seconds"].as_i64().unwrap();
            let after = raw["after_seconds"].as_i64().unwrap();
            assert!((before..=before + 1).contains(&after));
            // Preserve the actual interval rather than rewriting its one
            // boundary-straddling value. All possible seconds are bounded.
            let matches = (before..=after).any(|now| {
                let mut reader = Fixture::new(row, set);
                let expiry = match prepare_expiry(&endpoint, &policy).unwrap() {
                    Prepared::Value(value) => value,
                    Prepared::Query(q) => {
                        read_expiry(q, &mut reader, &policy, &mut || now.into()).unwrap()
                    }
                };
                expiry.as_deref() == raw["expires"]["rfc1123"].as_str()
            });
            assert!(matches, "expiry {}:{}", capture["name"], row["id"]);
            compared += 1;
        }
    }
    assert_eq!(compared, 588);
}

#[test]
fn conditional_phases_preserve_lazy_getter_and_dispatch_order() {
    for method in ["POST", "DELETE"] {
        let mut flow = Flow::new(
            Endpoint::None,
            method,
            &Headers::from([("if-none-match".into(), "*".into())]),
        );
        assert!(matches!(
            flow.advance().unwrap(),
            Step::Done(Outcome::Terminal(Response { status: 412, .. }))
        ));
        assert!(flow.policy.is_none());
        let mut flow = Flow::new(Endpoint::None, method, &Headers::new());
        assert!(matches!(
            flow.advance().unwrap(),
            Step::Done(Outcome::Continue(_))
        ));
        assert!(flow.policy.is_none());
    }
    let fixture = fixture();
    let row = &fixture["captures"][0]["rows"][0];
    let mut flow = Flow::new(
        Endpoint::Hash {
            raw: b"ordinary-hash".to_vec(),
            kind: ApiType::KeyBlockHash,
            micro: false,
        },
        "GET",
        &Headers::from([
            ("if-match".into(), "\"different\"".into()),
            ("if-none-match".into(), "*".into()),
        ]),
    );
    flow.policy = Some(policy(&json!({"enabled":true}), false));
    let mut reader = Fixture::new(row, &fixture["header_sets"][0]);
    assert!(matches!(
        run(flow, &mut reader, 0),
        Outcome::Terminal(Response { status: 412, .. })
    ));
    assert!(
        reader.reads.is_empty(),
        "failed strong match must not read expiry"
    );
}

#[test]
fn signed_height_callback_errors_keep_native_lazy_order() {
    // Source-derived ordinary signed domain: original to_int accepts -1,
    // then the aec_chain nonnegative-height guard fails. These inputs were
    // not included in the 294-row callback captures.
    for generation in [false, true] {
        let endpoint = Endpoint::Height {
            raw: b"-1".to_vec(),
            generation,
        };
        let enabled = policy(&json!({"enabled":true}), false);
        assert!(matches!(
            prepare_tag(&endpoint, &enabled),
            Err(Error::Callback)
        ));
        assert!(matches!(
            prepare_expiry(&endpoint, &enabled),
            Err(Error::Callback)
        ));
        let disabled = policy(&json!({"enabled":false}), false);
        assert!(matches!(
            prepare_tag(&endpoint, &disabled).unwrap(),
            Prepared::Value(None)
        ));
        for condition in [
            Headers::new(),
            Headers::from([("if-none-match".into(), "\"other\"".into())]),
        ] {
            let mut flow = Flow::new(endpoint.clone(), "GET", &condition);
            flow.policy = Some(enabled.clone());
            assert!(matches!(flow.advance(), Err(Error::Callback)));
        }
    }
    assert_eq!(height(b"-0").unwrap(), Some(0));
    assert_eq!(height(b"+1").unwrap(), Some(1));
    assert_eq!(height(b"no-height").unwrap(), None);
    assert_eq!(height(b"18446744073709551616").unwrap(), None);
}
