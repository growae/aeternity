use super::*;
use ae_state::oracles::Oracles;
use ae_trie::{MemoryStore, Nibbles, Trie};
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_http_oracles.json"
    ))
    .unwrap()
}
fn operation(row: &Value) -> Operation {
    let p = &row["params"];
    let selection = match row["input"]["operation"].as_str().unwrap() {
        "GetOracleByPubkey" => Selection::Metadata,
        "GetOracleQueryByPubkeyAndQueryId" => {
            Selection::Query(p["query-id"].as_str().unwrap().as_bytes().to_vec())
        }
        _ => Selection::Queries {
            cursor: (p["from"] != "undefined")
                .then(|| Some(p["from"].as_str().unwrap().as_bytes().to_vec())),
            filter: match p["type"].as_str().unwrap() {
                "open" => QueryFilter::Open,
                "closed" => QueryFilter::Closed,
                _ => QueryFilter::All,
            },
            limit: p["limit"].as_u64().unwrap() as usize,
        },
    };
    Operation {
        key: p["pubkey"].as_str().unwrap().as_bytes().to_vec(),
        selection,
    }
}
fn state(row: &Value) -> Oracles {
    let mut tree = Trie::default();
    for pair in row["oracles"].as_array().unwrap() {
        tree.put(
            &Nibbles::from_bytes(&hex::decode(pair[0].as_str().unwrap()).unwrap()),
            ae_trie::Value::Bytes(hex::decode(pair[1].as_str().unwrap()).unwrap()),
        )
        .unwrap();
    }
    Oracles::from_roots(
        tree.root_hash(),
        None,
        tree.store().clone(),
        MemoryStore::default(),
    )
    .unwrap()
}
#[test]
fn original_oracle_dispatcher_matches_all_encoded_fields_queries_and_failure_precedence() {
    let f = fixture();
    let rows = f["dispatcher"].as_array().unwrap();
    assert_eq!(rows.len(), 668);
    for row in rows {
        let op = operation(row);
        let response = (|| {
            let scenario = row["input"]["scenario"].as_str().unwrap();
            if scenario == "overload" {
                return Response::unavailable(true);
            }
            if scenario == "unstable" {
                return Response::unavailable(false);
            }
            let (key, kind) = match op.decode() {
                Ok(v) => v,
                Err(r) => return r,
            };
            if matches!(scenario, "no_state" | "no_top") {
                return failure(&op.selection, Error::NoStateTrees);
            }
            if scenario == "storage_error" {
                return failure(
                    &op.selection,
                    Error::Backend(ae_chain::repository::Error::Backend("injected".into())),
                );
            }
            let tree = state(row);
            let reply = match kind {
                Kind::Metadata => tree
                    .oracle(key)
                    .unwrap()
                    .map(Reply::Metadata)
                    .ok_or(Error::NotPresent),
                Kind::Query(id) => tree
                    .query(key, id)
                    .unwrap()
                    .map(Reply::Query)
                    .ok_or(Error::NotPresent),
                Kind::Queries {
                    after,
                    filter,
                    limit,
                } => Ok(Reply::Queries(
                    tree.queries(key, after, filter, limit).unwrap(),
                )),
            };
            reply
                .map_err(|e| failure(&op.selection, e))
                .and_then(body)
                .map(|v| Response::json(200, v))
                .unwrap_or_else(|r| r)
        })();
        assert_eq!(
            u64::from(response.status),
            row["code"].as_u64().unwrap(),
            "{}",
            row["input"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"],
            "{}",
            row["input"]
        );
    }
}
fn query_record() -> Query {
    Query::new(
        ae_types::Id::new(ae_types::IdTag::Oracle, [1; 32]),
        ae_types::AccountPublicKey([2; 32]),
        1.into(),
        vec![],
        1.into(),
        100.into(),
        10.into(),
    )
    .unwrap()
}
#[test]
fn oracle_query_pages_charge_padded_base64_for_both_fields() {
    for (request, response) in [(4096, None), (2048, Some(2048))] {
        let mut q = query_record();
        q.query = vec![b'Q'; request];
        q.response = response.map(|size| vec![b'R'; size]);
        let expected = query_body(q.clone()).unwrap();
        let page = body(Reply::Queries(vec![q; 1000])).unwrap();
        let rows = page["oracle_queries"].as_array().unwrap();
        assert_eq!(rows.len(), 1000);
        assert!(rows.iter().all(|row| row == &expected));
        assert!(serde_json::to_vec(&page).unwrap().len() <= JSON_BYTES);
    }
}
#[test]
fn oracle_response_budgets_reject_whole_pages_and_sum_decimal_work_before_rendering() {
    let mut q = query_record();
    q.query = vec![0; ae_chain::oracle::Limits::default().retained_bytes / 1000 + 1];
    assert_eq!(body(Reply::Queries(vec![q; 1000])).unwrap_err().status, 503);
    let mut q = query_record();
    q.fee = Unsigned::from_field_bytes(&vec![255; 6000]).unwrap();
    assert!(body(Reply::Query(q.clone())).is_ok());
    assert_eq!(body(Reply::Queries(vec![q; 2])).unwrap_err().status, 503);
    assert_eq!(
        body(Reply::Queries(vec![query_record(); 1001]))
            .unwrap_err()
            .status,
        503
    );
    let mut q = query_record();
    q.response = Some(vec![0; JSON_BYTES / 2]);
    assert_eq!(body(Reply::Query(q)).unwrap_err().status, 503);
    let o = Oracle {
        public_key: [1; 32],
        query_format: vec![0; JSON_BYTES / 6],
        response_format: vec![],
        query_fee: 1.into(),
        expires_by: 1.into(),
        abi_version: 0.into(),
    };
    assert_eq!(body(Reply::Metadata(o)).unwrap_err().status, 503);
}
#[test]
fn oracle_routes_identifier_limits_and_missing_state_keep_distinct_errors() {
    let mut cfg = Config::default();
    cfg.groups.clear();
    for group in ["oracle", "external"] {
        cfg.groups.insert(group.into());
        for v in ["v2", "v3"] {
            for suffix in ["", "/queries", "/queries/bad"] {
                assert!(response::route(&format!("/{v}/oracles/bad{suffix}"), &cfg).is_some());
            }
        }
        cfg.groups.clear();
    }
    assert!(response::route("/v3/oracles/bad", &cfg).is_none());
    let key = api::encode(ApiType::OraclePubkey, &[1; 32]).into_bytes();
    let mut op = Operation {
        key: key.clone(),
        selection: Selection::Queries {
            cursor: Some(None),
            filter: QueryFilter::All,
            limit: 20,
        },
    };
    assert_eq!(op.decode().unwrap_err().status, 500);
    op.key = api::encode(ApiType::AccountPubkey, &[1; 32]).into_bytes();
    assert_eq!(op.decode().unwrap_err().status, 400);
    for selection in [
        Selection::Metadata,
        Selection::Query(format!("nm_{}", "z".repeat(4094)).into_bytes()),
        Selection::Query(vec![b'a'; 8001]),
        Selection::Queries {
            cursor: Some(Some(vec![b'a'; 8001])),
            filter: QueryFilter::All,
            limit: 20,
        },
    ] {
        let op = Operation {
            key: if selection == Selection::Metadata {
                vec![b'a'; 8001]
            } else {
                key.clone()
            },
            selection,
        };
        assert_eq!(op.decode().unwrap_err().status, 503);
    }
    let selection = Selection::Queries {
        cursor: None,
        filter: QueryFilter::All,
        limit: 20,
    };
    assert_eq!(failure(&selection, Error::NoStateTrees).status, 200);
    assert_eq!(failure(&selection, Error::InvalidObject).status, 500);
    assert_eq!(
        failure(
            &selection,
            Error::Backend(ae_chain::repository::Error::Backend("fault".into()))
        )
        .status,
        500
    );
    assert_eq!(failure(&selection, Error::ResourceLimit).status, 503);
    assert_eq!(
        failure(&Selection::Metadata, Error::NoStateTrees).status,
        404
    );
}

fn page_tree(include_answers: bool) -> Oracles {
    let key = |n: u8| {
        let mut bytes = [0; 32];
        bytes[31] = n;
        bytes
    };
    let mut tree = Oracles::default();
    for n in [1, 3, 5, 7] {
        let mut row = Query::new(
            ae_types::Id::new(ae_types::IdTag::Oracle, key(1)),
            ae_types::AccountPublicKey(key(9)),
            u64::from(n).into(),
            vec![n],
            7.into(),
            101.into(),
            9.into(),
        )
        .unwrap();
        row.id = key(n);
        if include_answers {
            row.response = match n {
                3 => Some(vec![]),
                5 => Some(vec![42]),
                _ => None,
            };
        }
        tree.insert_query(&row).unwrap();
    }
    tree
}

#[test]
fn native_parameter_oracle_limits_select_complete_pages_before_rendering() {
    let tree = page_tree(false);
    let pad = "0".repeat(4096);
    let pages = [
        "c7e18407aa067831d0f9cc4cee5943434a492227f3f0b26e8cdefe472081504a",
        "f8d84a20cecf8c14139a1ec8e24ed23e349eafa11d00e74669f6e1b4f59c5c95",
        "5ca3ce9d02a0e3453c045a1e0380c5a636ceabda88e425eb73bfb9a870b10fe1",
        "976d2460783848865c9c480325d53babdbb6407fea2069a596a27e85631de872",
    ];
    for (query, count, expected_filter) in [
        (String::new(), 20, QueryFilter::All),
        ("limit=2&limit=3".into(), 2, QueryFilter::All),
        (format!("limit={pad}1"), 1, QueryFilter::All),
        (format!("limit=%2B{pad}2&type=open"), 2, QueryFilter::Open),
        (format!("limit={pad}3&limit=1"), 3, QueryFilter::All),
        (format!("limit={pad}1000"), 1000, QueryFilter::All),
    ] {
        let mut op = route(&[
            b"oracles",
            b"ok_11111111111111111111111111111118qjnEr",
            b"queries",
        ])
        .unwrap();
        op.validate(&query).unwrap();
        let (
            oracle,
            Kind::Queries {
                after,
                filter,
                limit,
            },
        ) = op.decode().unwrap()
        else {
            panic!("expected query page")
        };
        assert_eq!(filter, expected_filter);
        assert_eq!(limit, count);
        let rows = tree.queries(oracle, after, filter, limit).unwrap();
        assert_eq!(rows.len(), count.min(4));
        let value = body(Reply::Queries(rows)).unwrap();
        for v3 in [false, true] {
            let response = finish(&op, value.clone(), v3, false);
            assert_eq!(response.status, 200);
            assert_eq!(
                hex::encode(ae_crypto::sha256(&response.body).0),
                pages[count.min(4) - 1]
            );
        }
    }
}

#[test]
fn cowboy_parameter_oracle_identifier_and_cursor_errors_are_distinct() {
    let key = b"ok_11111111111111111111111111111118qjnEr";
    let tx = api::encode(ApiType::Transaction, &vec![0; 3200]);
    let long = "z".repeat(4100);
    for (raw, code) in [
        (tx.clone(), "invalid_prefix"),
        (format!("{tx}a"), "invalid_encoding"),
        (long.clone(), "invalid_encoding"),
        (format!("oq_{long}"), "invalid_encoding"),
        (format!("ok_{long}"), "invalid_encoding"),
    ] {
        for (parts, reason) in [
            (
                vec![b"oracles".as_slice(), raw.as_bytes()],
                "Invalid public key",
            ),
            (
                vec![b"oracles".as_slice(), raw.as_bytes(), b"queries"],
                "Invalid public key",
            ),
            (
                vec![b"oracles".as_slice(), key, b"queries", raw.as_bytes()],
                "Invalid public key or query ID",
            ),
            (
                vec![b"oracles".as_slice(), raw.as_bytes(), b"queries", b"bad"],
                "Invalid public key or query ID",
            ),
        ] {
            let error = route(&parts).unwrap().decode().unwrap_err();
            assert_eq!(error.status, 400);
            assert_eq!(
                error.body,
                format!(r#"{{"reason":"{reason}","error_code":"{code}"}}"#).as_bytes()
            );
            assert!(!error.headers.contains_key("retry-after"));
        }
        let mut op = route(&[b"oracles", key, b"queries"]).unwrap();
        op.validate(&format!("from={raw}")).unwrap();
        let err = op.decode().unwrap_err();
        assert_eq!(err.status, 500);
        assert_eq!(err.body, br#"{"reason":"Internal server error"}"#);
        assert!(!err.headers.contains_key("retry-after"));
    }
}

#[test]
fn cowboy_parameter_oracle_pages_match_cursor_filter_and_string_mode() {
    let tree = page_tree(true);
    let cursor = "oq_1111111111111111111111111111111Rnzy1V";
    for (query, expected) in [
        (
            "type=open".to_string(),
            "41c823b76fd0535d7ac841bd452ba27c7631799aa883738676b1665e7dfa3db6",
        ),
        (
            "type=closed".to_string(),
            "86446cdfade71b1808fbfb54bb0abf464b1fed1339a1bcc255d94d4b9e8c5ce2",
        ),
        (
            format!("from={cursor}"),
            "32f49cab5ad5a40d0e89a16ce9618687ab870dbed960b5d1aa788f87d09e2f09",
        ),
        (
            format!("from={cursor}&limit=1&type=open"),
            "bd4be93bae6e666e1294362570e40c2ea3b5f4fdae355fa99ae997330a803101",
        ),
        (
            format!("from={cursor}&type=closed"),
            "8bcb743eec5b0802f3b8bb3ca922fc64bf994c542fa303ece709b27f858e1136",
        ),
        (
            format!("from={cursor}&limit=1&int-as-string=true"),
            "8bcb743eec5b0802f3b8bb3ca922fc64bf994c542fa303ece709b27f858e1136",
        ),
    ] {
        let mut op = route(&[
            b"oracles",
            b"ok_11111111111111111111111111111118qjnEr",
            b"queries",
        ])
        .unwrap();
        op.validate(&query).unwrap();
        let (
            key,
            Kind::Queries {
                after,
                filter,
                limit,
            },
        ) = op.decode().unwrap()
        else {
            panic!("expected query page")
        };
        let value = body(Reply::Queries(
            tree.queries(key, after, filter, limit).unwrap(),
        ))
        .unwrap();
        for v3 in [false, true] {
            let strings = v3 && super::super::transport::strings(&query).unwrap();
            let response = finish(&op, value.clone(), v3, strings);
            assert_eq!(response.status, 200);
            let digest = if strings {
                "9660f69dbb7a40d7b3c0f34a82e473df50c1199031a0fa07d780fdfc843d2adc"
            } else {
                expected
            };
            assert_eq!(hex::encode(ae_crypto::sha256(&response.body).0), digest);
        }
    }
}

fn large_oracle_rows() -> Vec<Query> {
    let key = |n: u8| {
        let mut bytes = [0; 32];
        bytes[31] = n;
        bytes
    };
    // The original listener served 1,000 queries, half of them answered,
    // in trie order. Include serialized metadata in the reader budget.
    let mut retained = 0;
    let mut rows: Vec<_> = (1..=1000u16)
        .map(|n| {
            let closed = n % 2 == 0;
            let mut row = Query::new(
                ae_types::Id::new(ae_types::IdTag::Oracle, key(1)),
                ae_types::AccountPublicKey(key(9)),
                u64::from(n).into(),
                n.to_be_bytes().repeat(if closed { 1792 } else { 3584 }),
                7.into(),
                101.into(),
                9.into(),
            )
            .unwrap();
            if closed {
                row.response = Some([42, 255].repeat(1792));
            }
            retained += row.serialize().unwrap().len() + std::mem::size_of::<Query>();
            row
        })
        .collect();
    assert!(retained <= ae_chain::oracle::Limits::default().retained_bytes);
    rows.sort_unstable_by_key(|row| row.id);
    rows
}

fn large_oracle_operation() -> Operation {
    route(&[
        b"oracles",
        b"ok_11111111111111111111111111111118qjnEr",
        b"queries",
    ])
    .unwrap()
}

#[test]
fn native_large_oracle_page_preserves_every_encoded_query() {
    let rows = large_oracle_rows();
    for (v3, query, len, expected) in [
        (
            false,
            "limit=1000",
            9853369,
            "79c80942067075a5a4748a0ef5ef7c8e74067d7ad85a8c1fb002503b9dcdfafd",
        ),
        (
            true,
            "limit=1000",
            9853369,
            "79c80942067075a5a4748a0ef5ef7c8e74067d7ad85a8c1fb002503b9dcdfafd",
        ),
        (
            true,
            "limit=1000&int-as-string=true",
            9861369,
            "47384bc686c687eb9f11067d7e4a77ecb3f409a30a93767a90ca5396ea58231c",
        ),
    ] {
        let mut op = large_oracle_operation();
        op.validate(query).unwrap();
        let strings = v3 && super::super::transport::strings(query).unwrap();
        let response = render(&op, Ok(Reply::Queries(rows.clone())), v3, strings);
        assert_eq!(response.status, 200, "{v3} {query}");
        assert_eq!(response.body.len(), len);
        assert_eq!(hex::encode(ae_crypto::sha256(&response.body).0), expected);
    }
}

#[test]
fn native_large_oracle_page_keeps_the_page_boundary_and_filter() {
    let rows = large_oracle_rows();
    for (query, len, expected) in [
        (
            "type=all",
            197062,
            "bad7a69a35a55f8b3e20ab6ad87e5f9d67410a988fdd1033bf2cc3b27d4befd7",
        ),
        (
            "limit=1000&type=open",
            4927701,
            "7fa4ca5cf80232157e317b74f143ec31fa68d710ba5aec162d8824c10d705b86",
        ),
        (
            "limit=1000&type=closed",
            4925688,
            "15934bbaba181327e43cab7b4821d832b8d20550f9a48934fd1bee84ee27410e",
        ),
        (
            "limit=800",
            7882581,
            "b1f3bf7addbdcc26dbbf78c7d3315be05738f73c967b0910c1ff552d0341c85e",
        ),
    ] {
        let mut op = large_oracle_operation();
        op.validate(query).unwrap();
        let (_, Kind::Queries { filter, limit, .. }) = op.decode().unwrap() else {
            panic!("expected query page")
        };
        let subset = rows
            .iter()
            .filter(|q| filter == QueryFilter::All || q.is_open() == (filter == QueryFilter::Open))
            .take(limit)
            .cloned()
            .collect();
        let response = render(&op, Ok(Reply::Queries(subset)), true, false);
        assert_eq!(response.status, 200, "{query}");
        assert_eq!(response.body.len(), len);
        assert_eq!(hex::encode(ae_crypto::sha256(&response.body).0), expected);
    }
}

#[test]
fn native_large_oracle_page_rejects_errors_without_a_prefix() {
    for (query, expected) in [
        (
            "limit=1001",
            "6d11d3304fcb34b6daca20670ffbe9fe8b9cae53d124a6462830de17674ff06f",
        ),
        (
            "limit=1000&type=other",
            "8e49f16db9ceb49efc24c4101eb12519c3c7fbe6dbe43a15bbe6a46edb643d5b",
        ),
        (
            "limit=abc",
            "d18a5b2e6c7bd14cb59dbaa5220727ddccfb1feb90b294feb065711c5e964146",
        ),
    ] {
        let response = large_oracle_operation().validate(query).unwrap_err();
        assert_eq!(response.status, 400);
        assert_eq!(hex::encode(ae_crypto::sha256(&response.body).0), expected);
    }
    let mut op = large_oracle_operation();
    op.validate("limit=1000").unwrap();
    let mut rows = vec![query_record(); 1000];
    rows[999].sender_nonce = Unsigned::from_field_bytes(&[255; 9]).unwrap();
    let invalid = render(&op, Ok(Reply::Queries(rows)), false, false);
    assert_eq!(invalid.status, 500);
    assert!(invalid.body.is_empty());
    let mut rows = vec![query_record(); 3];
    for q in &mut rows {
        q.response = Some(vec![5; 3 << 20]);
    }
    let busy = render(&op, Ok(Reply::Queries(rows)), true, false);
    assert_eq!(busy.status, 503);
    assert_eq!(busy.headers["retry-after"], "3");
    assert_eq!(busy.body, Response::unavailable(true).body);
}
