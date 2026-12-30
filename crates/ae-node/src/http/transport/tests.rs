use super::*;
use ae_types::Hash256;
mod supply;

#[test]
fn native_status_lines_cover_pruned_state_and_request_errors() {
    // The account, transaction-info and token-supply APIs use 410 for
    // historical state that has been garbage-collected.
    assert_eq!(status_line(410), "HTTP/1.1 410 Gone\r\n");
    assert_eq!(status_line(403), "HTTP/1.1 403 Forbidden\r\n");
    assert_eq!(
        status_line(413),
        "HTTP/1.1 413 Request Entity Too Large\r\n"
    );
}

#[test]
fn key_block_submission_uses_internal_chain_post_without_debug_or_query_parsing() {
    for version in ["v2", "v3"] {
        for tag in ["internal", "chain", "debug", "external"] {
            let mut request = Request {
                method: "POST".into(),
                path: format!("/{version}/key-blocks"),
                query: "int-as-string=invalid&ignored=%zz".into(),
                headers: [("content-type".into(), "application/json".into())].into(),
            };
            let config = Config {
                target: super::super::Target::Internal,
                groups: [tag.into()].into(),
                ..Default::default()
            };
            let result = plan_checked(&request, &config, || {
                panic!("key submission has no debug authorization")
            });
            if ["internal", "chain"].contains(&tag) {
                assert!(matches!(
                    result,
                    Ok((Operation::PostKeyBlock { .. }, false))
                ));
                request.method = "GET".into();
                let response = plan(&request, &config).unwrap_err();
                assert_eq!(response.status, 405);
                assert_eq!(response.headers["allow"], "POST");
            } else {
                assert_eq!(result.unwrap_err().status, 404);
            }
        }
    }
}

#[test]
fn beneficiary_route_ignores_queries_after_method_and_debug_authorization() {
    for v3 in [false, true] {
        for query in [
            "",
            "int-as-string=invalid",
            "int-as-string=true",
            "ignored=%zz",
            "ignored=%FF",
            "int-as-string&int-as-string=false",
        ] {
            let request = Request {
                method: "GET".into(),
                path: format!(
                    "/{}/debug/accounts/beneficiary",
                    if v3 { "v3" } else { "v2" }
                ),
                query: query.into(),
                headers: Default::default(),
            };
            let config = Config {
                target: super::super::Target::Internal,
                groups: ["internal".into()].into(),
                ..Default::default()
            };
            assert!(matches!(
                plan_checked(&request, &config, || Ok(())),
                Ok((
                    Operation::Internal {
                        operation: super::super::internal::Operation::Beneficiary,
                        ..
                    },
                    false
                ))
            ));
            assert_eq!(
                plan_checked(&request, &config, || Err(Response::empty(403)))
                    .err()
                    .unwrap()
                    .status,
                403
            );
        }
    }
}

#[tokio::test]
async fn original_debug_gate_wire_responses_preserve_configuration_and_preflight_order() {
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
    use crate::dry_run_worker::pipeline::configuration::Settings;
    use crate::http::{Target, dry_run};
    use std::{cell::Cell, sync::Arc, time::Duration};
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_debug_gate.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 428);
    for row in rows {
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        let configuration = &input["configuration"];
        let user = Configuration::from_value(configuration["user"].clone()).unwrap();
        let mut context = Context::new(Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        if let Some(value) = configuration.get("application") {
            context
                .set("aehttp".into(), "internal".into(), value.clone())
                .unwrap();
        }
        let settings = Settings::capture(&user, Arc::new(context), 8).unwrap();
        let internal = input["operation"] == "DryRunTxs";
        let v3 = row["version"] == "oas3";
        let path = format!(
            "/{}{}",
            if v3 { "v3" } else { "v2" },
            if internal {
                "/debug/transactions/dry-run"
            } else {
                "/dry-run"
            }
        );
        let raw = String::from_utf8(hex::decode(input["raw"].as_str().unwrap()).unwrap())
            .unwrap()
            .replacen("/dry-run", &path, 1);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (done, wait) = tokio::sync::oneshot::channel();
        let client = tokio::spawn(async move {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket.write_all(raw.as_bytes()).await.unwrap();
            let _ = wait.await;
        });
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = Socket::new(socket);
        let config = Config {
            target: if internal {
                Target::Internal
            } else {
                Target::External
            },
            groups: ["debug".into(), "dry-run".into()].into(),
            timeout: Duration::from_millis(25),
            ..Default::default()
        };
        let gates = Cell::new(0);
        let logic = Cell::new(false);
        let outcome = async {
            let read = Pipeline::default()
                .read(&mut socket, &config, 1)
                .await
                .map_err(Response::empty)?
                .unwrap();
            plan_checked(&read.request, &config, || {
                gates.set(gates.get() + 1);
                dry_run::service::authorize_internal(&settings)
            })?;
            let data = body::read(
                &mut socket,
                &mut body::Input::new(&read.request.headers, read.prefetched),
                &config,
            )
            .await?;
            let body = match &data {
                super::super::post::Body::Complete(b) => dry_run::schema::Body::Complete(b),
                super::super::post::Body::More(b) => dry_run::schema::Body::More(b),
            };
            let parsed = dry_run::schema::request(body, v3, &read.request.query, config.body_bytes)
                .map_err(|e| e.response())?;
            logic.set(true);
            let mut params = json!({"DryRunInput": parsed.input});
            if v3 {
                params["int-as-string"] = json!(parsed.strings);
            }
            assert_eq!(row["logic"], json!([params]), "{input} {row}");
            let value = dry_run::schema::render(200, json!({"results": []}), v3, parsed.strings)
                .map_err(|e| e.response())?;
            Ok::<_, Response>(Response::json(200, value))
        }
        .await;
        let _ = done.send(());
        client.await.unwrap();
        let response = outcome.unwrap_or_else(|error| error);
        assert_eq!(
            u64::from(response.status),
            row["status"].as_u64().unwrap(),
            "{input} {row}"
        );
        let expected = hex::decode(row["body"].as_str().unwrap()).unwrap();
        if expected.is_empty() {
            assert!(response.body.is_empty(), "{input} {row}");
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&expected).unwrap(),
                "{input} {row}"
            );
        }
        assert_eq!(
            gates.get(),
            if internal {
                row["gates"].as_u64().unwrap()
            } else {
                0
            },
            "{input} {row}"
        );
        assert_eq!(
            logic.get(),
            !row["logic"].as_array().unwrap().is_empty(),
            "{input} {row}"
        );
        for header in ["allow", "content-type"] {
            assert_eq!(
                response.headers.get(header).map(String::as_str),
                row["headers"]
                    .get(header)
                    .and_then(serde_json::Value::as_str),
                "{header} {input} {row}"
            );
        }
    }
}

#[tokio::test]
async fn original_post_wire_cases_match_request_parsing_and_validation_order() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_post_wire.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 66);
    let mut compared = 0;
    for row in rows {
        // This capture deliberately bypassed CORS middleware. The real node
        // and Rust listener intercept OPTIONS before Cowboy REST routing.
        if row["input"]["name"] == "method_OPTIONS" {
            continue;
        }
        let v3 = row["v3"].as_bool().unwrap();
        let raw = String::from_utf8(hex::decode(row["input"]["raw"].as_str().unwrap()).unwrap())
            .unwrap()
            .replacen(
                "/transactions",
                if v3 {
                    "/v3/transactions"
                } else {
                    "/v2/transactions"
                },
                1,
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (done, wait) = tokio::sync::oneshot::channel();
        let client = tokio::spawn(async move {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket.write_all(raw.as_bytes()).await.unwrap();
            let _ = wait.await;
            drop(socket);
        });
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = Socket::new(socket);
        let config = Config {
            groups: ["transaction".into()].into(),
            timeout: std::time::Duration::from_millis(25),
            ..Default::default()
        };
        let outcome = async {
            let read = Pipeline::default()
                .read(&mut socket, &config, 1)
                .await
                .map_err(Response::empty)?
                .unwrap();
            plan(&read.request, &config)?;
            let data = body::read(
                &mut socket,
                &mut body::Input::new(&read.request.headers, read.prefetched),
                &config,
            )
            .await?;
            let value = crate::http::post::body_value(data, v3, config.body_bytes)?;
            if v3 {
                strings(&read.request.query)?;
            }
            Ok::<_, Response>(value)
        }
        .await;
        let _ = done.send(());
        client.await.unwrap();
        match outcome {
            Ok(value) => {
                assert_eq!(row["status"], 200, "{row}");
                let expected = &row["logic"][0][if v3 { "EncodedTx" } else { "Tx" }];
                assert_eq!(value, *expected, "{row}");
            }
            Err(response) => {
                assert_eq!(
                    u64::from(response.status),
                    row["status"].as_u64().unwrap(),
                    "{row}"
                );
                let value: serde_json::Value = if response.body.is_empty() {
                    serde_json::Value::Null
                } else {
                    serde_json::from_slice(&response.body).unwrap()
                };
                assert_eq!(value, row["body"], "{row}");
            }
        }
        compared += 1;
    }
    assert_eq!(compared, 64);
}

#[test]
fn cowboy_name_paths_require_percent_encoding_without_restricting_query_text() {
    for name in ["bücher.chain", "[alice].chain", "{name}.chain"] {
        assert!(path_segments(&format!("/v3/names/{name}")).is_none());
    }
    for (name, expected) in [
        ("b%C3%BCcher.chain", "bücher.chain"),
        ("%5Balice%5d.chain", "[alice].chain"),
        ("%7Bname%7D.chain", "{name}.chain"),
        ("a+b.chain", "a+b.chain"),
    ] {
        let parts = path_segments(&format!("/v2/auctions/{name}")).unwrap();
        assert_eq!(parts[2], expected.as_bytes());
    }
    assert_eq!(
        query_value("label[]=bücher+chain", b"label[]").unwrap(),
        Some(Some("bücher chain".as_bytes().to_vec()))
    );
}

#[test]
fn original_cowboy_paths_preserve_segment_boundaries_dots_and_error_bodies() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_paths.json"
    ))
    .unwrap();
    let rows = corpus["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 252);
    for pair in rows.chunks_exact(2) {
        let row = if pair[0]["tokens"][0] == "7633" {
            &pair[1]
        } else {
            &pair[0]
        };
        let raw = row["input"]["path"].as_str().unwrap();
        let parts = path_segments(raw);
        if row["tokens"] == "badrequest" {
            assert!(parts.is_none());
        } else {
            let expected: Vec<_> = row["tokens"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| hex::decode(p.as_str().unwrap()).unwrap())
                .collect();
            assert_eq!(parts, Some(expected), "{row}");
        }
        let request = Request {
            method: "GET".into(),
            path: raw.into(),
            query: String::new(),
            headers: Headers::new(),
        };
        let planned = plan(&request, &Config::default());
        let expected = &row["result"];
        if let Some(error) = expected["route_error"].as_str() {
            assert_eq!(
                planned.unwrap_err().status,
                if error == "badrequest" { 400 } else { 404 },
                "{row}"
            );
            continue;
        }
        let (_, route) = response::route(raw, &Config::default()).unwrap();
        match route {
            Operation::Blocks { operation, .. } => {
                use super::super::blocks::Operation as B;
                let (name, binding) = match operation {
                    B::Top { envelope: true } => ("GetTopBlock", None),
                    B::Top { envelope: false } => ("GetTopHeader", None),
                    B::CurrentKey => ("GetCurrentKeyBlock", None),
                    B::KeyHash(h) => ("GetKeyBlockByHash", Some(("hash", h))),
                    B::KeyHeight(h) => ("GetKeyBlockByHeight", Some(("height", h))),
                    B::MicroHeader(h) => ("GetMicroBlockHeaderByHash", Some(("hash", h))),
                    B::MicroCount(h) => ("GetMicroBlockTransactionsCountByHash", Some(("hash", h))),
                    B::CurrentGeneration => ("GetCurrentGeneration", None),
                    B::GenerationHash(h) => ("GetGenerationByHash", Some(("hash", h))),
                    B::GenerationHeight(h) => ("GetGenerationByHeight", Some(("height", h))),
                };
                assert_eq!(expected["operation"], name);
                if let Some((name, value)) = binding {
                    assert_eq!(
                        value,
                        hex::decode(expected["bindings"][name].as_str().unwrap()).unwrap()
                    );
                }
            }
            Operation::Status { .. } => assert_eq!(expected["operation"], "GetStatus"),
            _ => panic!("unexpected captured route"),
        }
        assert_eq!(planned.is_ok(), expected["logic_reads"] == 1, "{row}");
        let response = super::dispatch(
            planned,
            Err(Response::json(500, json!({"reason":"controlled provider"}))),
        );
        assert_eq!(
            response.status,
            expected["result"]["response"]["code"].as_u64().unwrap() as u16,
            "{row}"
        );
        if expected["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            assert!(response.headers.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                expected["result"]["response"]["body"],
                "{row}"
            );
        }
    }
}

#[test]
fn original_block_request_coercion_and_schema_wrappers_match_both_versions() {
    let corpus: serde_json::Value = crate::http::json_fixture("erlang_http_block_schema.json");
    let mut checked = 0;
    for row in corpus["rows"].as_array().unwrap() {
        let input = corpus["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == row["id"])
            .unwrap();
        let operation = super::super::blocks::tests::operation(
            input["operation"].as_str().unwrap(),
            &input["bindings"],
        );
        if operation.is_none() && input["operation"] != "GetPendingKeyBlock" {
            continue;
        }
        let v3 = row["module"] == "oas_endpoints";
        // The native capture provides parsed Cowboy bindings directly. This
        // tests schema processing, including empty bindings, independently of
        // path matching (covered by the original Cowboy path fixture above).
        let plan = (|| {
            let strings = if v3 {
                strings(row["query"]["query"].as_str().unwrap())?
            } else {
                false
            };
            if let Some(operation) = operation {
                operation.validate_path(v3)?;
                Ok((Operation::Blocks { operation, v3 }, strings))
            } else {
                Ok((Operation::PendingKey, strings))
            }
        })();
        assert_eq!(plan.is_ok(), row["logic_reads"] == 1, "{row}");
        let code = input["code"].as_u64().unwrap() as u16;
        let body = input["body"].clone();
        let result = if code == 200 {
            Ok(body)
        } else {
            Err(Response::json(code, body))
        };
        let response = super::dispatch(plan, result);
        assert_eq!(
            response.status,
            row["result"]["response"]["code"].as_u64().unwrap() as u16,
            "{row}"
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty(), "{row}");
            assert!(response.headers.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                row["result"]["response"]["body"],
                "{row}"
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 2616);
}

fn dispatch(request: &Request, config: &Config, selected: Result<Current, Response>) -> Response {
    let plan = plan(request, config);
    let height = matches!(plan, Ok((Operation::Current { height: true }, _)));
    super::dispatch(plan, selected.map(|s| response::current(s, height)))
}

fn corpus() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_surface.json"
    ))
    .unwrap()
}
#[test]
fn original_current_key_callbacks_and_failure_responses_match_both_api_versions() {
    let corpus = corpus();
    let rows = corpus["dispatch"].as_array().unwrap();
    assert_eq!(rows.len(), 96);
    let config = Config::default();
    for row in rows {
        for version in ["v2", "v3"] {
            let height = row["operation"] == "GetCurrentKeyBlockHeight";
            let request = Request {
                method: "GET".into(),
                path: format!(
                    "/{version}/key-blocks/current/{}",
                    if height { "height" } else { "hash" }
                ),
                query: String::new(),
                headers: Headers::new(),
            };
            let selected = match row["failure"].as_str().unwrap() {
                "none" => Ok(Current {
                    revision: 4,
                    top: Hash256([99; 32]),
                    key: Hash256(
                        hex::decode(row["hash"].as_str().unwrap())
                            .unwrap()
                            .try_into()
                            .unwrap(),
                    ),
                    height: row["height"].as_u64().unwrap(),
                }),
                "overload" => Err(failure(chain::Error::Busy)),
                "unstable" => Err(failure(chain::Error::Timeout)),
                "storage" => Err(failure(chain::Error::Storage(
                    ae_chain::repository::Error::Backend("native controlled failure".into()),
                ))),
                _ => unreachable!(),
            };
            let response = dispatch(&request, &config, selected);
            assert_eq!(
                response.status,
                row["code"].as_u64().unwrap() as u16,
                "{row}"
            );
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                row["body"],
                "{row}"
            );
            let mut headers = response.headers;
            headers.remove("content-type");
            assert_eq!(
                serde_json::to_value(headers).unwrap(),
                row["headers"],
                "{row}"
            );
        }
    }
}
#[test]
fn original_boolean_coercion_and_query_version_scope() {
    for row in corpus()["booleans"].as_array().unwrap() {
        let query = match &row["input"] {
            serde_json::Value::Bool(true) => "int-as-string".into(),
            serde_json::Value::Bool(false) => "int-as-string=false".into(),
            serde_json::Value::String(value) => format!("int-as-string={value}"),
            _ => unreachable!(),
        };
        match strings(&query) {
            Ok(value) => assert_eq!(json!({"value":value}), row["result"]),
            Err(response) => {
                // The standalone coercion fixture reports a parameter error;
                // the actual schema wrapper cannot encode it and emits 500.
                assert!(row["result"]["error"].is_object());
                assert_eq!(response.status, 500);
                assert!(response.body.is_empty());
            }
        }
    }
    assert!(strings("x=1&int%2das%2dstring=TRUE&int-as-string=false").unwrap());
    assert!(!strings("int-as-string=false&int-as-string=true").unwrap());
    assert!(strings("ignored=%zz").is_err());
    let current = Current {
        revision: 1,
        top: Hash256([0; 32]),
        key: Hash256([0; 32]),
        height: u64::MAX,
    };
    for (version, expected) in [
        ("v2", json!({"height":u64::MAX})),
        ("v3", json!({"height":u64::MAX.to_string()})),
    ] {
        let request = Request {
            method: "GET".into(),
            path: format!("/{version}/key-blocks/current/height"),
            query: "int-as-string=true".into(),
            headers: Headers::new(),
        };
        let response = dispatch(&request, &Config::default(), Ok(current));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
            expected
        );
    }
    for v3 in [false, true] {
        for query in ["int-as-string=true", "int-as-string=invalid", "ignored=%zz"] {
            let request = Request {
                method: "GET".into(),
                path: format!("/{}/sync-status", if v3 { "v3" } else { "v2" }),
                query: query.into(),
                headers: Headers::new(),
            };
            assert_eq!(
                plan(&request, &Config::default()).unwrap(),
                (Operation::SyncStatus { v3 }, false)
            );
        }
    }
}
#[test]
fn routing_methods_groups_and_preflight_are_separate() {
    let mut config = Config::default();
    let mut request = Request {
        method: "OPTIONS".into(),
        path: "/unknown".into(),
        query: String::new(),
        headers: Headers::new(),
    };
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        200
    );
    request.method = "GET".into();
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        404
    );
    request.path = "/v3/key-blocks/current/height".into();
    request.method = "POST".into();
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        405
    );
    request.method = "GET".into();
    request.headers.insert("accept".into(), "text/html".into());
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        406
    );
    request.headers.clear();
    config.target = super::super::Target::Internal;
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        404
    );
    config.target = super::super::Target::External;
    config.groups.clear();
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        404
    );
    config.groups.insert("external".into());
    assert_eq!(
        dispatch(&request, &config, Err(Response::unavailable(false))).status,
        503
    );
    for target in [
        super::super::Target::External,
        super::super::Target::Internal,
        super::super::Target::Rosetta,
        super::super::Target::RosettaOffline,
    ] {
        config.target = target;
        for group in ["chain", "node_info", "external"] {
            config.groups = [group.into()].into();
            for path in ["/v3/sync-status", "/v3/peers/pubkey", "/v3/status"] {
                request.path = path.into();
                assert_eq!(
                    plan(&request, &config).is_ok(),
                    target == super::super::Target::External && group != "chain"
                );
            }
        }
    }
}

#[test]
fn original_full_router_groups_match_every_implemented_route_without_exposing_other_targets() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_routing_groups.json"
    ))
    .unwrap();
    // This inventory grows as actual endpoint implementations are connected.
    let mut implemented = vec![
        "GetRecentGasPrices",
        "GetChainEnds",
        "GetProtocolParameters",
        "GetNodeSettings",
        "GetCurrency",
        "GetPinningTx",
        "GetHyperchainContractPubkeys",
        "GetAccountByPubkey",
        "GetAccountByPubkeyAndHash",
        "GetAccountByPubkeyAndHeight",
        "GetAccountNextNonce",
        "GetPendingAccountTransactionsByPubkey",
        "GetContract",
        "GetContractCode",
        "GetContractPoI",
        "GetChannelByPubkey",
        "GetNameEntryByName",
        "GetNameEntryByNameHash",
        "GetAuctionEntryByName",
        "GetOracleByPubkey",
        "GetOracleQueriesByPubkey",
        "GetOracleQueryByPubkeyAndQueryId",
        "GetTopBlock",
        "GetTopHeader",
        "GetCurrentGeneration",
        "GetGenerationByHash",
        "GetGenerationByHeight",
        "GetCurrentKeyBlock",
        "GetCurrentKeyBlockHash",
        "GetCurrentKeyBlockHeight",
        "GetKeyBlockByHash",
        "GetKeyBlockByHeight",
        "GetPendingKeyBlock",
        "GetMicroBlockHeaderByHash",
        "GetMicroBlockTransactionsByHash",
        "GetMicroBlockTransactionsCountByHash",
        "GetMicroBlockTransactionByHashAndIndex",
        "GetPeerPubkey",
        "GetNodePubkey",
        "GetCrashRequest",
        "GetCommitmentId",
        "GetPeerCount",
        "GetPeers",
        "GetNodeBeneficiary",
        "GetPendingTransactions",
        "DeleteTxFromMempool",
        "GetCheckTxInPool",
        "GetNetworkStatus",
        "GetChannelsFsmCount",
        "GetTokenSupplyByHeight",
        "GetStatus",
        "GetSyncStatus",
        "PostTransaction",
        "PostKeyBlock",
        "GetTransactionByHash",
        "GetTransactionInfoByHash",
        "ProtectedDryRunTxs",
        "DryRunTxs",
        "PostPayingFor",
    ];
    implemented.extend(crate::http::construction::Operation::ALL.map(|op| op.id()));
    let catalog: Vec<_> = ["swagger2", "oas3"]
        .into_iter()
        .flat_map(|v| fixture["tables"][v].as_array().unwrap())
        .collect();
    assert_eq!(implemented.len(), 80);
    assert_eq!(
        catalog
            .iter()
            .filter(|op| implemented.contains(&op["id"].as_str().unwrap()))
            .count(),
        150
    );
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 280);
    let mut checked = 0;
    for row in fixture["rows"].as_array().unwrap() {
        let target = match row["target"].as_str().unwrap() {
            "external" => super::super::Target::External,
            "internal" => super::super::Target::Internal,
            "rosetta" => super::super::Target::Rosetta,
            "rosetta_offline" => super::super::Target::RosettaOffline,
            "unknown" => {
                assert_eq!(row["paths"].as_array().unwrap().len(), 1);
                continue;
            }
            _ => panic!("target"),
        };
        let config = Config {
            target,
            groups: row["groups"]
                .as_array()
                .unwrap()
                .iter()
                .map(|g| g.as_str().unwrap().to_owned())
                .collect(),
            ..Default::default()
        };
        for op in &catalog {
            let path = op["path"].as_str().unwrap();
            let pattern = path.replace('{', ":").replace('}', "");
            let path = path
                .split('/')
                .map(|p| if p.starts_with('{') { "1" } else { p })
                .collect::<Vec<_>>()
                .join("/");
            let enabled = implemented.contains(&op["id"].as_str().unwrap())
                && row["paths"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|p| p[0] == pattern && p[1] == "aehttp_api_handler");
            let mut request = Request {
                method: op["method"].as_str().unwrap().to_ascii_uppercase(),
                path,
                query: String::new(),
                headers: Headers::from([
                    ("content-type".into(), "application/json".into()),
                    ("content-length".into(), "0".into()),
                ]),
            };
            let result = plan(&request, &config);
            assert_eq!(
                result.is_ok(),
                enabled,
                "{} {} {}: {result:?}",
                row["target"],
                row["groups"],
                op["path"]
            );
            if enabled {
                if matches!(
                    result,
                    Ok((
                        Operation::Hyperchain(_)
                            | Operation::Internal {
                                operation: super::super::internal::Operation::ChannelCount,
                                ..
                            },
                        _
                    ))
                ) {
                    for query in [
                        "int-as-string=true",
                        "int-as-string",
                        "int-as-string=invalid",
                        "ignored=%GG",
                        "int-as-string=true&int-as-string=false",
                        "int%2Das%2Dstring=TRUE",
                    ] {
                        request.query = query.into();
                        assert!(!plan(&request, &config).unwrap().1);
                    }
                    request.query.clear();
                }
                let method = request.method.clone();
                request.method = if method == "DELETE" { "GET" } else { "DELETE" }.into();
                let rejected = plan(&request, &config).unwrap_err();
                assert_eq!(rejected.status, 405);
                assert_eq!(rejected.headers["allow"], method);
            } else {
                assert_eq!(result.unwrap_err().status, 404);
            }
            checked += 1;
        }
    }
    assert_eq!(checked, 33600);
}

#[test]
fn ordinary_json_accept_matches_native_fixed_offer_for_all_http_targets() {
    use crate::http::Target;
    // aehttp_spec_handler and aehttp_api_handler both offer the same single
    // application/json representation to Cowboy. Only reuse the Accept decision
    // from the captured /api rows; a successful plan still has to dispatch.
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_specification.json"
    ))
    .unwrap();
    let rows = fixture["wire"].as_array().unwrap();
    for i in 0..19 {
        let id = format!("accept_{i}");
        let row = rows.iter().find(|r| r["id"] == id).unwrap();
        let headers = row["input"]["headers"].as_array().unwrap();
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0][0], "accept");
        let accept = headers[0][1].as_str().unwrap();
        for (target, group, method, path) in [
            (
                Target::External,
                "chain",
                "GET",
                "/v2/key-blocks/current/height",
            ),
            (
                Target::External,
                "chain",
                "GET",
                "/v3/key-blocks/current/height",
            ),
            (
                Target::Internal,
                "internal",
                "POST",
                "/v3/debug/transactions/dry-run",
            ),
            (
                Target::Internal,
                "internal",
                "DELETE",
                "/v3/node/operator/mempool/hash/id",
            ),
            (Target::Rosetta, "Block", "POST", "/block"),
            (Target::RosettaOffline, "Block", "POST", "/block"),
        ] {
            let config = Config {
                target,
                groups: [group.into()].into(),
                ..Default::default()
            };
            let mut request = Request {
                method: method.into(),
                path: path.into(),
                query: String::new(),
                headers: [("accept".into(), accept.into())].into(),
            };
            if method == "POST" {
                request
                    .headers
                    .insert("content-type".into(), "application/json".into());
            }
            let result = plan(&request, &config);
            let expected = &row["response"]["status"];
            if expected == 200 {
                assert!(result.is_ok(), "{target:?} {path} {id}");
            } else {
                let mut error = result.unwrap_err();
                assert_eq!(expected, error.status, "{target:?} {path} {id}");
                assert!(error.body.is_empty());
                error.stamp(&config, &request.headers, Some(123));
                assert_eq!(error.headers["x-ae-height"], "123");
                assert!(!error.headers.contains_key("content-type"));
            }
        }
    }
}

#[test]
fn json_media_parameters_follow_cowboy_charset_and_separator_rules() {
    for (value, accept, content) in [
        ("application/json", 200, 200),
        ("application/json; charset=UTF-8", 406, 200),
        ("application/json; charset=", 406, 200),
        ("application/json; charset=;profile=json", 406, 200),
        ("application/json; charset=\"\"", 406, 200),
        ("application/json; CHARSET=", 400, 415),
        ("application/json; charset =UTF-8", 400, 415),
        ("application/json; charset= UTF-8", 400, 415),
        ("application/json; name=", 400, 415),
        ("application/json; name=\"x y\"", 406, 200),
        ("application/json; q=1; charset=", 400, 200),
        ("text/plain; charset=, application/json", 200, 415),
    ] {
        let accepted = super::super::specification::negotiate_json(&Headers::from([(
            "accept".into(),
            value.into(),
        )]));
        let posted =
            body::validate_headers(&Headers::from([("content-type".into(), value.into())]));
        assert_eq!(
            accepted.map_or_else(|r| r.status, |_| 200),
            accept,
            "Accept {value}"
        );
        assert_eq!(
            posted.map_or_else(|r| r.status, |_| 200),
            content,
            "Content-Type {value}"
        );
    }
}

#[test]
fn ordinary_json_accept_preserves_method_preflight_gate_and_validation_order() {
    let config = Config {
        target: crate::http::Target::Internal,
        groups: ["internal".into()].into(),
        ..Default::default()
    };
    for (method, enabled, accept, expected) in [
        ("OPTIONS", false, "application/json;q=bad", 200),
        ("GET", false, "application/json;q=bad", 405),
        ("POST", false, "application/json;q=bad", 403),
        ("POST", true, "application/json;q=bad", 400),
        ("POST", true, "application/json;q=0.0000", 400),
        (
            "POST",
            true,
            "application/json;profile=unknown, text/*",
            406,
        ),
        ("POST", true, "application/json;q=0, */*;q=1", 415),
        ("POST", true, "application/*;q=0.3", 415),
        (
            "POST",
            true,
            "application/*;q=0, application/json;q=0.001",
            415,
        ),
    ] {
        let request = Request {
            method: method.into(),
            path: "/v3/debug/transactions/dry-run".into(),
            query: String::new(),
            headers: [("accept".into(), accept.into())].into(),
        };
        let response = plan_checked(&request, &config, || {
            assert_eq!(method, "POST");
            if enabled {
                Ok(())
            } else {
                Err(Response::empty(403))
            }
        })
        .unwrap_err();
        assert_eq!(response.status, expected, "{method} {enabled} {accept}");
    }
    let config = Config::default();
    for (accept, expected) in [
        ("application/json, text/plain;q=bad", 400),
        ("text/plain", 406),
        ("*/*;q=0", 500),
    ] {
        let request = Request {
            method: "GET".into(),
            path: "/v3/key-blocks/current/height".into(),
            query: "int-as-string=invalid".into(),
            headers: [("accept".into(), accept.into())].into(),
        };
        assert_eq!(
            plan(&request, &config).unwrap_err().status,
            expected,
            "{accept}"
        );
    }
}

#[test]
fn original_cowboy_queries_match_supported_operations_and_error_headers() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_queries.json"
    ))
    .unwrap();
    let mut count = 0;
    for row in native["rows"].as_array().unwrap() {
        let suffix = match row["id"].as_str().unwrap() {
            "GetCurrentKeyBlockHeight" => "/key-blocks/current/height",
            "GetCurrentKeyBlockHash" => "/key-blocks/current/hash",
            "GetSyncStatus" => "/sync-status",
            "GetPeerPubkey" => "/peers/pubkey",
            "GetStatus" => "/status",
            _ => unreachable!(),
        };
        let input = native["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == row["id"])
            .unwrap();
        let v3 = row["module"] == "oas_endpoints";
        let request = Request {
            method: "GET".into(),
            path: format!("/{}{suffix}", if v3 { "v3" } else { "v2" }),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: [("origin".into(), "https://client.example".into())].into(),
        };
        let config = Config::default();
        let planned = plan(&request, &config);
        assert_eq!(
            u64::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap(),
            "{row}"
        );
        let body = if row["id"] == "GetPeerPubkey" {
            super::super::key::body(ae_types::PeerPublicKey(
                hex::decode(native["peer_key"].as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap(),
            ))
        } else {
            input["body"].clone()
        };
        let mut response = super::dispatch(planned, Ok(body));
        response.stamp(&config, &request.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            response.status,
            expected["code"].as_u64().unwrap() as u16,
            "{row}"
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty(), "{row}");
            assert!(response.headers.is_empty(), "{row}");
            assert_eq!(expected["headers"], json!({"content-length":"0"}));
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                expected["body"],
                "{row}"
            );
            for name in ["x-ae-height", "access-control-allow-origin"] {
                assert_eq!(
                    response.headers[name],
                    expected["headers"][name].as_str().unwrap()
                );
            }
        }
        count += 1;
    }
    assert_eq!(count, 260);
}

#[test]
fn original_oracle_http_wrapper_matches_all_parameters_schemas_versions_and_error_headers() {
    use super::super::oracles::Selection;
    use ae_state::oracles::QueryFilter;
    let f: serde_json::Value = crate::http::json_fixture("erlang_http_oracle_schema.json");
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 716);
    assert_eq!(rows.len(), 8592);
    let config = Config {
        groups: ["oracle".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let suffix = match input["operation"].as_str().unwrap() {
            "GetOracleByPubkey" => String::new(),
            "GetOracleQueriesByPubkey" => "/queries".into(),
            _ => format!(
                "/queries/{}",
                input["bindings"]["query-id"].as_str().unwrap()
            ),
        };
        let base = input["query_base"].as_str().unwrap();
        let q = row["query"]["query"].as_str().unwrap();
        let request = Request {
            method: "GET".into(),
            path: format!(
                "/{}/oracles/{}{}",
                if v3 { "v3" } else { "v2" },
                input["bindings"]["pubkey"].as_str().unwrap(),
                suffix
            ),
            query: if base.is_empty() {
                q.into()
            } else {
                format!("{base}&{q}")
            },
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&request, &config);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            request.query
        );
        if let Ok((Operation::Oracles { operation, .. }, strings)) = &planned {
            let mut params = json!({"pubkey":super::super::text::binary(&operation.key)});
            if v3 {
                params["int-as-string"] = json!(strings);
            }
            match &operation.selection {
                Selection::Metadata => (),
                Selection::Query(id) => params["query-id"] = json!(super::super::text::binary(id)),
                Selection::Queries {
                    cursor,
                    filter,
                    limit,
                } => {
                    params["from"] = match cursor {
                        None => json!("undefined"),
                        Some(None) => json!(true),
                        Some(Some(v)) => json!(super::super::text::binary(v)),
                    };
                    params["limit"] = json!(limit);
                    params["type"] = json!(match filter {
                        QueryFilter::All => "all",
                        QueryFilter::Open => "open",
                        QueryFilter::Closed => "closed",
                    });
                }
            }
            assert_eq!(params, row["logic_params"], "{}", request.query);
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let controlled = if code == 200 {
            Ok(input["body"].clone())
        } else {
            Err(Response::json(code, input["body"].clone()))
        };
        let mut response = super::dispatch(planned, controlled);
        response.stamp(&config, &request.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            request.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                request.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height"] {
            assert_eq!(
                response.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_name_http_wrapper_matches_all_raw_bindings_schemas_versions_and_errors() {
    use super::super::names;
    use ae_chain::name::Kind;
    let f: serde_json::Value = crate::http::json_fixture("erlang_http_name_schema.json");
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 747);
    assert_eq!(rows.len(), 11024);
    let config = Config {
        groups: ["name_service".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let (kind, field, suffix) = match input["operation"].as_str().unwrap() {
            "GetNameEntryByName" => (Kind::Name, "name", "names"),
            "GetNameEntryByNameHash" => (Kind::Hash, "name_hash", "names/hash"),
            _ => (Kind::Auction, "name", "auctions"),
        };
        assert!(v3 || kind != Kind::Hash);
        let raw = hex::decode(input["bindings_hex"][field].as_str().unwrap()).unwrap();
        let encoded: String = raw.iter().map(|b| format!("%{b:02X}")).collect();
        let request = Request {
            method: "GET".into(),
            path: format!("/{}/{suffix}/{encoded}", if v3 { "v3" } else { "v2" }),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let operation = Operation::Names {
            operation: names::Operation {
                input: raw.clone(),
                kind,
            },
            v3,
        };
        // The native wrapper harness injects bindings after Cowboy routing.
        // Empty/dot bindings cannot be produced by these literal URL paths;
        // test their wrapper behavior without changing router normalization.
        let planned = if matches!(raw.as_slice(), b"" | b"." | b"..") {
            assert!(response::route(&request.path, &config).is_none());
            super::plan_routed(&request, v3, operation)
        } else {
            let routed = response::route(&request.path, &config).unwrap();
            assert_eq!(routed, (v3, operation));
            plan(&request, &config)
        };
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            request.query
        );
        if let Ok((Operation::Names { operation, .. }, strings)) = &planned {
            let mut params = serde_json::Map::new();
            params.insert(
                field.into(),
                json!(super::super::text::binary(&operation.input)),
            );
            if v3 {
                params.insert("int-as-string".into(), json!(strings));
            }
            assert_eq!(serde_json::Value::Object(params), row["logic_params"]);
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let controlled = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut response = super::dispatch(planned, controlled);
        response.stamp(&config, &request.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            request.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                request.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                response.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_channel_http_wrapper_matches_every_version_schema_integer_mode_and_error() {
    let f: serde_json::Value = crate::http::json_fixture("erlang_http_channel_schema.json");
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 338);
    assert_eq!(rows.len(), 5408);
    let cfg = Config {
        groups: ["channel".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let key = hex::decode(input["bindings_hex"]["pubkey"].as_str().unwrap()).unwrap();
        let encoded: String = key.iter().map(|b| format!("%{b:02X}")).collect();
        let req = Request {
            method: "GET".into(),
            path: format!("/{}/channels/{encoded}", if v3 { "v3" } else { "v2" }),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&req, &cfg);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if let Ok((Operation::Channels { operation, .. }, strings)) = &planned {
            assert_eq!(operation.key, key);
            let mut params = json!({"pubkey":super::super::text::binary(&key)});
            if v3 {
                params["int-as-string"] = json!(strings);
            }
            assert_eq!(params, row["logic_params"]);
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let result = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut r = super::dispatch(planned, result);
        r.stamp(&cfg, &req.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(r.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                req.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                r.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_currency_wrapper_matches_integer_modes_required_fields_and_errors() {
    let f: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_currency_schema.json"
    ))
    .unwrap();
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 105);
    assert_eq!(rows.len(), 840);
    let cfg = Config {
        groups: ["node_info".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        assert_eq!(row["module"], "oas_endpoints");
        let req = Request {
            method: "GET".into(),
            path: "/v3/currency".into(),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&req, &cfg);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if let Ok((Operation::Currency, strings)) = &planned {
            assert_eq!(json!({"int-as-string":strings}), row["logic_params"]);
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let result = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut r = super::dispatch(planned, result);
        r.stamp(&cfg, &req.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(r.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                req.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                r.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_node_settings_wrapper_matches_integer_modes_required_fields_and_errors() {
    let f: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_node_settings_schema.json"
    ))
    .unwrap();
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 165);
    assert_eq!(rows.len(), 1320);
    let cfg = Config {
        groups: ["node_settings".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        assert_eq!(row["module"], "oas_endpoints");
        let req = Request {
            method: "GET".into(),
            path: "/v3/node-settings".into(),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&req, &cfg);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if let Ok((Operation::Settings, strings)) = &planned {
            assert_eq!(json!({"int-as-string":strings}), row["logic_params"]);
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let result = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut r = super::dispatch(planned, result);
        r.stamp(&cfg, &req.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(r.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                req.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                r.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_protocol_parameters_wrapper_matches_integer_modes_required_fields_and_errors() {
    let f: serde_json::Value =
        crate::http::json_fixture("erlang_http_protocol_parameters_schema.json");
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 184);
    assert_eq!(rows.len(), 1472);
    let cfg = Config {
        groups: ["node_info".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        assert_eq!(row["module"], "oas_endpoints");
        let req = Request {
            method: "GET".into(),
            path: "/v3/protocol-parameters".into(),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&req, &cfg);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if let Ok((Operation::Parameters, strings)) = &planned {
            assert_eq!(json!({"int-as-string":strings}), row["logic_params"]);
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let result = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut r = super::dispatch(planned, result);
        r.stamp(&cfg, &req.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(r.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                req.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                r.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_chain_ends_wrapper_matches_both_versions_integer_modes_and_errors() {
    let f: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_chain_ends_schema.json"
    ))
    .unwrap();
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 31);
    assert_eq!(rows.len(), 496);
    let cfg = Config {
        groups: ["chain".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let req = Request {
            method: "GET".into(),
            path: format!("/{}/status/chain-ends", if v3 { "v3" } else { "v2" }),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&req, &cfg);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if let Ok((Operation::ChainEnds { .. }, strings)) = &planned {
            assert_eq!(
                if v3 {
                    json!({"int-as-string":strings})
                } else {
                    json!({})
                },
                row["logic_params"]
            );
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let result = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut r = super::dispatch(planned, result);
        r.stamp(&cfg, &req.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(r.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                req.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                r.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn original_recent_gas_wrapper_matches_both_versions_integer_modes_and_errors() {
    let f: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_recent_gas_schema.json"
    ))
    .unwrap();
    let inputs = f["inputs"].as_array().unwrap();
    let rows = f["schema"].as_array().unwrap();
    assert_eq!(inputs.len(), 152);
    assert_eq!(rows.len(), 2432);
    let cfg = Config {
        groups: ["transaction".into()].into(),
        ..Default::default()
    };
    for row in rows {
        let input = &inputs[row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let req = Request {
            method: "GET".into(),
            path: format!("/{}/recent-gas-prices", if v3 { "v3" } else { "v2" }),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Headers::from([("origin".into(), "https://client.example".into())]),
        };
        let planned = plan(&req, &cfg);
        assert_eq!(
            usize::from(planned.is_ok()),
            row["logic_reads"].as_u64().unwrap() as usize,
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if let Ok((Operation::GasPrices { .. }, strings)) = &planned {
            assert_eq!(
                if v3 {
                    json!({"int-as-string":strings})
                } else {
                    json!({})
                },
                row["logic_params"]
            );
        }
        let code = input["code"].as_u64().unwrap() as u16;
        let result = if code == 200 {
            Ok(input["body"].clone())
        } else {
            let mut r = Response::json(code, input["body"].clone());
            for (k, v) in input["headers"].as_object().unwrap() {
                r.headers.insert(k.clone(), v.as_str().unwrap().into());
            }
            Err(r)
        };
        let mut r = super::dispatch(planned, result);
        r.stamp(&cfg, &req.headers, Some(99));
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(r.status),
            expected["code"].as_u64().unwrap(),
            "{} {} {}",
            row["id"],
            row["module"],
            req.query
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap(),
                expected["body"],
                "{} {} {}",
                row["id"],
                row["module"],
                req.query
            );
        }
        for name in ["access-control-allow-origin", "x-ae-height", "retry-after"] {
            assert_eq!(
                r.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str()
            );
        }
    }
}

#[test]
fn operator_peer_count_is_v3_internal_without_debug_gate_and_keeps_preflight_order() {
    use crate::http::{Target, internal};
    for target in [
        Target::Internal,
        Target::External,
        Target::Rosetta,
        Target::RosettaOffline,
    ] {
        for group in ["internal", "node-operator", "debug", "node_info"] {
            for version in ["v2", "v3"] {
                let config = Config {
                    target,
                    groups: [group.into()].into(),
                    ..Default::default()
                };
                let request = Request {
                    method: "GET".into(),
                    path: format!("/{version}/node/operator/peers/count"),
                    query: "int-as-string=true".into(),
                    headers: Default::default(),
                };
                let result = plan_checked(&request, &config, || {
                    panic!("peer count must not call debug authorization")
                });
                if target == Target::Internal
                    && ["internal", "node-operator"].contains(&group)
                    && version == "v3"
                {
                    assert!(matches!(
                        result,
                        Ok((
                            Operation::Internal {
                                operation: internal::Operation::PeerCount,
                                v3: true
                            },
                            true
                        ))
                    ));
                } else {
                    assert_eq!(result.err().unwrap().status, 404);
                }
            }
        }
    }
    let config = Config {
        target: Target::Internal,
        groups: ["node-operator".into()].into(),
        ..Default::default()
    };
    for (method, accept, query, status) in [
        ("POST", "text/html", "int-as-string=bad", 405),
        ("GET", "text/html", "int-as-string=bad", 406),
        ("GET", "application/json", "int-as-string=bad", 500),
        ("GET", "application/json", "bad=%xx", 400),
    ] {
        let request = Request {
            method: method.into(),
            path: "/v3/node/operator/peers/count".into(),
            query: query.into(),
            headers: [("accept".into(), accept.into())].into(),
        };
        assert_eq!(
            plan_checked(&request, &config, || panic!("debug gate"))
                .err()
                .unwrap()
                .status,
            status
        );
    }
}

#[path = "tests/pool_check.rs"]
mod pool_check;

#[test]
fn rosetta_posts_preserve_original_routing_and_skip_debug_and_query_checks() {
    use crate::http::{Target, rosetta};
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_routing_groups.json"
    ))
    .unwrap();
    for row in fixture["rows"].as_array().unwrap() {
        let target = match row["target"].as_str().unwrap() {
            "rosetta" => Target::Rosetta,
            "rosetta_offline" => Target::RosettaOffline,
            _ => continue,
        };
        let config = Config {
            target,
            groups: row["groups"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().into())
                .collect(),
            ..Default::default()
        };
        for operation in rosetta::Operation::ALL {
            let expected = row["paths"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v[0] == operation.path() && v[1] == "aehttp_api_handler");
            let mut request = Request {
                method: "POST".into(),
                path: operation.path().into(),
                query: "%zz&int-as-string=true&int-as-string=invalid".into(),
                headers: [("content-type".into(), "application/json".into())].into(),
            };
            let result = plan_checked(&request, &config, || {
                panic!("Rosetta never checks internal debug permission")
            });
            assert_eq!(result.is_ok(), expected, "{row} {operation:?}");
            if !expected {
                assert_eq!(result.unwrap_err().status, 404);
                continue;
            }
            assert_eq!(result.unwrap(), (Operation::Rosetta(operation), false));
            request.method = "GET".into();
            let response = plan(&request, &config).unwrap_err();
            assert_eq!(response.status, 405);
            assert_eq!(response.headers["allow"], "POST");
            request.method = "POST".into();
            request
                .headers
                .insert("content-type".into(), "text/plain".into());
            assert_eq!(plan(&request, &config).unwrap_err().status, 415);
            request.headers.insert("accept".into(), "text/plain".into());
            assert_eq!(plan(&request, &config).unwrap_err().status, 406);
        }
    }
}

#[test]
fn native_parameter_errors_match_original_handler_bytes() {
    let mut config = Config::default();
    config.groups.insert("external".into());
    let pad = "0".repeat(4096);
    let large = "9".repeat(4100);
    for version in ["v2", "v3"] {
        let validation = |suffix: &str, query: &str| {
            let request = Request {
                method: "GET".into(),
                path: format!("/{version}/{suffix}"),
                query: query.into(),
                headers: Headers::new(),
            };
            plan(&request, &config).unwrap_err()
        };
        let check = |suffix: &str, query: &str, expected: &str| {
            let response = validation(suffix, query);
            assert_eq!(response.status, 400, "{version} {suffix}");
            assert_eq!(response.body, expected.as_bytes(), "{version} {suffix}");
        };
        let nonce = "accounts/bad/next-nonce";
        check(
            nonce,
            "strategy=bad",
            r#"{"info":{"error":"not_in_enum","data":"bad"},"reason":"validation_error","parameter":"strategy"}"#,
        );
        check(
            nonce,
            "strategy=%E2%80%A8",
            r#"{"info":{"error":"not_in_enum","data":"\u2028"},"reason":"validation_error","parameter":"strategy"}"#,
        );
        check(
            "micro-blocks/hash/bad/transactions/index/-1",
            "",
            r#"{"info":{"error":"not_in_range","data":-1},"reason":"validation_error","parameter":"index"}"#,
        );
        check(
            "micro-blocks/hash/bad/transactions/index/abc",
            "",
            r#"{"info":{"error":"wrong_type","data":"abc"},"reason":"validation_error","parameter":"index"}"#,
        );
        for prefix in ["key-blocks", "generations"] {
            let path = format!("{prefix}/height/-1");
            if version == "v2" {
                check(
                    &path,
                    "",
                    r#"{"info":{"error":"not_in_range","data":-1},"reason":"validation_error","parameter":"height"}"#,
                );
            } else {
                let error = validation(&path, "");
                assert_eq!(error.status, 500);
                assert!(error.body.is_empty());
            }
        }
        let page = "oracles/ok_11111111111111111111111111111118qjnEr/queries";
        check(
            page,
            "type=OpEN",
            r#"{"info":{"error":"not_in_enum","data":"OpEN"},"reason":"validation_error","parameter":"type"}"#,
        );
        check(
            page,
            "limit=+1",
            r#"{"info":{"error":"wrong_type","data":" 1"},"reason":"validation_error","parameter":"limit"}"#,
        );
        check(
            page,
            &format!("limit={pad}1001&type=OpEN"),
            r#"{"info":{"error":"not_in_range","data":1001},"reason":"validation_error","parameter":"limit"}"#,
        );
        check(
            page,
            &format!("limit=-{pad}0"),
            r#"{"info":{"error":"not_in_range","data":0},"reason":"validation_error","parameter":"limit"}"#,
        );
        check(
            page,
            &format!("limit=-{pad}1"),
            r#"{"info":{"error":"not_in_range","data":-1},"reason":"validation_error","parameter":"limit"}"#,
        );
        check(page, &format!("limit={pad}Z"), &r#"{"info":{"error":"wrong_type","data":"PADZ"},"reason":"validation_error","parameter":"limit"}"#.replace("PAD", &pad));
        check(page, &format!("limit={large}"), &r#"{"info":{"error":"not_in_range","data":NUMBER},"reason":"validation_error","parameter":"limit"}"#.replace("NUMBER", &large));
    }
}

#[test]
fn cowboy_parameter_height_stream_errors_have_no_application_headers() {
    let mut config = Config::default();
    config.groups.insert("external".into());
    for path in ["accounts/bad", "key-blocks", "generations"] {
        for raw in ["-1", "abc", "18446744073709552001", "%FF", "%2B123abc"] {
            let mut request = Request {
                method: "GET".into(),
                path: format!("/v3/{path}/height/{raw}"),
                query: String::new(),
                headers: Headers::new(),
            };
            let mut error = plan(&request, &config).unwrap_err();
            error.stamp(&config, &request.headers, Some(42));
            error.stamp_standard().unwrap();
            assert_eq!(
                status_line(error.status),
                "HTTP/1.1 500 Internal Server Error\r\n"
            );
            assert!(error.body.is_empty());
            assert!(error.headers.is_empty());
            request.path = format!("/v2/{path}/height/{raw}");
            let error = plan(&request, &config).unwrap_err();
            assert_eq!(error.status, 400);
            assert_eq!(error.headers["content-type"], "application/json");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&error.body).unwrap()["parameter"],
                "height"
            );
        }
    }
}

#[test]
fn cowboy_header_fields_count_distinct_names_in_arrival_order() {
    let config = Config::default();
    let parse = |count: usize, extra: &str| {
        let mut wire = "GET /v3/status HTTP/1.1\r\nHost: localhost\r\n".to_string();
        for n in 1..=count {
            wire.push_str(&format!("X-{n}: 1\r\n"));
        }
        wire.push_str(extra);
        wire.push_str("\r\n");
        parse_head(wire.as_bytes(), &config)
    };
    for total in [64, 65, 99, 100] {
        let head = parse(total - 1, "").unwrap().unwrap();
        assert_eq!(head.request.headers.len(), total);
    }
    let original = "Accept: text/plain\r\nACCEPT: application/json\r\n";
    // Host, 97 other names and Accept leave one slot. The second
    // Accept is folded before the final distinct field arrives.
    let head = parse(97, &format!("{original}X-Final: 1\r\n"))
        .unwrap()
        .unwrap();
    assert_eq!(head.request.headers.len(), 100);
    assert_eq!(
        head.request.headers["accept"],
        "text/plain, application/json"
    );
    assert!(matches!(parse(98, original), Err(431)));
    assert!(matches!(parse(99, original), Err(431)));
    // Once a hundred names have been seen Cowboy rejects the next
    // field before looking at its name, even if it would be a duplicate.
    assert!(matches!(parse(99, "X-99: 2\r\n"), Err(431)));
}

#[test]
fn cowboy_header_fields_keep_split_and_pipelined_heads_separate() {
    let fields = "Accept: text/plain\r\n".repeat(128);
    let wire = format!(
        "\r\nPOST /v3/transactions HTTP/1.1\r\nHost: localhost\r\n{fields}ACCEPT: application/json\r\nContent-Length: 4\r\n\r\n"
    );
    let mut config = Config::default();
    config.header_bytes = wire.len();
    for end in [1, 1100, 2200, wire.len() - 2, wire.len() - 1] {
        assert!(
            parse_head(&wire.as_bytes()[..end], &config)
                .unwrap()
                .is_none()
        );
    }
    let packed = format!("{wire}bodyGET /v3/status HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let head = parse_head(packed.as_bytes(), &config).unwrap().unwrap();
    assert_eq!(head.end, wire.len());
    assert_eq!(head.next, Some(wire.len() + 4));
    assert_eq!(
        head.request.headers["accept"],
        format!("{}application/json", "text/plain, ".repeat(128))
    );
    let mut pipeline = Pipeline::default();
    pipeline
        .parse_buffer(packed.as_bytes(), &config, 2)
        .unwrap();
    assert_eq!(pipeline.ready.len(), 2);
    assert_eq!(pipeline.ready[1].request.path, "/v3/status");
    assert_eq!(pipeline.ready[1].request.headers.len(), 1);
    config.header_bytes -= 1;
    assert!(matches!(parse_head(packed.as_bytes(), &config), Err(431)));
}
