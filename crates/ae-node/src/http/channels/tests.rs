use super::*;
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_http_channels.json"
    ))
    .unwrap()
}
fn state(row: &Value, key: [u8; 32]) -> Result<Channel, Error> {
    match row["input"]["scenario"].as_str().unwrap() {
        "no_state" | "no_top" => return Err(Error::NoStateTrees),
        "storage_error" => {
            return Err(Error::Backend(ae_chain::repository::Error::Backend(
                "injected".into(),
            )));
        }
        _ => (),
    }
    let entry = row["channels"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| hex::decode(p[0].as_str().unwrap()).unwrap() == key)
        .ok_or(Error::NotPresent)?;
    Channel::deserialize(key, &hex::decode(entry[1].as_str().unwrap()).unwrap()).map_err(Into::into)
}
#[test]
fn original_channel_dispatcher_matches_all_historical_fields_and_failure_precedence() {
    let f = fixture();
    let rows = f["dispatcher"].as_array().unwrap();
    assert_eq!(rows.len(), 328);
    for row in rows {
        let op = Operation {
            key: hex::decode(row["params_hex"]["pubkey"].as_str().unwrap()).unwrap(),
        };
        let r = match row["input"]["scenario"].as_str().unwrap() {
            "overload" => Response::unavailable(true),
            "unstable" => Response::unavailable(false),
            _ => op
                .decode()
                .and_then(|key| state(row, key).map_err(failure))
                .and_then(body)
                .map(|v| Response::json(200, v))
                .unwrap_or_else(|r| r),
        };
        assert_eq!(
            u64::from(r.status),
            row["code"].as_u64().unwrap(),
            "{}",
            row["input"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&r.body).unwrap(),
            row["body"],
            "{}",
            row["input"]
        );
        assert_eq!(
            r.headers.get("retry-after").map(String::as_str),
            row["headers"]["retry-after"].as_str()
        );
    }
}
fn channel() -> Channel {
    let f = fixture();
    let row = &f["dispatcher"][0];
    state(
        row,
        Operation {
            key: row["params"]["pubkey"]
                .as_str()
                .unwrap()
                .as_bytes()
                .to_vec(),
        }
        .decode()
        .unwrap(),
    )
    .unwrap()
}
#[test]
fn channel_response_bounds_aggregate_integer_work_delegate_count_and_state_encoding() {
    let mut c = channel();
    c.channel_amount = ae_types::Unsigned::from_field_bytes(&vec![255; 6000]).unwrap();
    assert!(body(c.clone()).is_ok());
    c.round = c.channel_amount.clone();
    assert_eq!(body(c).unwrap_err().status, 503);
    let mut c = channel();
    c.state_hash = vec![0; JSON_BYTES / 2];
    assert_eq!(body(c).unwrap_err().status, 503);
    let mut c = channel();
    c.delegates = Delegates::Separate {
        initiator: vec![ae_types::Id::new(ae_types::IdTag::Account, [1; 32]); 2048],
        responder: vec![ae_types::Id::new(ae_types::IdTag::Contract, [2; 32]); 2049],
    };
    assert_eq!(body(c).unwrap_err().status, 503);
    let mut c = channel();
    c.delegates = Delegates::Shared(vec![]);
    assert_eq!(body(c).unwrap_err().status, 500);
    assert_eq!(failure(Error::ResourceLimit).status, 503);
}
#[test]
fn channel_routes_limit_identifiers_and_require_channel_or_external_groups() {
    for group in ["channel", "external"] {
        let cfg = Config {
            groups: [group.into()].into(),
            ..Default::default()
        };
        for v in ["v2", "v3"] {
            assert!(response::route(&format!("/{v}/channels/bad"), &cfg).is_some());
        }
    }
    let cfg = Config {
        groups: ["name_service".into()].into(),
        ..Default::default()
    };
    assert!(response::route("/v3/channels/bad", &cfg).is_none());
    assert_eq!(
        Operation {
            key: vec![b'a'; 4097]
        }
        .decode()
        .unwrap_err()
        .status,
        503
    );
    for n in [0, 1, 31, 33, 64] {
        assert_eq!(
            Operation {
                key: api::encode(ApiType::Channel, &vec![1; n]).into_bytes()
            }
            .decode()
            .unwrap_err()
            .status,
            400
        );
    }
}

fn assert_roma_channel_view(cfg: &Config, address: &str, key: [u8; 32], snapshot: &Value) {
    let stored = if snapshot.is_null() {
        None
    } else {
        let raw = hex::decode(snapshot["raw"].as_str().unwrap()).unwrap();
        let channel = Channel::deserialize(key, &raw).unwrap();
        assert_eq!(channel.serialize().unwrap(), raw);
        Some(channel)
    };
    for (version, query, want_strings) in [
        ("v2", "", false),
        ("v3", "", false),
        ("v3", "int-as-string=false", false),
        ("v3", "int-as-string=true", true),
    ] {
        let path = format!("/{version}/channels/{address}");
        let Some((version_flag, response::Operation::Channels { operation, v3 })) =
            response::route(&path, cfg)
        else {
            panic!("channel route failed for {path}");
        };
        assert_eq!(version_flag, version == "v3");
        assert_eq!(v3, version_flag);
        assert_eq!(operation.decode().unwrap(), key);
        let strings = v3 && super::super::transport::strings(query).unwrap();
        assert_eq!(strings, want_strings);
        let reply = render(
            &operation,
            stored.clone().ok_or(Error::NotPresent),
            v3,
            strings,
        );
        let actual: Value = serde_json::from_slice(&reply.body).unwrap();
        if stored.is_none() {
            assert_eq!(reply.status, 404);
            assert_eq!(
                actual,
                json!({"reason": "Channel not found", "error_code": "not_found"})
            );
            continue;
        }
        assert_eq!(reply.status, 200, "{path}?{query}: {actual}");
        let mut expected = snapshot["client"].clone();
        if want_strings {
            for field in [
                "channel_amount",
                "channel_reserve",
                "initiator_amount",
                "responder_amount",
                "round",
                "solo_round",
                "lock_period",
                "locked_until",
            ] {
                expected[field] = Value::String(expected[field].as_u64().unwrap().to_string());
            }
        }
        assert_eq!(actual, expected, "{path}?{query}");
    }
}

#[test]
fn roma_channel_transitions_match_original_client_views() {
    let raw = include_bytes!("../../../tests/fixtures/roma_channel_clients.json");
    assert_eq!(
        hex::encode(ae_crypto::sha256(raw).0),
        "843835cc20e3cc6736835d1f672a322378ffcaa20eb93696975701d021feb994"
    );
    let cases: Vec<Value> = serde_json::from_slice(raw).unwrap();
    let cfg = Config {
        groups: ["channel".into()].into(),
        ..Default::default()
    };
    let histories = [
        [
            (14256, "create", Some((1, 0))),
            (14693, "close_solo", Some((150, 14703))),
            (14693, "slash", Some((200, 14703))),
            (14704, "settle", None),
        ],
        [
            (14258, "withdraw", Some((5, 0))),
            (14258, "deposit", Some((6, 0))),
            (14258, "snapshot_solo", Some((10, 0))),
            (14280, "close_solo", Some((150, 14283))),
        ],
    ];
    assert_eq!(cases.len(), histories.len());
    assert_ne!(cases[0]["key"], cases[1]["key"]);
    for (case, history) in cases.iter().zip(histories) {
        let address = case["channel"].as_str().unwrap();
        let key: [u8; 32] = hex::decode(case["key"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let changes = case["changes"].as_array().unwrap();
        assert_eq!(changes.len(), history.len());
        let mut previous = &case["initial"];
        assert_eq!(previous.is_null(), history[0].1 == "create");
        assert_roma_channel_view(&cfg, address, key, previous);
        for (change, (height, event, expected)) in changes.iter().zip(history) {
            assert_eq!(change["height"], height);
            assert_eq!(change["event"], event);
            let next = &change["state"];
            assert_ne!(previous, next);
            match expected {
                Some((round, lock)) => {
                    assert_eq!(next["client"]["round"], round);
                    assert_eq!(next["client"]["locked_until"], lock);
                }
                None => assert!(next.is_null()),
            }
            assert_roma_channel_view(&cfg, address, key, next);
            previous = next;
        }
    }
}
