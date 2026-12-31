// Historical account and transaction-info reads after the GA fork histories
// have reopened at key 381 and closed all reward windows at key 382.
use super::*;
use ae_node::http;

type Response = (u16, J);

fn internal_error() -> Response {
    (500, json!({"reason": "Internal server error"}))
}

fn account(step: &J, role: &str, id: &str) -> Response {
    let state = &step[role];
    let mut body = json!({
        "id": id,
        "kind": "basic",
        "payable": true,
        "nonce": state["nonce"],
        "balance": number(&state["balance"]).to_u64().unwrap(),
    });
    if role == "owner" && !step["authorization"].is_null() {
        let contract = &step["authorization"]["contract"];
        match contract["abi_version"].as_u64().unwrap() {
            1 => {
                body["kind"] = json!("generalized");
                body["auth_fun"] = json!("authorize");
                body["contract_id"] = step["calls"][0]["public"]["contract_id"].clone();
            }
            // This particular FATE1 fixture has an empty symbol table.
            // aec_accounts:serialize_for_client requires a named function.
            3 => return internal_error(),
            _ => panic!("unexpected authorization ABI"),
        }
    }
    (200, body)
}

fn transaction_info(step: &J) -> Response {
    let call = &step["calls"][0]["public"];
    match step["label"].as_str().unwrap() {
        "fund" => (400, json!({"reason": "Tx has no info"})),
        "attach" => (200, json!({"call_info": call})),
        // The original dispatcher chooses aect_call by the outer paying_for
        // type even when the nested lookup returned an aega_call.
        "sponsored_iris" | "sponsored_ceres" => internal_error(),
        "lima" | "iris" | "before_ceres" | "ceres" | "inner_failure" | "resumed" => {
            // Both successful and failed inner spends expose only the type.
            (
                200,
                json!({"ga_info": {
                    "caller_id": call["caller_id"],
                    "height": call["height"],
                    "gas_price": call["gas_price"],
                    "gas_used": call["gas_used"],
                    "return_type": call["return_type"],
                    "return_value": call["return_value"],
                    "inner_object": {"tx_info": "spend_tx"},
                }}),
            )
        }
        label => panic!("unexpected history step {label}"),
    }
}

fn expected(rows: &[J], data: &J) -> Vec<(String, Response)> {
    let steps = data["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 10);
    let mut cases = Vec::new();
    for role in ["owner", "sponsor"] {
        let id = api::encode(ApiType::AccountPubkey, &bytes(&data[role]));
        let path = format!("accounts/{id}");
        // The key block at height 192 predates both funding microblocks.
        cases.push((
            format!("{path}/height/192"),
            (404, json!({"reason":"Account not found"})),
        ));
        for step in steps {
            let hash = api::encode(ApiType::MicroBlockHash, &bytes(&step["hash"]));
            cases.push((format!("{path}/hash/{hash}"), account(step, role, &id)));
        }
        // Historical height resolves the key, before its own microblocks.
        for (height, prior) in [(193, 2), (197, 5), (199, 7), (200, 8), (201, 8), (202, 9)] {
            cases.push((
                format!("{path}/height/{height}"),
                account(&steps[prior], role, &id),
            ));
        }
        cases.push((path.clone(), account(&steps[9], role, &id)));
        // Next nonce does not need the authorization function name.
        let nonce = if role == "owner" { 0 } else { 3 };
        cases.push((
            format!("{path}/next-nonce"),
            (200, json!({"next_nonce": nonce})),
        ));
    }
    for step in steps {
        let row = rows.iter().find(|r| r["hash"] == step["hash"]).unwrap();
        let observation = &row["transaction_observations"][0];
        let id = api::encode(ApiType::TxHash, &bytes(&observation["transaction_hash"]));
        cases.push((format!("transactions/{id}/info"), transaction_info(step)));
    }
    assert_eq!(cases.len(), 48);
    cases
}

pub(super) async fn check(running: &mut node::Running, rows: &[J], data: &J) -> http::Handle {
    check_cases(running, &expected(rows, data)).await
}

pub(super) async fn check_cases(
    running: &mut node::Running,
    cases: &[(String, Response)],
) -> http::Handle {
    let mut http = within(running.listen_http(http::Config {
        listen: ([127, 0, 0, 1], 0).into(),
        groups: ["account".into(), "transaction".into()].into(),
        timeout: Duration::from_secs(5),
        ..Default::default()
    }))
    .await
    .unwrap();
    for version in ["v2", "v3"] {
        for (suffix, expected) in cases {
            let path = format!("/{version}/{suffix}");
            let actual = http_get::get(&http, &path).await;
            assert_eq!(&actual, expected, "{path}");
        }
    }
    let count = u64::try_from(cases.len() * 2).unwrap();
    within(async {
        while http.status().completed < count {
            let state = http.status();
            assert!(state.running && state.failure.is_none(), "{state:?}");
            http.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(http.status().accepted, count);
    http
}

pub(super) fn joined(http: http::Handle) {
    let state = http.status();
    assert!(
        state.joined && !state.running && state.failure.is_none(),
        "{state:?}"
    );
    assert_eq!((state.active, state.cancelled), (0, 0));
    assert_eq!(state.completed, state.accepted);
}
