use super::*;
use ae_node::http::{Config, DryRunConfig, Handle, Target};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub(super) fn attach(input: &mut J, digest: &str) {
    let text = include_str!("../fixtures/ga_create_rosetta.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(text.as_bytes()).0),
        "0c4ea9017e167ae864e5f382f32b4dee908800babfc06442ad541099dd1edc9b"
    );
    let observed: J = serde_json::from_str(text).unwrap();
    assert_eq!(observed["schema"], 1);
    assert_eq!(observed["base_digest"], digest);
    let profiles = observed["fate_profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2);
    assert_ne!(profiles[0], profiles[1]);
    for profile in profiles {
        assert!(!input["fate_profiles"].as_array().unwrap().contains(profile));
    }
    input["fate_profiles"] = observed["fate_profiles"].clone();
    input["rosetta"] = observed["generations"].clone();
}

async fn post(server: &Handle, path: &str, expected: &J) {
    assert_eq!(expected["queue"], "http_read");
    assert_eq!(expected["headers"], json!([]));
    assert_eq!(expected["status"], 200);
    let body = expected["request"].to_string();
    let mut socket = TcpStream::connect(server.status().address).await.unwrap();
    socket.write_all(format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    let mut data = Vec::new();
    socket.take(1 << 20).read_to_end(&mut data).await.unwrap();
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut fields);
    let end = response.parse(&data).unwrap().unwrap();
    assert_eq!(
        expected["status"],
        response.code.unwrap(),
        "{path} {body}: {}",
        String::from_utf8_lossy(&data[end..])
    );
    assert!(
        response
            .headers
            .iter()
            .any(|h| h.name.eq_ignore_ascii_case("x-ae-height") && h.value == b"568")
    );
    let actual: J = serde_json::from_slice(&data[end..]).unwrap();
    assert_eq!(actual, expected["body"], "{path} {body}");
}

async fn generations(server: &mut Handle, fixture: &J) {
    let groups = fixture["rosetta"].as_array().unwrap();
    assert_eq!(groups.len(), 3);
    let ga = &fixture["ga_create"];
    for (i, group) in groups.iter().enumerate() {
        let height = 383 + 2 * i;
        let key = &ga["blocks"][4 * i];
        assert_eq!(key["height"], height);
        assert_eq!(group["height"], height);
        assert_eq!(group["key_hash"], key["hash"]);
        assert_eq!(group["closing_hash"], ga["closing"][i]);
        let identifier = json!({"index":height,"hash":api::encode(ApiType::KeyBlockHash,hash(&key["hash"]).as_ref())});
        let request = json!({"network_identifier":{"blockchain":"aeternity","network":"ae_rust_minerva"},"block_identifier":identifier});
        let block = &group["block"];
        assert_eq!(block["operation"], "block");
        assert_eq!(block["request"], request);
        let expected = &block["body"]["block"];
        assert_eq!(expected["block_identifier"], identifier);
        let entries = expected["transactions"].as_array().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(
            entries[0]["transaction_identifier"]["hash"],
            api::encode(ApiType::TxHash, &[])
        );
        assert_eq!(entries[0]["operations"][0]["type"], "Chain.reward");
        within(post(server, "/block", block)).await;
        let transactions = group["transactions"].as_array().unwrap();
        assert_eq!(transactions.len(), 2);
        for (j, entry) in transactions.iter().enumerate() {
            let step = &ga["steps"][2 * i + j];
            assert_eq!(entry["operation"], "blockTransaction");
            let mut selected = request.clone();
            selected["transaction_identifier"] = json!({"hash":api::encode(ApiType::TxHash,hash(&step["transaction_hash"]).as_ref())});
            assert_eq!(entry["request"], selected);
            assert_eq!(entry["body"]["transaction"], entries[1 + j]);
            within(post(server, "/block/transaction", entry)).await;
        }
        let stage = &ga["stages"][3 * i + 3];
        assert_eq!(stage["hash"], group["closing_hash"]);
        for role in ["owner", "sponsor"] {
            let balance = &group[role];
            assert_eq!(balance["operation"], "accountBalance");
            let mut selected = request.clone();
            selected["account_identifier"] = json!({"address":api::encode(ApiType::AccountPubkey,hash(&stage[role]["public"]).as_ref())});
            assert_eq!(balance["request"], selected);
            assert_eq!(balance["body"]["block_identifier"], identifier);
            assert_eq!(
                balance["body"]["balances"][0]["value"],
                stage[role]["balance"]
            );
            within(post(server, "/account/balance", balance)).await;
        }
    }
    within(async {
        while server.status().completed < 15 {
            let state = server.status();
            assert!(state.running && state.failure.is_none(), "{state:?}");
            server.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(server.status().accepted, 15);
}

pub(super) async fn compare(lab: &Lab, specification: &Specification, fixture: &J) {
    let (open, settings) = prepared(lab, Protocol::Ceres, specification);
    let db = open.configured().chain().database().clone();
    let weak = Arc::downgrade(&db);
    let before = db.view().unwrap().status();
    let rows = fixture["ga_create"]["blocks"].as_array().unwrap();
    assert_eq!(before.tip, Some(hash(&rows.last().unwrap()["hash"])));
    let mut running = open.launch(settings, || Ok(Default::default())).unwrap();
    let mut handle = running.handle();
    let mut servers = Vec::new();
    let outcome = AssertUnwindSafe(async {
        ready(&mut handle).await;
        assert!(handle.connections().is_none());
        let listeners = [Target::Rosetta, Target::RosettaOffline]
            .into_iter()
            .map(|target| Config {
                listen: ([127, 0, 0, 1], 0).into(),
                target,
                groups: ["Block".into(), "Account".into()].into(),
                timeout: Duration::from_secs(12),
                ..Default::default()
            })
            .collect();
        let worker = DryRunConfig::new(
            env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
            std::env::temp_dir(),
        );
        servers = within(running.listen_http_group(listeners, Some(worker)))
            .await
            .unwrap();
        assert_eq!(servers.len(), 2);
        for server in &mut servers {
            generations(server, fixture).await;
            assert_eq!(db.view().unwrap().status(), before);
        }
        db.view().unwrap().verify_tip().unwrap();
        assert!(db.pool_view().unwrap().members(4).unwrap().is_empty());
        for row in &rows[..12] {
            verify(&db, row);
        }
    })
    .catch_unwind()
    .await;
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    if outcome.is_ok() {
        for server in &servers {
            let state = server.status();
            assert!(
                state.joined && !state.running && state.failure.is_none(),
                "{state:?}"
            );
            assert_eq!(
                (
                    state.active,
                    state.cancelled,
                    state.accepted,
                    state.completed
                ),
                (0, 0, 15, 15)
            );
        }
    }
    drop((servers, handle, exit, db));
    assert!(weak.upgrade().is_none());
    if let Err(reason) = outcome {
        std::panic::resume_unwind(reason)
    }
}
