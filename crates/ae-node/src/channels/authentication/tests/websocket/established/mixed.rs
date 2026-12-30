use super::*;

fn rows() -> Vec<J> {
    let fixture: J = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_channel_runtime_mixed_ga.json"
    ))
    .unwrap();
    fixture["cases"].as_array().unwrap().clone()
}

pub(super) fn row(initiator_abi: u64, responder_abi: u64) -> J {
    rows()
        .into_iter()
        .find(|r| r["initiator_abi"] == initiator_abi && r["responder_abi"] == responder_abi)
        .unwrap()
}

#[tokio::test]
async fn occupied_fresh_responder_port_returns_startup_error_without_ownership() {
    let row = row(1, 3);
    let channel = ae_state::channels::Channel::deserialize(
        bytes(&row["channel_key"]).try_into().unwrap(),
        &bytes(&row["channel"]),
    )
    .unwrap();
    let mut fixture = Fixture::from_row(&row, false).await;
    let address = listen_websocket(&mut fixture, Duration::from_secs(10)).await;

    // Keep a different listener on the exact wildcard address the channel
    // service uses. This forces the bind error without relying on scheduling.
    let occupied = TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, 0))
        .await
        .unwrap();
    let mut socket = connect_fresh(
        address,
        "responder",
        occupied.local_addr().unwrap().port(),
        (channel.initiator, channel.responder),
        false,
        [1000, 2000],
        ("plain", 1),
    )
    .await;
    assert_eq!(
        next(&mut socket).await,
        json!({
            "jsonrpc":"2.0","version":1,"channel_id":null,"id":null,
            "error":{"code":-32603,"message":"Internal error","request":{}}
        })
    );
    let Some(Ok(Message::Close(Some(frame)))) =
        timeout_at(deadline(), socket.next()).await.unwrap()
    else {
        panic!("expected a normal close after the startup error");
    };
    assert_eq!(
        frame.code,
        tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal
    );
    let parent = &fixture.node.handle;
    let status = parent.channels().unwrap();
    assert_eq!(status.admitted, 0);
    assert_eq!(status.listeners.owned_leases, 0);
    assert!(status.listeners.bindings.is_empty());
    assert!(
        parent
            .information
            .channel_registry
            .retained_residents()
            .unwrap()
            .is_empty()
    );
    drop(occupied);
    fixture.node.stop().await;
}

#[tokio::test]
async fn funded_mixed_ga_channels_match_native_proofs_and_restore_bidirectional_updates() {
    let rows = rows();
    assert_eq!(rows.len(), 4);
    for row in rows {
        assert_eq!(row["result"], json!({"kind":"ok","value":["atom","ok"]}));
        assert_eq!(row["checks"].as_array().unwrap().len(), 4);
        for check in row["checks"].as_array().unwrap() {
            assert_eq!(check["result"], row["result"]);
        }
        let raw = bytes(&row["signed"]);
        let native = Signed::decode(&raw).unwrap();
        assert_eq!(native.encode(), raw);
        assert_eq!(native.transaction().layers().len(), 2);
        let channel = ae_state::channels::Channel::deserialize(
            bytes(&row["channel_key"]).try_into().unwrap(),
            &bytes(&row["channel"]),
        )
        .unwrap();
        let mut accounts = Vec::new();
        for (layer, owner) in native
            .transaction()
            .layers()
            .iter()
            .zip(row["order"].as_array().unwrap())
        {
            let Wrapper::GaMeta(meta) = layer.wrapper() else {
                panic!("GA wrapper")
            };
            let (account, abi) = if owner == 1 {
                (channel.initiator, row["initiator_abi"].as_u64().unwrap())
            } else {
                assert_eq!(owner, 2);
                (channel.responder, row["responder_abi"].as_u64().unwrap())
            };
            assert_eq!(meta.account, account);
            assert_eq!(meta.abi_version, abi.into());
            accounts.push(account);
        }
        assert_ne!(accounts[0], accounts[1]);
        let mut world = Established::with_row(row, Duration::from_secs(10), false).await;
        assert_eq!(world.world.fixture.signed.encode(), raw);
        dual::cached(&mut world).await;
        world.stop().await;
    }
}
