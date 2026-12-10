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
