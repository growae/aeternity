use super::*;

#[tokio::test]
async fn snapshot_and_assumed_depth_live_and_history_match_original_websocket_frames() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_depth_reports.json"
    )))
    .unwrap();
    assert_eq!(cases.len(), 16);
    let mut channel = [0; 32];
    channel[31] = 42;
    let mut snapshots = 0;
    for row in cases {
        let transaction = ae_types::Hash256(
            hex::decode(row["hash"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let (event, transaction_type, notice) = match row["watch"].as_str().unwrap() {
            "snapshot_solo" => {
                snapshots += 1;
                ("min_depth_achieved", "channel_snapshot_solo_tx", None)
            }
            "deposit" => (
                "minimum_depth_achieved",
                "channel_deposit_tx",
                Some("already_assumed".into()),
            ),
            _ => panic!("unexpected watch"),
        };
        let (mut session, mut receiver) = client::Session::new(Default::default(), None).unwrap();
        session.set_channel(channel).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let info = client::Payload::MinimumDepth {
            event: event.into(),
            transaction_type: transaction_type.into(),
            transaction,
        };
        assert!(
            session
                .report("info", info, notice, deadline)
                .await
                .unwrap()
        );
        let report = receiver.recv(deadline).await.unwrap().message;
        let id = api::encode(ApiType::Channel, &report.channel.unwrap());
        let live = jsonrpc::notify(&message(&report).unwrap().unwrap(), Some(&id));
        assert_eq!(live, row["live"], "{}", row["hash"]);

        let snapshot = session
            .history_snapshot(&client::HistoryQuery::default())
            .unwrap();
        let mut history: Value = serde_json::from_slice(&snapshot.json(4096).unwrap()).unwrap();
        // Each original capture has its own wall clock.
        assert!(
            history[0]
                .as_object_mut()
                .unwrap()
                .remove("time")
                .unwrap()
                .is_string()
        );
        assert_eq!(history, row["history"], "{}", row["hash"]);
    }
    assert_eq!(snapshots, 15);
}
