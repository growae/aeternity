use super::*;

#[tokio::test]
async fn responder_timer_range_is_checked_when_the_fsm_arms_it() {
    let lab = Lab::new();
    let (mut running, _, _) = launch_mode(&lab, true).await;
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;

    // A positive timeout accepted by gen_statem but too wide for start_timer
    // ends the owner after fsm_up, without terminate/3 or its died report.
    for extra in [
        "&timeout_idle=1267650600228229401496703205376",
        "&timeout_awaiting_open=281474976710656",
    ] {
        let mut socket = connect(address, &query_string("responder", 0, extra)).await;
        assert_eq!(next(&mut socket).await["params"]["data"]["event"], "fsm_up");
        expect_close(&mut socket, 1000).await;
    }

    // Negative actions fail in gen_statem itself and still run terminate/3.
    let mut socket = connect(address, &query_string("responder", 0, "&timeout_idle=-1")).await;
    for event in ["fsm_up", "died"] {
        assert_eq!(next(&mut socket).await["params"]["data"]["event"], event);
    }
    expect_close(&mut socket, 1000).await;

    // A state-specific value overrides the idle alias. Unused timers must
    // survive option parsing, and a valid delay may exceed 32 bits.
    let mut socket = connect(
        address,
        &query_string(
            "responder",
            0,
            "&timeout_idle=281474976710656&timeout_awaiting_open=4294967296",
        ),
    )
    .await;
    assert_eq!(next(&mut socket).await["params"]["data"]["event"], "fsm_up");
    send(
        &mut socket,
        json!({"jsonrpc":"2.0","id":1,"method":"channels.system","params":{"action":"ping"}}),
    )
    .await;
    assert_eq!(next(&mut socket).await["result"]["tag"], "pong");
    socket.close(None).await.unwrap();
    let node = running.handle();
    assert!(running.shutdown().await.unwrap().status().joined);
    let status = node.channels().unwrap();
    assert_eq!(
        (status.admitted, status.websockets, status.jobs.active),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn original_listener_failure_envelope_and_invalid_port_silence_precede_cleanup_and_retry() {
    let rows: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_listener_start.json"
    )))
    .unwrap();
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let count = Arc::new(AtomicUsize::new(0));
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = occupied.local_addr().unwrap().port();
    for (name, requested) in [
        ("occupied", i64::from(port)),
        ("negative", -1),
        ("too_large", 65536),
    ] {
        let row = rows["live"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["case_name"] == name)
            .unwrap();
        let (address, task) = listener(
            node.clone(),
            settings.clone(),
            count.clone(),
            Default::default(),
        )
        .await;
        let query = query_string("responder", 0, "&timeout_idle=-1").replacen(
            "&port=0&",
            &format!("&port={requested}&"),
            1,
        );
        let mut socket = connect(address, &query).await;
        if !row["response"].is_null() {
            assert_eq!(next(&mut socket).await, row["response"]);
        }
        // The registered listener reports an occupied port as a JSON error.
        // Invalid listen ports have no JSON reply. All three end in a normal close.
        expect_close(&mut socket, 1000).await;
        let result = timeout_at(deadline(), task).await.unwrap().unwrap();
        let Err(ws::Error::Fresh(error)) = &result else {
            panic!("unexpected startup result {result:?}");
        };
        if name != "occupied" {
            assert!(matches!(
                error.as_ref(),
                StartError::Malformed("listen_port")
            ));
        }
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_eq!(settings.admission.admitted().unwrap(), 0);
        assert_eq!(manager.snapshot().unwrap().owned_leases, 0);
        assert!(manager.snapshot().unwrap().bindings.is_empty());
    }
    drop(occupied);
    let (address, task) = listener(
        node.clone(),
        settings.clone(),
        count.clone(),
        Default::default(),
    )
    .await;
    let mut socket = connect(
        address,
        &query_string("responder", port, "&keep_running=false"),
    )
    .await;
    assert_eq!(next(&mut socket).await["params"]["data"]["event"], "fsm_up");
    assert_eq!(settings.admission.admitted().unwrap(), 1);
    socket.close(None).await.unwrap();
    finish(task).await;
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    drop(TcpListener::bind(("127.0.0.1", port)).await.unwrap());
}
