use super::*;
use crate::test_socket as socket;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[tokio::test]
async fn timed_out_and_disconnected_mutations_retain_work_and_capacity_until_completion() {
    for (outcome, mutates) in [
        ("transaction", true),
        ("peer command", true),
        ("status", false),
        ("fork analysis", false),
        ("console filter change", true),
    ] {
        for disconnected in [false, true] {
            let (server, mut client) = UnixStream::pair().unwrap();
            let (send, wait) = tokio::sync::oneshot::channel();
            let calls = Arc::new(AtomicUsize::new(0));
            let completed = calls.clone();
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let credit = permits.clone().acquire_owned().await.unwrap();
            let task = tokio::spawn(async move {
                let _credit = credit;
                respond(
                    server,
                    async move {
                        wait.await.unwrap();
                        completed.fetch_add(1, Ordering::SeqCst);
                        admission::pushed()
                    },
                    Duration::from_millis(5),
                    mutates,
                    outcome,
                    RESPONSE_BYTES,
                )
                .await;
            });
            if disconnected {
                drop(client);
                tokio::time::sleep(Duration::from_millis(20)).await;
            } else {
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(2), client.read_u8())
                        .await
                        .unwrap()
                        .unwrap(),
                    1
                );
                assert_eq!(
                    read_frame(&mut client, RESPONSE_BYTES).await.unwrap(),
                    if mutates {
                        format!("Admin request timed out; {outcome} outcome is unknown\n")
                    } else {
                        "Admin request timed out\n".into()
                    }
                    .as_bytes()
                );
                drop(client);
            }
            assert!(!task.is_finished());
            assert_eq!(permits.available_permits(), 0);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            send.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(permits.available_permits(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn checkpoint_export_receives_large_frames_without_raising_the_status_limit() {
    let directory = socket::Directory::new();
    let path = directory.path();
    let listener = UnixListener::bind(&path).unwrap();
    let output = path.with_file_name("keys.json");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_frame(&mut socket, FRAME_BYTES).await.unwrap();
        let args = serde_json::from_slice::<Vec<String>>(&request).unwrap();
        assert_eq!(
            args,
            [
                "create_whitelist",
                "-start",
                "0",
                "-n",
                "35000",
                "-step",
                "1"
            ]
        );
        let hash = ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash, &[255; 32]);
        let rows: std::collections::BTreeMap<_, _> = (1..=35_000).map(|h| (h, &hash)).collect();
        let text = serde_json::to_string_pretty(&rows).unwrap();
        assert!(text.len() > RESPONSE_BYTES);
        let digest = ae_crypto::blake2b_256(text.as_bytes());
        respond(
            socket,
            async { Response::ok(text) },
            IO_TIMEOUT,
            false,
            "block whitelist",
            whitelist::MAX_RESPONSE_BYTES,
        )
        .await;
        let (mut socket, _) = listener.accept().await.unwrap();
        read_frame(&mut socket, FRAME_BYTES).await.unwrap();
        socket.write_u8(0).await.unwrap();
        socket.write_u32((RESPONSE_BYTES + 1) as u32).await.unwrap();
        digest
    });
    let args = whitelist::Export::parse([
        "--socket".into(),
        path.clone().into_os_string(),
        "-n".into(),
        "35000".into(),
        "-start".into(),
        "0".into(),
        "-o".into(),
        output.clone().into_os_string(),
    ])
    .unwrap();
    assert_eq!(args.write().await.unwrap(), output);
    let status =
        Arguments::parse(["--socket".into(), path.into_os_string(), "status".into()]).unwrap();
    assert_eq!(
        execute(status).await.unwrap_err().to_string(),
        "admin frame too large"
    );
    assert_eq!(
        ae_crypto::blake2b_256(&std::fs::read(output).unwrap()),
        server.await.unwrap()
    );
}

#[tokio::test]
async fn console_client_reports_lost_response_without_repeating_the_change() {
    let directory = socket::Directory::new();
    let path = directory.path();
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_frame(&mut socket, FRAME_BYTES).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Vec<String>>(&request).unwrap(),
            ["logging", "console", "!=info"]
        );
        drop(socket);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
    });
    let args = Arguments::parse(
        [OsString::from("--socket"), path.into_os_string()]
            .into_iter()
            .chain(["logging", "console", "!=info"].map(OsString::from)),
    )
    .unwrap();
    let error = execute(args).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("console filter change outcome is unknown")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn client_never_retries_a_mutation_after_missing_or_invalid_acknowledgement() {
    for (args, outcome) in [
        (vec!["db_rollback", "-h", "0"], "rollback"),
        (vec!["tx_pool", "push", "TX"], "transaction"),
        (vec!["peers", "block", "ADDRESS"], "peer command"),
        (
            vec!["cli", "admin tx_pool set minimum_gas_price 1000000"],
            "transaction",
        ),
    ] {
        for malformed in [false, true] {
            let directory = socket::Directory::new();
            let path = directory.path();
            let listener = UnixListener::bind(&path).unwrap();
            let expected = args.clone();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_frame(&mut socket, FRAME_BYTES).await.unwrap();
                assert_eq!(
                    serde_json::from_slice::<Vec<String>>(&request).unwrap(),
                    expected
                );
                if malformed {
                    socket.write_u8(7).await.unwrap();
                }
                drop(socket);
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), listener.accept())
                        .await
                        .is_err()
                );
            });
            let arguments = Arguments::parse(
                ["--socket".into(), path.into_os_string()]
                    .into_iter()
                    .chain(args.iter().map(OsString::from)),
            )
            .unwrap();
            let error = execute(arguments).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("{outcome} outcome is unknown"))
            );
            server.await.unwrap();
        }
    }
}
