use super::*;

#[test]
fn status_cli_has_native_rows_and_error_exit_streams_in_normal_and_development_modes() {
    for normal in [true, false] {
        let lab = Lab::new("on_demand", normal);
        let directory = socket::Directory::new();
        let path = directory.path();
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "status");
        let ready = process.event("ready");
        if !normal {
            let address = addresses(&ready)[0];
            let deadline = Instant::now() + Duration::from_secs(15);
            // Readiness permits HTTP before the emitter's first command is
            // complete. Header-only reads fit beside its import reservation;
            // full-block reads would compete for the same bounded budget.
            loop {
                let (code, top) = request(
                    address,
                    "GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                );
                assert_eq!(code, 200, "{top}");
                if top["height"] == 1 {
                    break;
                }
                assert_eq!(top["height"], 0, "unexpected Development production");
                assert!(Instant::now() < deadline, "initial Development key: {top}");
                thread::sleep(Duration::from_millis(5));
            }
            loop {
                let (code, key) = request(
                    address,
                    "GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                );
                // A committed key can become visible just before its owned
                // import receipt releases the budget. Honor only the native
                // overload disposition and its three-second retry interval.
                if code == 503 && key == serde_json::json!({"reason":"Temporary overload"}) {
                    assert!(
                        Instant::now() + Duration::from_secs(3) < deadline,
                        "initial Development admission did not release its budget: {key}"
                    );
                    thread::sleep(Duration::from_secs(3));
                    continue;
                }
                assert_eq!(code, 200, "{key}");
                assert_eq!(key["height"], 1);
                assert_eq!(key["version"], 6);
                // Direct emit_kb commits an unsealed candidate. The native
                // client serializer omits nonce and pow when key_seal=no_value.
                assert!(key.get("nonce").is_none(), "{key}");
                assert!(key.get("pow").is_none(), "{key}");
                break;
            }
        }
        let result = command(&path, &["status"]);
        assert!(result.status.success(), "{result:?}");
        assert!(result.stderr.is_empty());
        let text = std::str::from_utf8(&result.stdout).unwrap();
        let fields = socket::status_fields(text);
        assert_eq!(fields["Top block height"], if normal { "0" } else { "1" });
        assert_eq!(
            fields["Top block protocol"],
            if normal { "1 (roma)" } else { "6 (ceres)" }
        );
        assert_eq!(fields["Difficulty"], "1338");
        assert_eq!(fields["Peer count"], "0");
        assert_eq!(fields["Network id"], "ae_application_tests");
        assert_eq!(fields["Sync progress"], "100.0");
        let result = command(&path, &["status", "-t", "0"]);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stderr.is_empty());
        assert_eq!(result.stdout, b"Admin request timed out\n");
        assert_eq!(command(&path, &["status", "--bad"]).status.code(), Some(2));
        process.signal(rustix::process::Signal::TERM);
        process.event("stopped");
        process.wait(true);
        let result = command(&path, &["status"]);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stderr.is_empty());
        assert_eq!(result.stdout, b"Node is not running!\n");
    }
}
