use super::*;

#[test]
fn relocated_release_uses_matching_sibling_workers_without_path_lookup() {
    use ae_node::release::{self, Binary};
    let lab = Lab::new("on_demand", false);
    let bundle = lab.0.join("staged bundle/bin");
    std::fs::create_dir_all(&bundle).unwrap();
    for (binary, source) in [
        (Binary::Node, env!("CARGO_BIN_EXE_ae-node")),
        (Binary::Checker, env!("CARGO_BIN_EXE_ae-check-config")),
        (Binary::DryRun, env!("CARGO_BIN_EXE_ae-dry-run-worker")),
        (Binary::SchemaFetch, env!("CARGO_BIN_EXE_ae-schema-fetch")),
    ] {
        let target = bundle.join(binary.name());
        std::fs::copy(source, &target).unwrap();
        let result = Command::new(&target)
            .env_clear()
            .arg("--runtime-identity")
            .output()
            .unwrap();
        assert!(result.status.success() && result.stderr.is_empty());
        let identity = serde_json::from_slice::<Value>(&result.stdout).unwrap();
        assert_eq!(identity, release::identity(binary));
        assert_eq!(identity["dry_run_job"], "AED9");
        assert_eq!(identity["dry_run_reply"], "AER5");
        let revision = option_env!("AETERNITY_REVISION").unwrap_or("");
        assert_eq!(identity["revision"], revision);
        assert_eq!(
            ae_sync::peer::info::Metadata::current().revision,
            revision.as_bytes()
        );
    }
    let relocated = lab.0.join("relocated bundle");
    std::fs::rename(bundle.parent().unwrap(), &relocated).unwrap();
    let bin = relocated.join("bin");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let server = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut count = 0;
        while count < 2 {
            assert!(Instant::now() < deadline);
            match listener.accept() {
                Ok((mut socket, _)) => {
                    // Accepted sockets can inherit the listener's nonblocking
                    // mode on Darwin. This bounded fixture reads synchronously.
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(3)))
                        .unwrap();
                    let mut request = Vec::new();
                    let mut byte = [0];
                    while !request.ends_with(b"\r\n\r\n") {
                        assert!(request.len() < 8192);
                        socket.read_exact(&mut byte).unwrap();
                        request.push(byte[0]);
                    }
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .unwrap();
                    count += 1;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("{e}"),
            }
        }
    });
    lab.write(
        "schema.json",
        &json!({"$ref":format!("http://{address}/schema")}),
    );
    lab.write("input.json", &json!({}));
    for name in ["ae-check-config", "ae-node"] {
        let mut command = Command::new(bin.join(name));
        command.current_dir(&lab.0).env_clear();
        if name == "ae-node" {
            command.arg("check_config");
        }
        let result = command
            .args(["input.json", "schema.json"])
            .output()
            .unwrap();
        assert!(
            result.status.success() && result.stderr.is_empty(),
            "{result:?}"
        );
    }
    server.join().unwrap();
    assert!(!lab.0.join("chain").exists());
    let mut command = Command::new(bin.join("ae-node"));
    command
        .current_dir(&lab.0)
        .env_clear()
        .env("HOME", &lab.0)
        .args([
            "foreground",
            "--config",
            "node.json",
            "--execution-profile",
            "profile.json",
            "--database",
            "chain",
            "--resource-dir",
            "resources",
        ]);
    let mut process = Process::spawn(&lab, command, "relocated");
    let ready = process.event("ready");
    let addresses = addresses(&ready);
    let result = request(
        addresses[0],
        "POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"txs\":[]}",
    );
    assert_eq!(result, (200, json!({"results":[]})));
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
    for address in addresses {
        drop(TcpListener::bind(address).unwrap());
    }
}
