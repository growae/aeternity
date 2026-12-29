use super::*;

fn peer(path: &std::path::Path, args: &[&str], expected: &str) {
    let mut arguments = vec!["peers"];
    arguments.extend_from_slice(args);
    let result = command(path, &arguments);
    assert!(result.status.success(), "{result:?}");
    assert_eq!(result.stdout, expected.as_bytes());
    assert!(result.stderr.is_empty());
}
#[test]
fn peer_cli_round_trips_raw_blocks_and_restores_saved_peers_after_process_restart() {
    let lab = Lab::new("on_demand", true);
    let directory = socket::Directory::new();
    let path = directory.path();
    let key = ae_codec::api::encode(ae_codec::api::ApiType::PeerPubkey, &[7; 32]);
    let raw = format!("aenode://{key}@[::1]:65536");
    let saved_key = ae_codec::api::encode(ae_codec::api::ApiType::PeerPubkey, &[8; 32]);
    let saved = format!("aenode://{saved_key}@127.0.0.1:4321");
    for round in 0..2 {
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "admin-peers");
        process.event("ready");
        peer(&path, &["list", "blocked", "-c"], "0\n");
        peer(
            &path,
            &["list", "blocked", "-c", "--count=false", "-t+60001"],
            "\n",
        );
        peer(
            &path,
            &[
                "list",
                "connected",
                "-cct",
                "60001",
                "--show=all",
                "--show=inbound",
            ],
            "0\n",
        );
        peer(&path, &["list", "connected", "--show=inbound"], "\n");
        peer(&path, &["block", &raw], "Ok.\n");
        peer(
            &path,
            &["list", "blocked"],
            &format!("aenode://{key}@::1:65536\n"),
        );
        peer(&path, &["unblock", &key], "Ok.\n");
        if round == 0 {
            peer(&path, &["add", &saved, "--trusted=false"], "Ok.\n");
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let output = command(&path, &["peers", "list", "unverified", "-c"]);
            assert!(output.status.success());
            if output.stdout == b"1\n" {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        }
        peer(&path, &["list", "unverified"], &format!("{saved}\n"));
        let invalid = command(&path, &["peers", "remove", "pp_bad"]);
        assert_eq!(invalid.status.code(), Some(1));
        assert_eq!(invalid.stderr, b"Decode error, the peer_id is invalid\n");
        let zero = command(&path, &["peers", "block", &raw, "-t", "0"]);
        assert_eq!(zero.status.code(), Some(1));
        assert_eq!(zero.stderr, b"Admin request timed out before submission\n");
        if round == 1 {
            peer(&path, &["remove", &saved_key], "Ok.\n");
            peer(&path, &["list", "unverified", "--count"], "0\n");
        }
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
    }
}
