use super::*;

#[test]
fn forks_cli_preserves_output_framing_and_reports_missing_selected_keys() {
    for normal in [true, false] {
        let lab = Lab::new("on_demand", normal);
        if !normal {
            let mut config = lab.config();
            config["system"]["dev_mode"] = json!(false);
            config["system"]["offline_mode"] = json!(true);
            config["mining"]["strictly_follow_top"] = json!(true);
            lab.write("node.json", &config);
        }
        let directory = socket::Directory::new();
        let path = directory.path();
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "forks");
        process.event("ready");
        let result = command(&path, &["forks"]);
        assert!(result.status.success(), "{result:?}");
        assert!(result.stderr.is_empty());
        assert_eq!(result.stdout, b"fork_check(0, 100)\nNo forks found\r\n");
        let result = command(&path, &["forks", "--top", "1", "--depth", "0"]);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert_eq!(
            result.stderr,
            b"Fork analysis requires a selected key block at height 1\n"
        );
        let result = command(&path, &["forks", "-t", "0"]);
        assert_eq!(result.status.code(), Some(1));
        assert_eq!(result.stderr, b"Admin request timed out\n");
        assert_eq!(
            command(&path, &["forks", "--top", "4294967296"])
                .status
                .code(),
            Some(2)
        );
        process.signal(rustix::process::Signal::TERM);
        process.event("stopped");
        process.wait(true);
    }
}
