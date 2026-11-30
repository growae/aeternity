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
        process.event("ready");
        let result = command(&path, &["status"]);
        assert!(result.status.success(), "{result:?}");
        assert!(result.stderr.is_empty());
        let text = std::str::from_utf8(&result.stdout).unwrap();
        let fields = socket::status_fields(text);
        assert_eq!(fields["Top block height"], "0");
        assert_eq!(fields["Top block protocol"], "1 (roma)");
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
