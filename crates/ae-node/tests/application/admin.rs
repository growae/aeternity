use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};
#[path = "admin/configuration.rs"]
mod configuration;
#[path = "admin/forks.rs"]
mod forks;
#[path = "admin/gas_price.rs"]
mod gas_price;
#[path = "admin/mutations.rs"]
mod mutations;
#[path = "admin/peers.rs"]
mod peers;
#[path = "../common/admin_socket.rs"]
pub(super) mod socket;
#[path = "admin/split_check.rs"]
mod split_check;
#[path = "admin/status.rs"]
mod status;

fn command(path: &std::path::Path, arguments: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .args(["admin", "--socket"])
        .arg(path)
        .args(arguments)
        .output()
        .unwrap()
}
#[test]
fn foreground_admin_commands_use_local_socket_and_clean_up_on_both_signals() {
    let lab = Lab::new("on_demand", false);
    let directory = socket::Directory::new();
    let path = directory.path();
    for signal in [rustix::process::Signal::INT, rustix::process::Signal::TERM] {
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "admin");
        assert_eq!(process.event("ready")["admin"], path.to_str().unwrap());
        for (arguments, expected) in [
            (vec!["tx_pool", "size"], "0"),
            (vec!["tx_pool", "size", "--show", "visited"], "0"),
            (vec!["tx_pool", "miner_gas_price", "get"], "1000000000"),
            (vec!["cli", "show tx_pool size"], "All : 0\r\n"),
            (vec!["cli", "unknown"], "Command not understood"),
            (vec!["cli", "show forks depth 0"], "No forks found\r\n"),
        ] {
            let result = command(&path, &arguments);
            assert!(result.status.success(), "{:?}", result);
            assert_eq!(result.stdout, expected.as_bytes());
            assert!(result.stderr.is_empty());
        }
        let hash = ae_codec::api::encode(ae_codec::api::ApiType::TxHash, &[0; 32]);
        let result = command(&path, &["tx_pool", "inspect", &hash]);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert_eq!(result.stderr, b"Transaction not present in the tx-pool\n");
        let result = command(&path, &["tx_pool", "size", "--show", "invalid"]);
        assert_eq!(result.status.code(), Some(2));
        process.signal(signal);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
        assert!(!path.exists());
    }
    let result = command(&path, &["tx_pool", "size"]);
    assert_eq!(result.status.code(), Some(1));
}

#[test]
fn admin_socket_refuses_collisions_symlinks_and_shared_directories_before_database_open() {
    let lab = Lab::new("on_demand", false);
    let directory = socket::Directory::new();
    let path = directory.path();
    std::fs::write(&path, b"preserve").unwrap();
    for round in 0..3 {
        if round == 1 {
            std::fs::remove_file(&path).unwrap();
            symlink(lab.0.join("target"), &path).unwrap();
        }
        if round == 2 {
            std::fs::remove_file(&path).unwrap();
            std::fs::set_permissions(
                path.parent().unwrap(),
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "admin-invalid");
        process.wait(false);
        assert!(!lab.0.join("chain").exists());
        if round == 0 {
            assert_eq!(std::fs::read(&path).unwrap(), b"preserve");
        }
        if round == 1 {
            assert!(std::fs::symlink_metadata(&path).unwrap().is_symlink());
            assert!(!lab.0.join("target").exists());
        }
    }
}
