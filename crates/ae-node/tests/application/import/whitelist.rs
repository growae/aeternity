use super::*;
use crate::admin::socket;
use ae_node::configuration::auxiliary;
use std::fs;

fn export(socket: &Path, directory: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ae-node"))
        .env_clear()
        .current_dir(directory)
        .args(["create_whitelist", "--socket"])
        .arg(socket)
        .args(args)
        .output()
        .unwrap()
}

fn verify_case(case: &Value, socket: &Path, directory: &Path) {
    fs::create_dir(directory).unwrap();
    let args: Vec<_> = case["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap())
        .collect();
    let result = export(socket, directory, &args);
    match case["status"].as_str().unwrap() {
        "ok" => {
            assert!(
                result.status.success() && result.stderr.is_empty(),
                "{case}: {result:?}"
            );
            let stdout = String::from_utf8(result.stdout).unwrap();
            let name = stdout
                .strip_prefix("Writing to file: ")
                .unwrap()
                .strip_suffix('\n')
                .unwrap();
            if let Some(chosen) = case["file"].as_str() {
                assert_eq!(name, chosen);
            } else {
                let time = name
                    .strip_prefix("block_whitelist-")
                    .unwrap()
                    .strip_suffix(".json")
                    .unwrap();
                let parts: Vec<_> = time.split('-').map(|s| s.parse::<u64>().unwrap()).collect();
                assert_eq!(parts.len(), 3);
                assert!(parts[1] < 1_000_000 && parts[2] < 1_000_000);
            }
            let output = fs::read(directory.join(name)).unwrap();
            assert_eq!(
                output,
                format!("{}\n", case["json"].as_str().unwrap()).as_bytes()
            );
            auxiliary::parse_whitelist(&output, Default::default()).unwrap();
            assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
            return;
        }
        "start_value_too_low" => {
            assert_eq!(result.status.code(), Some(1));
            assert_eq!(result.stderr, b"Start height too low\n");
        }
        "help_needed" | "invalid_arg" | "unknown_arguments" => {
            assert_eq!(result.status.code(), Some(1));
            assert!(result.stderr.is_empty());
            assert!(
                String::from_utf8(result.stdout)
                    .unwrap()
                    .contains("Usage: ae-node create_whitelist --socket PATH")
            );
            assert_eq!(fs::read_dir(directory).unwrap().count(), 0);
            return;
        }
        other => panic!("unexpected reference outcome {other}"),
    }
    assert!(result.stdout.is_empty());
    assert_eq!(fs::read_dir(directory).unwrap().count(), 0);
}

#[test]
fn create_whitelist_matches_erlang_at_key_micro_and_genesis_tips() {
    let data: Value =
        serde_json::from_str(include_str!("../../fixtures/native_peer_recovery.json")).unwrap();
    let mut checked = 0;
    for tip in ["key", "micro", "genesis"] {
        let lab = if tip == "genesis" {
            Lab::new("on_demand", true)
        } else {
            let lab = native_archive(&data, tip);
            let mut importing = Process::spawn(&lab, import_command(&lab), "whitelist-import");
            assert_eq!(importing.event("import_started")["blocks"], 0);
            let complete = terminal(&importing);
            assert_eq!(complete["event"], "import_complete");
            assert_eq!(complete["blocks"], if tip == "key" { 6 } else { 5 });
            importing.wait(true);
            lab
        };
        let directory = socket::Directory::new();
        let path = directory.path();
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut node = Process::spawn(&lab, cmd, "whitelist-node");
        assert_eq!(node.event("ready")["admin"], path.to_str().unwrap());
        for case in EXPORTS["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["tip"] == tip)
        {
            let name = case["name"].as_str().unwrap();
            verify_case(case, &path, &lab.0.join(name));
            checked += 1;
        }
        if tip == "key" {
            let huge = "9".repeat(80);
            let repeated = export(
                &path,
                &lab.0,
                &["-o", "", "-start", "0", "-n", &huge, "-o", "final.json"],
            );
            assert!(repeated.status.success(), "{repeated:?}");
            assert_eq!(
                fs::read(lab.0.join("final.json")).unwrap(),
                fs::read(lab.0.join("all/all.json")).unwrap()
            );
            let before = lab.0.join("preserve.json");
            fs::write(&before, "preserve").unwrap();
            let failed = export(&path, &lab.0, &["-start", "4", "-o", "preserve.json"]);
            assert!(!failed.status.success());
            assert_eq!(fs::read(&before).unwrap(), b"preserve");
            let failed = export(&path, &lab.0, &["-start", "0", "-o", "absent/out.json"]);
            assert_eq!(failed.status.code(), Some(1));
            assert!(!lab.0.join("absent").exists());
        }
        stop(&mut node);
        assert!(!path.exists());
        if tip == "key" {
            // Feed the exported checkpoints back through ordinary configuration.
            let mut config = lab.config();
            config["sync"]["whitelist_file"] = json!("all/all.json");
            lab.write("node.json", &config);
            let mut restarted = Process::spawn(&lab, lab.command(), "whitelist-reopened");
            let listeners = addresses(&restarted.event("ready"));
            assert_eq!(
                get(listeners[0], "/v3/key-blocks/current/height")["height"],
                4
            );
            shutdown(&mut restarted, &listeners);
            let opened = open(&lab);
            let view = opened.configured().chain().database().view().unwrap();
            let parsed = auxiliary::parse_whitelist(
                &fs::read(lab.0.join("all/all.json")).unwrap(),
                Default::default(),
            )
            .unwrap();
            let checkpoints = parsed.checkpoints();
            assert_eq!(checkpoints.len(), 4);
            assert_eq!(opened.configured().checkpoints(), checkpoints);
            for (height, key) in checkpoints {
                assert_eq!(view.canonical_key(height).unwrap(), Some(key));
            }
        }
    }
    assert_eq!(checked, 28);
}
