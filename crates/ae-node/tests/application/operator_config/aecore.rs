use super::*;
use ae_node::configuration::application_input::Snapshot;
use ae_types::Unsigned;

const KEY: &str = "name_claim_bid_timeout";
const EXE: &str = env!("CARGO_BIN_EXE_ae-node");

fn lab() -> Lab {
    let lab = persistence_lab();
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    lab.write("node.json", &config);
    std::fs::write(
        lab.0.join("first.config"),
        "[{aecore,[{name_claim_bid_timeout,41}]}].",
    )
    .unwrap();
    lab
}

fn environment(lab: &Lab) -> BTreeMap<OsString, OsString> {
    BTreeMap::from([("HOME".into(), lab.0.as_os_str().into())])
}

fn arguments_for(lab: &Lab, tail: &[&str]) -> Arguments {
    let command = lab.command();
    let args = command
        .get_args()
        .map(ToOwned::to_owned)
        .chain(["--release-home", "."].map(OsString::from))
        .chain(tail.iter().copied().map(OsString::from));
    let Command::Run(arguments) = Command::parse(args).unwrap() else {
        panic!("expected runtime command")
    };
    *arguments
}

fn capture(lab: &Lab, args: &Arguments) -> Snapshot {
    args.capture_operator(&lab.0, &environment(lab), Path::new(EXE))
        .unwrap()
}

#[test]
fn repeated_groups_and_partial_pairs_match_otp_with_and_without_a_file() {
    let lab = lab();
    let env = environment(&lab);
    // OTP prepends each group, then merges it against the ordered file
    // values. A repeated key already present in a file changes the winner.
    for (tail, expected) in [
        (vec!["-aecore"], None),
        (vec!["-aecore", "-config", "first"], Some(41)),
        (vec!["-config", "first", "-aecore", KEY], Some(41)),
        (
            vec!["-config", "first", "-aecore", KEY, "17", "dangling"],
            Some(17),
        ),
        (vec!["-config", "first", "-aecore", KEY, "0", "{"], Some(0)),
        (
            vec![
                "-config", "first", "-aecore", KEY, "17", "-aecore", "-aecore", KEY, "0",
            ],
            Some(0),
        ),
        (vec!["-aecore", KEY, "17", "-aecore", KEY, "0"], Some(17)),
        (
            vec![
                "-config", "first", "-aecore", KEY, "17", "-aecore", KEY, "0",
            ],
            Some(0),
        ),
        (vec!["-aecore", KEY, "17", KEY, "0"], Some(0)),
        (
            vec!["-config", "first", "-aecore", KEY, "17", KEY, "0"],
            Some(17),
        ),
        (
            vec![
                "-aecore", KEY, "17", "-config", "first", "-aecore", "dangling",
            ],
            Some(17),
        ),
        (vec!["-config", "first", "-aecore", KEY, "undefined"], None),
    ] {
        let args = arguments_for(&lab, &tail);
        let plan = args.stage(&lab.0, &env, Path::new(EXE)).unwrap();
        assert_eq!(
            plan.execution().name_claim_bid_timeout().cloned(),
            expected.map(Unsigned::from),
            "{tail:?}"
        );
    }
    std::fs::write(lab.0.join("first.config"), "[{aecore,[{b,0},{a,0}]}].").unwrap();
    let args = arguments_for(
        &lab,
        &[
            "-config", "first", "-aecore", "a", "1", "b", "1", "a", "2", "b", "2",
        ],
    );
    let snap = capture(&lab, &args);
    let raw = snap.environment().unwrap();
    assert_eq!(raw.get("aecore", "a"), Some(&Term::Integer(2.into())));
    assert_eq!(raw.get("aecore", "b"), Some(&Term::Integer(1.into())));
    assert!(!lab.0.join("chain").exists());
}

#[test]
fn arguments_precede_file_projection_and_setup_reuses_the_snapshot_on_reload() {
    let lab = lab();
    let env = environment(&lab);
    let file = lab.0.join("first.config");
    // The unprojectable filename must be replaced before projection.
    std::fs::write(&file, "[{aecore,[{config,23},{auction_blocks,17}]}].").unwrap();
    let args = arguments_for(
        &lab,
        &[
            "-aecore",
            KEY,
            r#"{'$value',"$env(auction_blocks)"}"#,
            "-config",
            "first",
            "-aecore",
            "config",
            r#""other.json""#,
        ],
    );
    let snapshot = capture(&lab, &args);
    assert_eq!(snapshot.application_config(), Some(Path::new("other.json")));
    assert!(!snapshot.retained_only().contains(&("aecore", KEY)));
    assert!(
        snapshot
            .retained_only()
            .contains(&("aecore", "auction_blocks"))
    );
    let stage = || {
        args.clone()
            .stage_with_operator(&lab.0, &env, Path::new(EXE), &snapshot)
            .unwrap()
    };
    let first = stage();
    assert_eq!(first.execution().name_claim_bid_timeout(), Some(&17.into()));
    std::fs::write(&file, "[{aecore,[{auction_blocks,0}]}].").unwrap();
    assert_eq!(
        stage().execution().fingerprint(),
        first.execution().fingerprint()
    );
    let next = args.clone().stage(&lab.0, &env, Path::new(EXE)).unwrap();
    assert_eq!(next.execution().name_claim_bid_timeout(), Some(&0.into()));
    assert_ne!(
        next.execution().fingerprint(),
        first.execution().fingerprint()
    );
    let mut config = lab.config();
    config["mining"][KEY] = json!(0);
    lab.write("node.json", &config);
    assert_eq!(
        stage().execution().fingerprint(),
        next.execution().fingerprint()
    );
    assert!(!lab.0.join("chain").exists());
}

#[test]
fn malformed_terms_and_excess_groups_fail_without_opening_storage() {
    use std::os::unix::ffi::OsStringExt;
    let lab = lab();
    let env = environment(&lab);
    for pair in [[KEY, "{"], [KEY, "17."], [KEY, ""], ["17", "0"]] {
        let args = arguments_for(&lab, &["-aecore", pair[0], pair[1]]);
        assert!(
            args.capture_operator(&lab.0, &env, Path::new(EXE)).is_err(),
            "{pair:?}"
        );
    }
    let args = arguments_for(&lab, &["-aecore", KEY, "17.0"]);
    assert!(args.stage(&lab.0, &env, Path::new(EXE)).is_err());
    let parse = |extra: Vec<OsString>| {
        Command::parse(
            ["--execution-profile", "profile.json"]
                .map(OsString::from)
                .into_iter()
                .chain(extra),
        )
    };
    assert!(
        parse(vec![
            "-aecore".into(),
            KEY.into(),
            OsString::from_vec(vec![255])
        ])
        .is_err()
    );
    assert!(parse(vec!["-aecore".into(); 64]).is_ok());
    assert!(parse(vec!["-aecore".into(); 65]).is_err());
    for option in ["-jobs", "-aehttp", "--unknown", "--database"] {
        assert!(parse(["-aecore", KEY, "17", option].map(OsString::from).to_vec()).is_err());
    }
    assert!(!lab.0.join("chain").exists());
}

#[test]
fn release_wrappers_forward_interleaved_groups_to_the_same_snapshot() {
    use ae_codec::api::{self, ApiType};
    let lab = lab();
    let hash = api::encode(ApiType::KeyBlockHash, &[17; 32]);
    for (prefix, suffix) in [
        (vec!["foreground"], vec![]),
        (vec!["import"], vec!["--archive", "archive"]),
        (vec!["repair-state"], vec!["--block-hash", hash.as_str()]),
        (
            vec!["daemon", "--control-socket", "control"],
            vec!["--daemon-log", "daemon.log"],
        ),
        (
            vec![
                "start",
                "--control-socket",
                "control",
                "--supervise",
                "true",
            ],
            vec!["--daemon-log", "daemon.log"],
        ),
        (
            vec!["supervise", "--control-socket", "control"],
            vec!["--watchdog-timeout", "1000"],
        ),
    ] {
        let argv = prefix
            .into_iter()
            .chain(["-aecore", KEY, r#"{'$value',"$env(auction_blocks)"}"#])
            .chain(suffix)
            .chain([
                "-config",
                "first",
                "--execution-profile",
                "profile.json",
                "-aecore",
                "auction_blocks",
                "17",
            ])
            .map(OsString::from);
        let runtime = match Command::parse(argv).unwrap() {
            Command::Run(a) => *a,
            Command::Import(a) => a.arguments,
            Command::Repair(a) => a.arguments,
            Command::Daemon(a) => *a.runtime,
            Command::Supervise(a) => *a.runtime,
            other => panic!("unexpected {other:?}"),
        };
        let snapshot = capture(&lab, &runtime);
        let mut context = ae_node::configuration::resolution::Context::new(
            ae_node::configuration::resolution::Directories {
                home: lab.0.display().to_string(),
                data: "data".into(),
                log: "log".into(),
            },
        )
        .unwrap();
        snapshot.apply(&mut context).unwrap();
        assert_eq!(context.application("aecore", KEY).unwrap(), Some(json!(17)));
    }
}

#[test]
fn foreground_reports_both_argument_over_file_auction_timeouts() {
    use super::super::{
        admin::socket::Directory,
        reload::{control, ready},
    };
    for (file, word, expected) in [
        (
            r#"[{aecore,[{auction_blocks,17},{name_claim_bid_timeout,{'$value',"$env(auction_blocks)"}}]}]."#,
            "0",
            0,
        ),
        ("[{aecore,[{name_claim_bid_timeout,0}]}].", "17", 17),
    ] {
        let lab = lab();
        std::fs::write(lab.0.join("auction.config"), file).unwrap();
        let directory = Directory::new();
        let socket = directory.path();
        let mut command = lab.command();
        command
            .args([
                "-config",
                "auction",
                "-aecore",
                KEY,
                word,
                "--control-socket",
            ])
            .arg(&socket);
        let mut process = Process::spawn(&lab, command, "auction-argument");
        let address = addresses(&ready(&process))[0];
        assert!(address.ip().is_loopback());
        assert_timeout(address, expected);
        assert_eq!(control(&socket, "stop")["ok"], true);
        assert_eq!(process.event("stopped")["joined"], true);
        process.wait(true);
    }
}

fn assert_timeout(address: std::net::SocketAddr, expected: u64) {
    let (status, body) = request(
        address,
        "GET /v3/protocol-parameters HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(status, 200, "{body}");
    let ceres = body["protocols"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["version"] == 6)
        .unwrap();
    let table = ceres["name_auction_timeouts"].as_array().unwrap();
    assert_eq!(table.len(), 12);
    for (i, row) in table.iter().enumerate() {
        assert_eq!(row["length"], i + 1);
        assert_eq!(row["bid_timeout"], expected);
        assert_eq!(row["bid_extension"], 240);
    }
}

#[test]
fn supervised_reboot_reapplies_both_aecore_groups_to_the_new_child() {
    use super::super::{
        admin::socket::Directory,
        reload::control,
        supervision::{self, Supervised},
    };

    let lab = lab();
    let mut config = lab.config();
    config.as_object_mut().unwrap().remove("fork_management");
    config["system"]["dev_mode"] = json!(true);
    lab.write("node.json", &config);
    let directory = Directory::new();
    let path = directory.path();
    let mut command = supervision::command(&lab, &path);
    command.args([
        "-aecore",
        "network_id",
        r#"<<"ae_group_reboot">>"#,
        "-config",
        "first",
        "-aecore",
        KEY,
        "17",
    ]);
    let mut supervisor = Supervised::new(&lab, command);
    let mut previous_child = None;
    for action in ["reboot", "stop"] {
        let (child, ready) = supervisor.ready();
        assert_ne!(previous_child, Some(child));
        previous_child = Some(child);
        assert_eq!(ready["family"], "OnDemand");
        let address = addresses(&ready)[0];
        assert!(address.ip().is_loopback());
        let (code, status) = request(
            address,
            "GET /v3/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        assert_eq!(code, 200);
        assert_eq!(status["network_id"], "ae_group_reboot");
        assert_timeout(address, 17);
        assert_eq!(control(&path, action)["ok"], true);
    }
    supervisor.process.wait(true);
    assert!(!path.exists());
}

#[test]
fn supervised_reboot_refolds_repeated_keys_after_operator_file_changes() {
    use super::super::{
        admin::socket::Directory,
        reload::control,
        supervision::{self, Supervised},
    };
    let lab = lab();
    let directory = Directory::new();
    let path = directory.path();
    let mut command = supervision::command(&lab, &path);
    command.args([
        "-config", "first", "-aecore", KEY, "17", "-aecore", KEY, "0",
    ]);
    let mut supervisor = Supervised::new(&lab, command);

    // OTP chooses the second group when the key is present in the file.
    // The running child must keep that value until it is replaced.
    let (old_pid, old_ready) = supervisor.ready();
    let address = addresses(&old_ready)[0];
    assert!(address.ip().is_loopback());
    assert_timeout(address, 0);
    std::fs::write(lab.0.join("first.config"), "[].").unwrap();
    assert_timeout(address, 0);

    // On a fresh read the same groups now supply a previously absent key.
    assert_eq!(control(&path, "reboot")["ok"], true);
    let (new_pid, new_ready) = supervisor.ready();
    assert_ne!(old_pid, new_pid);
    let address = addresses(&new_ready)[0];
    assert!(address.ip().is_loopback());
    assert_timeout(address, 17);
    assert_eq!(control(&path, "stop")["ok"], true);
    supervisor.process.wait(true);
    assert!(!path.exists());
}
