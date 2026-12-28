use super::super::super::Snapshot;
use super::*;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};

struct Lab(PathBuf);
impl Lab {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "ae-release-config-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn write(&self, path: &str, bytes: &[u8]) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}
impl Drop for Lab {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, directory: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().into(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

#[test]
fn original_release_selection_and_file_effects_match_eight_fixed_cases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/operator_config/release_preprocessing.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 8);
    for row in fixture["cases"].as_array().unwrap() {
        let lab = Lab::new();
        let input = &row["input"];
        for (path, hex) in input["files"].as_object().unwrap() {
            lab.write(path, &hex::decode(hex.as_str().unwrap()).unwrap());
        }
        for path in input["directories"].as_array().unwrap() {
            std::fs::create_dir_all(lab.0.join(path.as_str().unwrap())).unwrap();
        }
        let mut env = input["environment"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (OsString::from(k), OsString::from(v.as_str().unwrap())))
            .collect::<BTreeMap<_, _>>();
        if let Some(path) = input["explicit_config_path"].as_str() {
            env.insert("RELX_CONFIG_PATH".into(), lab.0.join(path).into_os_string());
        }
        if let Some(path) = input["output_directory"].as_str() {
            env.insert(
                "RELX_OUT_FILE_PATH".into(),
                lab.0.join(path).into_os_string(),
            );
        }
        // The recorded adapter used a fixed REL_DIR for its fixture.
        let selected = prepare(
            &lab.0,
            &lab.0.join("release"),
            Some(&lab.0.join("release/releases/fixture")),
            &env,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            selected,
            lab.0
                .join(row["output"]["selected_relative_path"].as_str().unwrap()),
            "{}",
            input["id"]
        );
        let expected = row["output"]["after"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| {
                (
                    PathBuf::from(value["relative_path"].as_str().unwrap()),
                    hex::decode(value["hex"].as_str().unwrap()).unwrap(),
                )
            })
            .collect();
        assert_eq!(files(&lab.0), expected, "{}", input["id"]);
    }
}

#[test]
fn root_source_only_respects_known_version_fallback_and_explicit_vm_bypass() {
    let lab = Lab::new();
    lab.write("release/sys.config.src", b"root source must not win\n");
    lab.write(
        "release/releases/known/sys.config",
        b"[{jobs,[{samplers,[]}]}].\n",
    );
    let env = BTreeMap::new();
    assert_eq!(
        prepare(
            &lab.0,
            &lab.0.join("release"),
            Some(&lab.0.join("release/releases/known")),
            &env
        )
        .unwrap(),
        Some(lab.0.join("release/releases/known/sys.config"))
    );
    assert!(!lab.0.join("release/sys.config").exists());
    assert!(matches!(
        prepare(&lab.0, &lab.0.join("release"), None, &env),
        Err(Error::Unsupported("native release version directory"))
    ));
    // A real base file makes add_path choose the root, then .src takes priority.
    lab.write("release/sys.config", b"old\n");
    assert_eq!(
        prepare(
            &lab.0,
            &lab.0.join("release"),
            Some(&lab.0.join("release/releases/known")),
            &env
        )
        .unwrap(),
        Some(lab.0.join("release/sys.config"))
    );
    assert_eq!(
        std::fs::read(lab.0.join("release/sys.config")).unwrap(),
        b"root source must not win\n"
    );
    lab.write("vm.config", b"[{jobs,[{samplers,[]}]}].\n");
    let before = files(&lab.0);
    let snapshot = Snapshot::capture(
        &[PathBuf::from("vm.config")],
        &lab.0,
        &lab.0.join("release"),
        &env,
    )
    .unwrap();
    assert!(
        snapshot
            .environment()
            .unwrap()
            .get("jobs", "samplers")
            .is_some()
    );
    assert_eq!(files(&lab.0), before);
}

#[test]
fn literal_expansion_limits_and_unsupported_templates_precede_file_writes() {
    let env = BTreeMap::from([(OsString::from("VALUE"), OsString::from("one&two"))]);
    assert_eq!(
        substitute(
            b"${VALUE} ${MISSING:-plain} ${MISSING}\nlast",
            Path::new("release"),
            &env
        )
        .unwrap(),
        b"one&two plain \nlast\n"
    );
    assert_eq!(
        substitute(b"prefix ${unfinished", Path::new("release"), &env).unwrap(),
        b"prefix ${unfinished\n"
    );
    assert_eq!(substitute(b"", Path::new("release"), &env).unwrap(), b"");
    let lab = Lab::new();
    let mut env = BTreeMap::from([(
        OsString::from("RELX_REPLACE_OS_VARS"),
        OsString::from("false"),
    )]);
    for template in [b"${MISSING:-a+b}".as_slice(), b"${A[B]}", b"${VALUE}"] {
        lab.write("sys.config", template);
        env.insert("VALUE".into(), r"one\&two".into());
        let before = files(&lab.0);
        assert!(matches!(
            prepare(&lab.0, &lab.0, None, &env),
            Err(Error::Unsupported(_))
        ));
        assert_eq!(files(&lab.0), before);
        assert!(!lab.0.join("sys.config.orig").exists());
    }
    // The native awk output-name helper operates on the full path as lines.
    // This profile refuses a newline in either input or output directory.
    lab.write("line\n/sys.config", b"[].");
    lab.write("plain/sys.config", b"[].");
    std::fs::create_dir(lab.0.join("output\n")).unwrap();
    for (input, output) in [
        ("line\n/sys.config", None),
        ("plain/sys.config", Some("output\n")),
    ] {
        let mut paths = BTreeMap::from([
            (
                OsString::from("RELX_CONFIG_PATH"),
                lab.0.join(input).into_os_string(),
            ),
            (OsString::from("RELX_REPLACE_OS_VARS"), OsString::from("1")),
        ]);
        if let Some(output) = output {
            paths.insert(
                "RELX_OUT_FILE_PATH".into(),
                lab.0.join(output).into_os_string(),
            );
        }
        let before = files(&lab.0);
        assert!(matches!(
            prepare(&lab.0, &lab.0, None, &paths),
            Err(Error::Unsupported("line-oriented release path"))
        ));
        assert_eq!(files(&lab.0), before);
    }
    let mut out = vec![0; MAX_BYTES];
    assert_eq!(append(&mut out, b"x"), Err(Error::Limit));
    assert_eq!(out.len(), MAX_BYTES);
}

#[test]
fn generation_capture_preprocesses_once_and_retains_the_typed_snapshot() {
    let lab = Lab::new();
    lab.write("sys.config", b"old contents\n");
    lab.write(
        "sys.config.src",
        b"[{jobs,[{samplers,[]},{sample_interval,${PERIOD:-12000}}]}].",
    );
    let mut env = BTreeMap::from([(OsString::from("PERIOD"), OsString::from("13000"))]);
    let first = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(
        first.environment().unwrap().get("jobs", "sample_interval"),
        Some(&super::super::super::Term::Integer(13000.into()))
    );
    assert_eq!(
        std::fs::read(lab.0.join("sys.config")).unwrap(),
        b"[{jobs,[{samplers,[]},{sample_interval,13000}]}].\n"
    );
    env.insert("PERIOD".into(), "14000".into());
    lab.write(
        "sys.config.src",
        b"[{jobs,[{samplers,[]},{sample_interval,${PERIOD}}]}].",
    );
    let retained = first.clone();
    assert_eq!(
        retained.environment().unwrap().applications(),
        first.environment().unwrap().applications()
    );
    assert_eq!(
        std::fs::read(lab.0.join("sys.config")).unwrap(),
        b"[{jobs,[{samplers,[]},{sample_interval,13000}]}].\n"
    );
    let second = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(
        second.environment().unwrap().get("jobs", "sample_interval"),
        Some(&super::super::super::Term::Integer(14000.into()))
    );
    assert_eq!(
        first.environment().unwrap().get("jobs", "sample_interval"),
        Some(&super::super::super::Term::Integer(13000.into()))
    );
}

#[test]
fn versioned_release_config_includes_merge_before_projection_and_arguments() {
    use super::super::super::{AecoreArguments, Term};
    let lab = Lab::new();
    let release = lab.0.join("release");
    let active = format!("release/releases/{}", env!("CARGO_PKG_VERSION"));
    lab.write("release/sys.config.src", b"orphan root source\n");
    lab.write(
        "release/releases/inactive/sys.config",
        b"stale installed version\n",
    );
    lab.write("period.config", b"cwd must not win\n");
    lab.write(
        &format!("{active}/period.config"),
        br#"[{jobs,[{sample_interval,4900},{samplers,[]}]}]."#,
    );
    lab.write(
        &format!("{active}/sys.config"),
        br#"["period",{aecore,[{config,"selected.json"}]}]."#,
    );
    let env = BTreeMap::from([(OsString::from("RELEASE_VSN"), OsString::from("inactive"))]);
    let first = Snapshot::capture(&[], &lab.0, &release, &env).unwrap();
    assert_eq!(
        first.environment().unwrap().get("jobs", "sample_interval"),
        Some(&Term::Integer(4900.into()))
    );
    assert_eq!(first.application_config(), Some(Path::new("selected.json")));
    let mut args = AecoreArguments::default();
    args.push(&["config".into(), r#""command.json""#.into()])
        .unwrap();
    let second = Snapshot::capture_with_aecore(&[], &lab.0, &release, &env, &args).unwrap();
    assert_eq!(second.application_config(), Some(Path::new("command.json")));
    assert_eq!(first.application_config(), Some(Path::new("selected.json")));
    assert!(!release.join("sys.config").exists());

    lab.write("release/sys.config", b"root exists\n");
    lab.write(
        "release/sys.config.src",
        br#"[{aecore,[{config,"root.json"}]}]."#,
    );
    lab.write(
        "explicit.config",
        br#"[{aecore,[{config,"explicit.json"}]}]."#,
    );
    let mut configured = env.clone();
    configured.insert(
        "RELX_CONFIG_PATH".into(),
        lab.0.join("explicit.config").into_os_string(),
    );
    let explicit = Snapshot::capture(&[], &lab.0, &release, &configured).unwrap();
    assert_eq!(
        explicit.application_config(),
        Some(Path::new("explicit.json"))
    );
    assert_eq!(
        std::fs::read(release.join("sys.config")).unwrap(),
        b"root exists\n"
    );
    let root = Snapshot::capture(&[], &lab.0, &release, &env).unwrap();
    assert_eq!(root.application_config(), Some(Path::new("root.json")));
    assert_eq!(env.get(OsStr::new("RELEASE_VSN")).unwrap(), "inactive");
}

#[test]
fn release_preprocessing_and_vm_lookup_use_distinct_directories() {
    use super::super::super::Term;
    let lab = Lab::new();
    let release = lab.0.join("node");
    let env = BTreeMap::from([
        (
            OsString::from("RELX_CONFIG_PATH"),
            OsString::from("conf/sys.config"),
        ),
        (
            OsString::from("RELX_OUT_FILE_PATH"),
            OsString::from("generated files"),
        ),
    ]);
    let source = b"[{jobs,[{sample_interval,${PERIOD:-7300}}]}].";
    lab.write("conf/sys.config.src", source);
    lab.write("node/conf/sys.config.src", b"wrong source");
    std::fs::create_dir(lab.0.join("generated files")).unwrap();
    lab.write(
        "node/generated files/sys.config",
        b"[{jobs,[{sample_interval,7902}]}].",
    );
    let period = |snapshot: &Snapshot| {
        snapshot
            .environment()
            .unwrap()
            .get("jobs", "sample_interval")
            .cloned()
            .unwrap()
    };
    let snapshot = Snapshot::capture(&[], &lab.0, &release, &env).unwrap();
    assert_eq!(period(&snapshot), Term::Integer(7902.into()));
    assert_eq!(
        std::fs::read(lab.0.join("generated files/sys.config")).unwrap(),
        b"[{jobs,[{sample_interval,7300}]}].\n"
    );
    assert_eq!(
        std::fs::read(lab.0.join("conf/sys.config.src")).unwrap(),
        source
    );
    assert!(!lab.0.join("conf/sys.config").exists());
    let mut redirect = env.clone();
    redirect.insert(
        "RELX_OUT_FILE_PATH".into(),
        lab.0.join("generated files").into_os_string(),
    );
    assert_eq!(
        period(&Snapshot::capture(&[], &lab.0, &release, &redirect).unwrap()),
        Term::Integer(7300.into())
    );
    let mut original = env.clone();
    original.remove(OsStr::new("RELX_OUT_FILE_PATH"));
    assert!(matches!(
        Snapshot::capture(&[], &lab.0, &release, &original),
        Err(Error::Io(std::io::ErrorKind::NotFound))
    ));
    assert!(lab.0.join("conf/sys.config").exists());
    assert_eq!(period(&snapshot), Term::Integer(7902.into()));
}

#[test]
fn release_includes_fall_back_to_the_vm_root_and_explicit_files_keep_caller_paths() {
    let lab = Lab::new();
    let release = lab.0.join("node");
    let active = format!("node/releases/{}", env!("CARGO_PKG_VERSION"));
    lab.write(&format!("{active}/sys.config"), br#"["settings"]."#);
    lab.write(
        "node/settings.config",
        br#"[{aecore,[{config,"release.yaml"}]}]."#,
    );
    lab.write(
        "settings.config",
        br#"[{aecore,[{config,"caller.yaml"}]}]."#,
    );
    lab.write("conf/sys.config", br#"["settings"]."#);
    let env = BTreeMap::new();
    let snapshot = Snapshot::capture(&[], &lab.0, &release, &env).unwrap();
    assert_eq!(
        snapshot.application_config(),
        Some(Path::new("release.yaml"))
    );
    let explicit = Snapshot::capture(&["conf/sys.config".into()], &lab.0, &release, &env).unwrap();
    assert_eq!(
        explicit.application_config(),
        Some(Path::new("caller.yaml"))
    );
    lab.write(
        &format!("{active}/settings.config"),
        br#"[{aecore,[{config,"sibling.yaml"}]}]."#,
    );
    let snapshot = Snapshot::capture(&[], &lab.0, &release, &env).unwrap();
    assert_eq!(
        snapshot.application_config(),
        Some(Path::new("sibling.yaml"))
    );
}

#[test]
fn dotted_release_defaults_follow_the_first_matching_pattern_per_record() {
    let lab = Lab::new();
    let mut env = BTreeMap::new();
    let input=b"${NAME:-a.b} ${NAME:-axb} ${NAME:-a}b} ${OTHER:-axb}\n${NAME:-axb} ${NAME:-a.b} ${NAME:-axb}\n${NAME:-a.b} ${NAME:-ax.} ${NAME:-axb} ${NAME:-b.b}";
    assert_eq!(
        substitute(input, &lab.0, &env).unwrap(),
        b"a.b a.b a.b axb\naxb a.b axb\na.b ax. a.b b.b\n"
    );
    lab.write("sys.config", b"old\n");
    lab.write(
        "sys.config.src",
        br#"[{aecore,[{config,"${CONFIG:-../node.yaml}"}]}]."#,
    );
    for (value, expected) in [
        ("", "../node.yaml"),
        ("site&region.yaml", "site&region.yaml"),
    ] {
        env.insert("CONFIG".into(), value.into());
        let snapshot = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
        assert_eq!(snapshot.application_config(), Some(Path::new(expected)));
    }
}

#[test]
fn dotted_release_matching_obeys_character_width_and_work_limit() {
    let lab = Lab::new();
    let input = "${NAME:-a.b} ${NAME:-aéb}".as_bytes();
    let mut env = BTreeMap::from([(OsString::from("LANG"), OsString::from("en_US.UTF-8"))]);
    assert_eq!(substitute(input, &lab.0, &env).unwrap(), b"a.b a.b\n");
    env.insert("LC_CTYPE".into(), "C".into());
    assert_eq!(
        substitute(input, &lab.0, &env).unwrap(),
        "a.b aéb\n".as_bytes()
    );
    env.insert("LC_ALL".into(), "C.UTF-8".into());
    assert_eq!(substitute(input, &lab.0, &env).unwrap(), b"a.b a.b\n");
    let mut record = String::new();
    for i in 0..2500 {
        record.push_str(&format!("${{NAME:-name{i:04}.yaml}}"));
    }
    lab.write("sys.config", record.as_bytes());
    env.insert("RELX_REPLACE_OS_VARS".into(), "1".into());
    assert_eq!(prepare(&lab.0, &lab.0, None, &env), Err(Error::Limit));
    assert!(!lab.0.join("sys.config.orig").exists());
    assert_eq!(
        std::fs::read(lab.0.join("sys.config")).unwrap(),
        record.as_bytes()
    );
}

#[test]
fn environment_references_use_launcher_order_and_generated_boundaries() {
    let root = Path::new("release");
    let env = BTreeMap::from([
        (OsString::from("PERIOD"), OsString::from("${SAMPLE}")),
        ("SAMPLE".into(), "${LONG:-7300}".into()),
        (
            "FILE".into(),
            "${ROOTDIR}/etc/${RELEASE_NAME}/node.yaml".into(),
        ),
        ("A".into(), "${B:-a.b}".into()),
        ("L".into(), "$".into()),
        ("R".into(), "{VALUE}".into()),
        ("VALUE".into(), "one&two".into()),
    ]);
    for (template, want) in [
        (
            "${PERIOD} ${FILE}",
            "7300 release/etc/aeternity/node.yaml\n",
        ),
        ("${B:-axb} ${A} ${B:-ayb}", "axb a.b a.b\n"),
        ("${A} ${B:-axb} ${B:-ayb}", "a.b a.b a.b\n"),
        ("${A} ${B:-a}b}", "a.b a.b\n"),
        (
            "${L}{VALUE} $${R} ${L}${R} $${MISSING}{VALUE}",
            "one&two one&two one&two one&two\n",
        ),
    ] {
        assert_eq!(
            substitute(template.as_bytes(), root, &env).unwrap(),
            want.as_bytes(),
            "{template}"
        );
    }
}

#[test]
fn repeated_references_stop_at_limits_before_writing_configuration() {
    let lab = Lab::new();
    lab.write("sys.config", b"${A}");
    let mut env = BTreeMap::from([
        (OsString::from("RELX_REPLACE_OS_VARS"), OsString::from("1")),
        ("B".into(), "${A}".into()),
    ]);
    let before = files(&lab.0);
    for value in ["${A}", "${B}", "${A}${A}"] {
        env.insert("A".into(), value.into());
        assert_eq!(prepare(&lab.0, &lab.0, None, &env), Err(Error::Limit));
        assert_eq!(files(&lab.0), before);
    }
    env.insert("A".into(), "${MISSING:-a+b}".into());
    assert!(matches!(
        prepare(&lab.0, &lab.0, None, &env),
        Err(Error::Unsupported(_))
    ));
    assert_eq!(files(&lab.0), before);
}

#[test]
fn release_environment_escapes_reach_the_application_term_parser() {
    let lab = Lab::new();
    lab.write("sys.config", b"unused");
    lab.write(
        "sys.config.src",
        br#"[{aecore,[{config,"${FILE:-node.yaml}"}]}]."#,
    );
    let mut env = BTreeMap::from([
        (OsString::from("FILE"), OsString::from(r"data\\${NAME}")),
        ("NAME".into(), r#"node\"settings\"\x2Eyaml"#.into()),
    ]);
    let result = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(
        result.application_config(),
        Some(Path::new(r#"data\node"settings".yaml"#))
    );
    assert_eq!(
        std::fs::read_to_string(lab.0.join("sys.config")).unwrap(),
        concat!(
            r#"[{aecore,[{config,"data\\node\"settings\"\x2Eyaml"}]}]."#,
            "\n"
        )
    );
    env.insert("FILE".into(), r"node\056json".into());
    let next = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(next.application_config(), Some(Path::new("node.json")));
    assert_eq!(
        result.application_config(),
        Some(Path::new(r#"data\node"settings".yaml"#))
    );
}

#[test]
fn release_replacement_tracks_awk_backslash_runs_and_posix_mode() {
    let root = Path::new("release");
    let mut env = BTreeMap::from([
        (OsString::from("A"), OsString::from(r"a\\b&c\\&d\\\\&e\\")),
        ("B".into(), r"head${A}".into()),
    ]);
    assert_eq!(
        substitute(b"${B}", root, &env).unwrap(),
        concat!(r"heada\\b&c\&d\\\&e\\", "\n").as_bytes()
    );
    for flag in ["", "0", "1"] {
        env.insert("POSIXLY_CORRECT".into(), flag.into());
        assert_eq!(
            substitute(b"${B}", root, &env).unwrap(),
            concat!(r"heada\b&c\&d\\&e\", "\n").as_bytes()
        );
    }
}

#[test]
fn release_refuses_reintroduced_ampersand_matches_before_file_changes() {
    let lab = Lab::new();
    lab.write("sys.config", b"${VALUE}");
    let mut env = BTreeMap::from([
        (OsString::from("RELX_REPLACE_OS_VARS"), OsString::from("1")),
        ("VALUE".into(), "${INDIRECT}".into()),
    ]);
    let before = files(&lab.0);
    for flag in [None, Some("1")] {
        if let Some(flag) = flag {
            env.insert("POSIXLY_CORRECT".into(), flag.into());
        }
        for value in [r"\&", r"one\\\&two", "one\0two"] {
            env.insert("INDIRECT".into(), value.into());
            assert!(matches!(
                prepare(&lab.0, &lab.0, None, &env),
                Err(Error::Unsupported(_))
            ));
            assert_eq!(files(&lab.0), before);
        }
    }
}

#[test]
fn launcher_defaults_and_legacy_timeout_reach_the_typed_snapshot() {
    let lab = Lab::new();
    let version = format!("releases/{}/sys.config.src", env!("CARGO_PKG_VERSION"));
    lab.write(&version,br#"[{jobs,[{sample_interval,${PERIOD}}]},{aecore,[{config,"${TERM}-${EMU}-${PROGNAME}-${RUN_ERL_DISABLE_FLOWCNTRL}.json"}]}]."#);
    let mut env = BTreeMap::from([
        (
            OsString::from("PERIOD"),
            OsString::from("${RELX_RPC_TIMEOUT:-888}"),
        ),
        ("TERM".into(), "dumb".into()),
        ("EMU".into(), "other".into()),
        ("PROGNAME".into(), "another".into()),
        ("RUN_ERL_DISABLE_FLOWCNTRL".into(), "".into()),
    ]);
    let first = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    let interval = |s: &Snapshot| {
        s.environment()
            .unwrap()
            .get("jobs", "sample_interval")
            .unwrap()
            .clone()
    };
    use super::super::super::Term;
    assert_eq!(interval(&first), Term::Integer(60.into()));
    assert_eq!(
        first.application_config(),
        Some(Path::new("screen-beam-erl-true.json"))
    );
    env.insert("NODETOOL_TIMEOUT".into(), "15999".into());
    env.insert("RELX_RPC_TIMEOUT".into(), "".into());
    env.insert("TERM".into(), "xterm".into());
    env.insert("RUN_ERL_DISABLE_FLOWCNTRL".into(), "false".into());
    let expected = env.clone();
    let next = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(interval(&next), Term::Integer(15.into()));
    assert_eq!(
        next.application_config(),
        Some(Path::new("xterm-beam-erl-false.json"))
    );
    assert_eq!(env, expected);
    assert_eq!(interval(&first), Term::Integer(60.into()));
    env.insert("RELX_RPC_TIMEOUT".into(), "77".into());
    env.insert("NODETOOL_TIMEOUT".into(), "08".into());
    assert_eq!(
        interval(&Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap()),
        Term::Integer(77.into())
    );
}

#[test]
fn packaged_program_binding_distinguishes_empty_and_missing_script_name() {
    let lab = Lab::new();
    let program = lab.0.join("bin").join("aeternity");
    let mut env = BTreeMap::from([(OsString::from("RELEASE_PROG"), OsString::from("stale"))]);
    let line = b"${RELEASE_PROG}|${ESCRIPT_NAME:-empty}";
    for (inherited, expected) in [
        (None, program.to_str().unwrap()),
        (Some(""), "empty"),
        (Some("tool"), "tool"),
    ] {
        if let Some(name) = inherited {
            env.insert("ESCRIPT_NAME".into(), name.into());
        }
        assert_eq!(
            substitute(line, &lab.0, &env).unwrap(),
            format!("{}|{expected}\n", program.display()).as_bytes()
        );
    }
}

#[test]
fn launcher_timeout_uses_integer_literals_and_checks_unsupported_input_before_writing() {
    let lab = Lab::new();
    let mut env = BTreeMap::from([(OsString::from("RELX_REPLACE_OS_VARS"), OsString::from("1"))]);
    let line = b"${RELX_RPC_TIMEOUT}";
    for (source, expected) in [
        ("999", 0),
        ("-2499", -2),
        ("02000", 1),
        ("+3000", 3),
        ("0X2710", 10),
        (" 4567 ", 4),
    ] {
        env.insert("NODETOOL_TIMEOUT".into(), source.into());
        assert_eq!(
            substitute(line, &lab.0, &env).unwrap(),
            format!("{expected}\n").as_bytes()
        );
    }
    lab.write("sys.config", line);
    let before = files(&lab.0);
    for source in ["08", "0x", "9223372036854775808"] {
        env.insert("NODETOOL_TIMEOUT".into(), source.into());
        assert!(matches!(
            prepare(&lab.0, &lab.0, None, &env),
            Err(Error::Unsupported(_))
        ));
        assert_eq!(files(&lab.0), before);
    }
}

#[test]
fn launcher_rebinds_only_inherited_shell_variables_for_substitution() {
    let root = Path::new("current release");
    let bin = root.join("bin");
    let program = bin.join("aeternity");
    let installed = root.join("releases").join(env!("CARGO_PKG_VERSION"));
    let log = root.join("log");
    for (name, expected) in [
        ("RELEASE_ROOT_DIR", root.as_os_str()),
        ("REL_DIR", installed.as_os_str()),
        ("REL_VSN", OsStr::new(env!("CARGO_PKG_VERSION"))),
        ("SCRIPT", program.as_os_str()),
        ("SCRIPT_DIR", bin.as_os_str()),
        ("RUNNER_LOG_DIR", log.as_os_str()),
    ] {
        let expression = format!("${{{name}:-missing}}|${{{name}}}");
        let mut env = BTreeMap::new();
        assert_eq!(
            substitute(expression.as_bytes(), root, &env).unwrap(),
            b"missing|\n"
        );
        for inherited in ["", "previous"] {
            env.insert(OsString::from(name), OsString::from(inherited));
            let value = if name == "RUNNER_LOG_DIR" && !inherited.is_empty() {
                inherited
            } else {
                expected.to_str().unwrap()
            };
            assert_eq!(
                substitute(expression.as_bytes(), root, &env).unwrap(),
                format!("{value}|{value}\n").as_bytes(),
                "{name} with inherited value {inherited:?}"
            );
        }
    }
}

#[test]
fn inherited_release_paths_select_the_current_config_without_changing_caller_values() {
    let lab = Lab::new();
    let version = format!("releases/{}", env!("CARGO_PKG_VERSION"));
    lab.write(
        &format!("{version}/sys.config.src"),
        br#"[{aecore,[{config,"${CONFIG_DIR}/node.json"}]}]."#,
    );
    let mut env = BTreeMap::from([
        (
            OsString::from("CONFIG_DIR"),
            OsString::from("${REL_DIR:-fallback}"),
        ),
        ("REL_DIR".into(), "previous".into()),
    ]);
    let caller = env.clone();
    let first = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(env, caller);
    env.remove(OsStr::new("REL_DIR"));
    let next = Snapshot::capture(&[], &lab.0, &lab.0, &env).unwrap();
    assert_eq!(
        next.application_config(),
        Some(Path::new("fallback/node.json"))
    );
    let current = lab
        .0
        .canonicalize()
        .unwrap()
        .join(version)
        .join("node.json");
    assert_eq!(first.application_config(), Some(current.as_path()));
}

#[cfg(unix)]
#[test]
fn launcher_uses_physical_directories_even_when_darwin_keeps_the_invocation_path() {
    let lab = Lab::new();
    lab.write("current/sys.config", b"[].");
    lab.write(
        "current/sys.config.src",
        b"${SCRIPT}|${RELEASE_PROG}|${SCRIPT_DIR}|${RELEASE_ROOT_DIR}",
    );
    let alias = lab.0.join("alias");
    let physical = lab.0.join("current").canonicalize().unwrap();
    std::os::unix::fs::symlink(&physical, &alias).unwrap();
    for (os, invocation) in [("darwin", &alias), ("linux", &physical)] {
        let env = BTreeMap::from([
            (OsString::from("OSTYPE"), OsString::from(os)),
            ("SCRIPT".into(), "".into()),
            ("SCRIPT_DIR".into(), "".into()),
            ("RELEASE_ROOT_DIR".into(), "".into()),
        ]);
        let selected = prepare(&lab.0, &alias, None, &env).unwrap().unwrap();
        let program = invocation.join("bin/aeternity");
        let program = program.display();
        assert_eq!(
            std::fs::read_to_string(selected).unwrap(),
            format!(
                "{program}|{program}|{}|{}\n",
                physical.join("bin").display(),
                physical.display()
            )
        );
    }
}
