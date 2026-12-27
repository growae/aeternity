use super::*;
use num_bigint::BigInt;
use serde_json::Value;
use std::{
    fs,
    sync::atomic::{AtomicU64, Ordering},
};

struct Lab(PathBuf);
impl Lab {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-operator-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn write(&self, name: &str, bytes: &[u8]) {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
}
impl Drop for Lab {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn native(value: &Value) -> Term {
    if let Some(s) = value["atom"].as_str() {
        return Term::Atom(s.into());
    }
    if let Some(s) = value["integer"].as_str() {
        return Term::Integer(s.parse().unwrap());
    }
    if let Some(s) = value["float_bits_hex"].as_str() {
        return Term::Float(u64::from_str_radix(s, 16).unwrap());
    }
    if let Some(rows) = value["list"].as_array() {
        return Term::List(rows.iter().map(native).collect());
    }
    if let Some(rows) = value["tuple"].as_array() {
        return Term::Tuple(rows.iter().map(native).collect());
    }
    if let Some(rows) = value["improper_list"].as_array() {
        return Term::Improper(
            rows.iter().map(native).collect(),
            Box::new(native(&value["tail"])),
        );
    }
    if let Some(rows) = value["map"].as_array() {
        return Term::Map(
            rows.iter()
                .map(|p| (native(&p[0]), native(&p[1])))
                .collect(),
        );
    }
    if let Some(s) = value["binary_hex"].as_str() {
        let bytes = hex::decode(s).unwrap();
        return Term::Bits {
            length: bytes.len() * 8,
            bytes,
        };
    }
    if let Some(s) = value["bitstring_hex"].as_str() {
        return Term::Bits {
            bytes: hex::decode(s).unwrap(),
            length: value["bit_length"].as_u64().unwrap() as usize,
        };
    }
    let f = value["external_fun"].as_array().unwrap();
    Term::ExternalFun {
        module: f[0].as_str().unwrap().into(),
        function: f[1].as_str().unwrap().into(),
        arity: f[2].as_u64().unwrap() as u8,
    }
}
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/operator_config/native.json"
    ))
    .unwrap()
}

#[test]
fn original_static_term_controls_preserve_types_and_reject_expressions() {
    let fixture = fixture();
    let rows = fixture["literal_controls"].as_array().unwrap();
    assert_eq!(rows.len(), 10);
    for row in rows {
        let actual = parse_term(row["text"].as_str().unwrap());
        // The public parser is a one-term controller boundary. The native
        // consult control with two terms is deliberately rejected here.
        if row["parse"]["status"] == "ok"
            && row["consult"]["terms"]
                .as_array()
                .is_some_and(|v| v.len() == 1)
        {
            assert_eq!(
                actual.unwrap(),
                native(&row["parse"]["value"]),
                "{}",
                row["id"]
            );
        } else {
            assert!(actual.is_err(), "{}", row["id"]);
        }
    }
}

#[test]
fn original_file_compositions_and_separate_typed_argument_overlay_match() {
    let fixture = fixture();
    let rows = fixture["boot_cases"].as_array().unwrap();
    assert_eq!(rows.len(), 14);
    for row in rows {
        let lab = Lab::new();
        for file in row["files"].as_array().unwrap() {
            lab.write(
                file["path"].as_str().unwrap(),
                &hex::decode(file["bytes_hex"].as_str().unwrap()).unwrap(),
            );
        }
        let paths: Vec<_> = row["config"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| lab.0.join(v.as_str().unwrap()))
            .collect();
        let actual = files::load(&paths, &lab.0);
        if row["outcome"]["status"] == "rejected" {
            assert!(actual.is_err(), "{}", row["id"]);
            continue;
        }
        let mut actual = actual.unwrap();
        let argv = row["application_argv"].as_array().unwrap();
        if !argv.is_empty() {
            // Also exercise the single-application overlay independently of startup.
            assert_eq!(row["id"], "ordered_configs_and_cli");
            assert_eq!(argv[0], "-jobs");
            let group = argv[1..]
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            actual = actual.with_arguments("jobs", &[group]).unwrap();
        }
        let expected: BTreeMap<String, BTreeMap<String, Term>> = row["outcome"]["environment"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(app, values)| {
                (
                    app.clone(),
                    values
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(k, v)| (k.clone(), native(v)))
                        .collect(),
                )
            })
            .collect();
        assert_eq!(actual.applications(), &expected, "{}", row["id"]);
    }
    // Source-backed duplicate argument ordering: preserving the native prior
    // parameter order matters even though the public lookup store is sorted.
    let lab = Lab::new();
    lab.write("ordered.config", b"[{jobs,[{b,0},{a,0}]}].");
    let original = files::load(&[lab.0.join("ordered")], &lab.0).unwrap();
    let overlaid = original
        .with_arguments(
            "jobs",
            &[vec!["a", "1", "b", "1", "a", "2", "b", "2"]
                .into_iter()
                .map(str::to_owned)
                .collect()],
        )
        .unwrap();
    assert_eq!(overlaid.get("jobs", "a"), Some(&Term::Integer(2.into())));
    assert_eq!(overlaid.get("jobs", "b"), Some(&Term::Integer(1.into())));
}

#[test]
fn aecore_only_arguments_preserve_sampling_and_follow_release_file_precedence() {
    use ae_sync::tx_pool_feedback::Sampling;
    let lab = Lab::new();
    let mut args = AecoreArguments::default();
    args.push(&["config".into(), r#""user.json""#.into(), "dangling".into()])
        .unwrap();
    let capture =
        || Snapshot::capture_with_aecore(&[], &lab.0, &lab.0, &BTreeMap::new(), &args).unwrap();
    let bare = capture();
    assert_eq!(bare.projection.sampling, None);
    assert_eq!(bare.application_config(), Some(Path::new("user.json")));
    lab.write(
        "sys.config",
        br#"[{aecore,[{config,"from_file.json"},{blocks,17}]}]."#,
    );
    let selected = capture();
    assert_eq!(selected.application_config(), Some(Path::new("user.json")));
    assert_eq!(selected.projection.sampling, Some(Sampling::Disabled));
    assert_eq!(
        selected.environment().unwrap().get("aecore", "blocks"),
        Some(&Term::Integer(17.into()))
    );
    assert_eq!(bare.environment().unwrap().get("aecore", "blocks"), None);
}

#[test]
fn aecore_argument_word_and_byte_limits_are_cumulative() {
    let pair = ["k".into(), "1".into()];
    let mut words = AecoreArguments {
        words: super::super::MAX_NODES - 2,
        ..Default::default()
    };
    words.push(&pair).unwrap();
    assert_eq!(words.push(&pair), Err(Error::Limit));
    let mut bytes = AecoreArguments {
        bytes: super::super::MAX_BYTES - 4,
        ..Default::default()
    };
    bytes.push(&pair).unwrap();
    assert_eq!(bytes.push(&pair), Err(Error::Limit));
    assert_eq!(bytes.groups.len(), 1);
}

#[test]
fn scanner_boundaries_and_public_term_equality_are_well_defined() {
    let supplement: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/operator_config/literal_boundaries.json"
    ))
    .unwrap();
    let rows = supplement["literal_controls"].as_array().unwrap();
    assert_eq!(rows.len(), 24);
    for row in rows {
        let actual = parse_term(row["text"].as_str().unwrap());
        if row["parse"]["status"] == "ok" {
            assert_eq!(
                actual.unwrap(),
                native(&row["parse"]["value"]),
                "{}",
                row["id"]
            );
        } else {
            assert!(actual.is_err(), "{}", row["id"]);
        }
    }

    for text in [
        "case.",
        "if.",
        "end.",
        "andalso.",
        "fun erlang:length/+1.",
        "fun erlang:length/-0.",
        "$\\^1.",
        "$\\x{ffff}.",
        "<<\"\"/bogus>>.",
        "<<\"\"/binary>>.",
        "<<1:+1>>.",
        "ªname.",
        "µname.",
    ] {
        assert!(parse_term(text).is_err(), "{text}");
    }
    for (text, value) in [("$\\^?.", 127), ("$\\^a.", 1), ("+$A.", 65), ("-$A.", -65)] {
        assert_eq!(parse_term(text).unwrap(), Term::Integer(value.into()));
    }
    for text in ["ßÀ_9@.", "'case'.", "'µname'."] {
        assert!(matches!(parse_term(text), Ok(Term::Atom(_))));
    }
    assert_eq!(parse_term("\u{85}1.").unwrap(), Term::Integer(1.into()));
    assert_eq!(parse_term("(1).").unwrap(), Term::Integer(1.into()));
    assert_eq!(
        parse_term("<<1:(+1)>>.").unwrap(),
        Term::Bits {
            bytes: vec![128],
            length: 1
        }
    );
    let environment = Environment::default()
        .with_arguments("jobs", &[vec!["a".into(), "5%comment".into()]])
        .unwrap();
    assert_eq!(environment.get("jobs", "a"), Some(&Term::Integer(5.into())));
    assert!(parse_term("1.\u{85}").is_err());
    assert_eq!(
        parse_term("<<(\"a\")>>.").unwrap(),
        Term::Bits {
            bytes: vec![97],
            length: 8
        }
    );
    assert!(parse_term("<<([97])>>.").is_err());
    let nan = Term::Float(f64::NAN.to_bits());
    assert_eq!(nan, nan.clone());
    assert_eq!(Term::Float(0f64.to_bits()), Term::Float((-0f64).to_bits()));
    let a = (Term::Atom("a".into()), Term::Integer(1.into()));
    let b = (Term::Atom("b".into()), Term::Integer(2.into()));
    let x = Term::Map(vec![a.clone(), a.clone()]);
    let y = Term::Map(vec![a.clone(), b.clone()]);
    assert_ne!(x, y);
    assert_ne!(y, x);
    assert_eq!(Term::Map(vec![a.clone(), b.clone()]), Term::Map(vec![b, a]));
}

#[test]
fn encoding_selection_preprocessing_and_input_budgets_are_explicit() {
    let lab = Lab::new();
    let path = lab.0.join("sys.config");
    for header in [
        "% coding: LATIN-1-extra\n",
        "% coding wrong coding = latin-1\n",
    ] {
        let mut bytes = header.as_bytes().to_vec();
        bytes.extend_from_slice(b"[{jobs,[{name,\"caf\xe9\"}]}].");
        lab.write("sys.config", &bytes);
        assert_eq!(
            files::load(std::slice::from_ref(&path), &lab.0)
                .unwrap()
                .get("jobs", "name")
                .unwrap()
                .text()
                .as_deref(),
            Some("café")
        );
    }
    for header in ["% coding: unknown\n", "% coding\t: latin-1\n"] {
        let mut bytes = header.as_bytes().to_vec();
        bytes.extend_from_slice(b"[{jobs,[{name,\"caf\xe9\"}]}].");
        lab.write("sys.config", &bytes);
        assert!(matches!(
            files::load(std::slice::from_ref(&path), &lab.0),
            Err(Error::Encoding)
        ));
    }
    lab.write("sys.config", b"[].");
    let mut environment = BTreeMap::from([(
        OsString::from("RELX_CONFIG_PATH"),
        path.as_os_str().to_owned(),
    )]);
    assert_eq!(
        files::select(&[], &lab.0, &lab.0, &environment).unwrap(),
        vec![path.clone()]
    );
    lab.write("sys.config.src", b"[].");
    assert_eq!(
        files::select(&[], &lab.0, &lab.0, &environment).unwrap(),
        vec![path.clone()]
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"[].\n");
    // Explicit VM-style files bypass release preprocessing selection.
    assert_eq!(
        files::select(&[PathBuf::from("other")], &lab.0, &lab.0, &environment).unwrap(),
        vec![lab.0.join("other")]
    );
    environment.insert("RELX_CONFIG_PATH".into(), "relative.config".into());
    assert_eq!(
        files::select(&[], &lab.0, &lab.0, &environment).unwrap(),
        vec![lab.0.join("relative.config")]
    );
    assert!(matches!(
        files::load(&vec![path; 65], &lab.0),
        Err(Error::Limit)
    ));
    assert!(matches!(
        parse_term(&format!("{}0{}.", "[".repeat(65), "]".repeat(65))),
        Err(Error::Limit)
    ));
    assert!(matches!(parse_term("<<1:134217729>>."), Err(Error::Limit)));
    let key = Term::Map(vec![(
        Term::List(vec![Term::Integer(1.into())]),
        Term::Integer(2.into()),
    )]);
    let mut budget = parse::Budget::default();
    budget.charge(super::super::MAX_NODES - 3, 0).unwrap();
    assert_eq!(budget.equal(&key, &key), Err(Error::Limit));
}

#[test]
fn operator_snapshot_retains_arbitrary_terms_and_raw_startup_projection() {
    let lab = Lab::new();
    lab.write(
        "packaged.config",
        include_bytes!("../../../tests/fixtures/operator_config/packaged.config"),
    );
    let packaged = Snapshot::capture(
        &[PathBuf::from("packaged")],
        &lab.0,
        &lab.0,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(packaged.environment().unwrap().applications().len(), 10);
    assert!(
        packaged
            .environment()
            .unwrap()
            .get("aehttp", "external")
            .is_some()
    );
    assert!(!packaged.retained_only().contains(&("aehttp", "external")));
    assert_eq!(
        packaged
            .environment()
            .unwrap()
            .get("setup", "data_dir")
            .unwrap()
            .text()
            .as_deref(),
        Some("$HOME/data")
    );
    let explicit = [PathBuf::from("settings")];
    lab.write("settings.config",b"[{jobs,[{sample_interval,7},{sample_update_delay,3},{samplers,[{<<\"mempool.size\">>,aec_sampler_tx_pool,[]}]}]},{other,[{value,#{1=>1.0}}]},{aecore,[{config,\"node.json\"}]}].");
    let snapshot = Snapshot::capture(&explicit, &lab.0, &lab.0, &BTreeMap::new()).unwrap();
    let mut context = Context::new(super::super::resolution::Directories {
        home: ".".into(),
        data: ".".into(),
        log: ".".into(),
    })
    .unwrap();
    snapshot.apply(&mut context).unwrap();
    assert_eq!(
        context
            .operator_environment()
            .unwrap()
            .get("other", "value"),
        snapshot.environment().unwrap().get("other", "value")
    );
    assert_eq!(snapshot.retained_only(), vec![("other", "value")]);
    assert_eq!(snapshot.application_config(), Some(Path::new("node.json")));
    lab.write("settings.config", b"[{jobs,[{samplers,[]}]}].");
    assert_eq!(
        snapshot
            .environment()
            .unwrap()
            .get("jobs", "sample_interval"),
        Some(&Term::Integer(BigInt::from(7)))
    );
    let fresh = Snapshot::capture(&explicit, &lab.0, &lab.0, &BTreeMap::new()).unwrap();
    assert!(
        fresh
            .environment()
            .unwrap()
            .get("jobs", "sample_interval")
            .is_none()
    );
    lab.write("settings.config", b"[{jobs,[{sample_interval,0}]}].");
    assert!(matches!(
        Snapshot::capture(&explicit, &lab.0, &lab.0, &BTreeMap::new()),
        Err(Error::Unsupported("zero sample interval"))
    ));
    lab.write(
        "settings.config",
        b"[{jobs,[{samplers,[{cpu,custom_cpu,[]}]}]}].",
    );
    assert!(matches!(
        Snapshot::capture(&explicit, &lab.0, &lab.0, &BTreeMap::new()),
        Err(Error::Unsupported("jobs CPU sampler declaration"))
    ));
}

mod cpu;

#[test]
fn grouped_applications_share_the_budget_and_only_explicit_sampler_arguments_change_sampling() {
    use ae_sync::tx_pool_feedback::Sampling;
    let lab = Lab::new();
    let mut arguments = ApplicationArguments::default();
    let snapshot = |a: &ApplicationArguments| {
        Snapshot::capture_with_aecore(&[], &lab.0, &lab.0, &BTreeMap::new(), a).unwrap()
    };
    arguments.push_for("aehttp", &["unused".into()]).unwrap();
    assert!(snapshot(&arguments).environment().is_none());
    arguments
        .push_for("jobs", &["sample_interval".into(), "80".into()])
        .unwrap();
    let timing = snapshot(&arguments);
    assert_eq!(timing.projection.timing, vec![("sample_interval", 80)]);
    assert_eq!(timing.projection.sampling, None);
    assert!(
        !timing
            .environment()
            .unwrap()
            .applications()
            .contains_key("aehttp")
    );
    arguments
        .push_for("jobs", &["samplers".into(), "[]".into()])
        .unwrap();
    assert_eq!(
        snapshot(&arguments).projection.sampling,
        Some(Sampling::Disabled)
    );
    let active = r#"[{<<"mempool.size">>,aec_sampler_tx_pool,[]}]"#;
    let mut configured = ApplicationArguments::default();
    configured
        .push_for("jobs", &["samplers".into(), active.into()])
        .unwrap();
    assert_eq!(
        snapshot(&configured).projection.sampling,
        Some(Sampling::Mempool)
    );
    let mut limited = ApplicationArguments {
        bytes: super::super::MAX_BYTES - 4,
        ..Default::default()
    };
    let pair = ["k".into(), "1".into()];
    limited.push_for("aehttp", &pair).unwrap();
    assert_eq!(limited.push(&pair), Err(Error::Limit));
    assert_eq!(limited.group_count(), 1);
    assert_eq!(limited.words, 2);
    assert!(!limited.groups.contains_key("aecore"));
}

#[test]
fn grouped_applications_preserve_typed_setup_and_monitoring_expansion() {
    use super::super::resolution::Directories;
    let lab = Lab::new();
    let mut arguments = ApplicationArguments::default();
    arguments
        .push_for("setup", &["data_dir".into(), r#""stage""#.into()])
        .unwrap();
    arguments
        .push_for(
            "aemon",
            &[
                "period".into(),
                "755".into(),
                "publisher_interval".into(),
                r#"{'$value',"$env(period)"}"#.into(),
            ],
        )
        .unwrap();
    let snapshot =
        Snapshot::capture_with_aecore(&[], &lab.0, &lab.0, &BTreeMap::new(), &arguments).unwrap();
    let mut context = Context::new(Directories {
        home: lab.0.display().to_string(),
        data: "fallback".into(),
        log: "logs".into(),
    })
    .unwrap();
    snapshot.apply(&mut context).unwrap();
    assert_eq!(
        context.monitoring_value("publisher_interval").unwrap(),
        Term::Integer(755.into())
    );
    assert_eq!(
        context
            .expand("aehttp", &serde_json::json!("$DATA_DIR/current"))
            .unwrap(),
        serde_json::json!("stage/current")
    );
}
