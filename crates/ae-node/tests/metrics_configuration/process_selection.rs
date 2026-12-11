use super::operator::{Input, resolved};
use super::*;
use ae_node::configuration::{
    application_input::Term,
    metrics::{ProcessSelection, probes::Selection},
    resolution,
};
use std::collections::BTreeMap;

#[test]
fn process_selection_preserves_all_nine_default_and_explicit_probe_combinations() {
    let input = Input::new("[].");
    for probes in [None, Some("[]"), Some("[{[named],missing_module}]")] {
        for (value, expected) in [
            (None, ProcessSelection::Auto),
            (Some("true"), ProcessSelection::Enabled),
            (Some("false"), ProcessSelection::Disabled),
        ] {
            let mut fields = vec![];
            if let Some(probes) = probes {
                fields.push(format!("{{metrics_probes,{probes}}}"));
            }
            if let Some(value) = value {
                fields.push(format!("{{rust_process_metrics,{value}}}"));
            }
            input.write(&format!("[{{aecore,[{}]}}].", fields.join(",")));
            let snapshot = input.capture();
            let metrics = resolved(&snapshot, json!({})).unwrap();
            assert_eq!(metrics.process, expected);
            assert_eq!(
                metrics.process.enabled(&metrics.probes),
                value == Some("true") || (value.is_none() && probes.is_none())
            );
            match probes {
                None => assert_eq!(metrics.probes, Selection::RustDefault),
                Some("[]") => assert_eq!(metrics.probes, Selection::Explicit(Term::List(vec![]))),
                Some(_) => assert!(matches!(metrics.probes, Selection::Explicit(_))),
            }
            assert!(
                !snapshot
                    .retained_only()
                    .contains(&("aecore", "rust_process_metrics"))
            );
        }
    }
}

#[test]
fn process_selection_accepts_only_typed_boolean_atoms_and_never_json_shadowing() {
    let input = Input::new("[].");
    for value in [
        "undefined",
        "auto",
        "0",
        "1",
        "1.0",
        "<<\"true\">>",
        "\"false\"",
        "[]",
        "{true}",
        "[false]",
        "<<1:1>>",
    ] {
        input.write(&format!(
            "[{{aecore,[{{metrics_probes,[]}},{{rust_process_metrics,{value}}}]}}]."
        ));
        assert!(
            matches!(
                resolved(&input.capture(), json!({})),
                Err(Error::Field("rust_process_metrics"))
            ),
            "{value}"
        );
    }
    input.write("[{aecore,[{rust_process_metrics,true}]}].");
    let snapshot = input.capture();
    for value in [json!(true), json!(false), json!("true"), Value::Null] {
        let mut ctx = context(&json!({"rust_process_metrics":value}));
        snapshot.apply(&mut ctx).unwrap();
        let configuration = Configuration::from_value(json!({})).unwrap();
        assert!(matches!(
            Metrics::resolve(&configuration.resolve(&ctx).unwrap()),
            Err(Error::Resolution(resolution::Error::Setup(
                "rust_process_metrics requires typed application input"
            )))
        ));
    }
}

#[test]
fn process_selection_expands_the_captured_value_without_schema_or_environment_aliases() {
    let input = Input::new(
        r#"[{aecore,[{'$setup_vars',[{"PROCESS",{value,true}}]},{metrics_probes,[]},{rust_process_metrics,{'$value',"$PROCESS"}}]}]."#,
    );
    let snapshot = input.capture();
    assert_eq!(
        resolved(&snapshot, json!({})).unwrap().process,
        ProcessSelection::Enabled
    );
    input.write("[{aecore,[{rust_process_metrics,false}]}].");
    assert_eq!(
        resolved(&snapshot, json!({})).unwrap().process,
        ProcessSelection::Enabled
    );
    assert_eq!(
        resolved(&input.capture(), json!({})).unwrap().process,
        ProcessSelection::Disabled
    );
    input.write(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{rust_process_metrics,{true,{'$value',"$env(loop)"}}}]}]."#);
    assert!(matches!(
        resolved(&input.capture(), json!({})),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    assert!(Configuration::from_value(json!({"metrics":{"rust_process_metrics":true}})).is_err());
    let base = Configuration::from_value(json!({})).unwrap();
    let alias = base
        .with_environment(&BTreeMap::from([
            ("AE__METRICS__RUST_PROCESS_METRICS".into(), "true".into()),
            ("AE__RUST_PROCESS_METRICS".into(), "false".into()),
        ]))
        .unwrap();
    assert_eq!(alias.user_map(), base.user_map());
    assert_eq!(
        resolved(&snapshot, alias.user_map().clone())
            .unwrap()
            .process,
        ProcessSelection::Enabled
    );
}

#[test]
fn process_selection_follows_existing_metrics_resolution_error_order() {
    let input = Input::new("[].");
    for (legacy, expected) in [
        (
            "{metrics_host,0},{metrics_port,<<\"invalid\">>}",
            Error::Field("host"),
        ),
        (
            "{metrics_port,<<\"invalid\">>},{metrics_reconnect_interval,<<\"invalid\">>}",
            Error::Range("port"),
        ),
        (
            "{metrics_reconnect_interval,<<\"invalid\">>}",
            Error::Range("reconnect_interval"),
        ),
    ] {
        input.write(&format!(
            "[{{aecore,[{legacy},{{rust_process_metrics,invalid}}]}}]."
        ));
        assert_eq!(resolved(&input.capture(), json!({})).unwrap_err(), expected);
    }
    input.write(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{metrics_probes,{'$value',"$env(loop)"}},{metrics_port,invalid},{rust_process_metrics,invalid}]}]."#);
    assert!(matches!(
        resolved(&input.capture(), json!({})),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
}
