use ae_node::configuration::{Error, custom};
use serde_json::{Value, json};
use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

#[test]
fn independently_captured_native_custom_schema_semantics() {
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/erlang_custom_schemas.json")).unwrap();
    let mut differences = Vec::new();
    for case in cases.as_array().unwrap() {
        let value = serde_json::from_str(case["text"].as_str().unwrap()).unwrap();
        let result = custom::validate(value, case["schema"].clone());
        if result.is_ok() != case["ok"].as_bool().unwrap() {
            differences.push(format!(
                "{}: expected {}, got {result:?}",
                case["name"], case["ok"]
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences\n{}",
        differences.len(),
        differences
            .iter()
            .take(40)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn schema_resources_cannot_be_negated_into_acceptance() {
    for schema in [
        json!({"$ref":"#"}),
        json!({"not":{"$ref":"#"},"$schema":"http://json-schema.org/draft-04/schema#"}),
        json!({"anyOf":[{"$ref":"#"},{}],"$schema":"http://json-schema.org/draft-04/schema#"}),
    ] {
        assert!(matches!(
            custom::validate(json!({}), schema),
            Err(Error::Limit(_))
        ));
    }
    let schema = json!({"$schema":"http://json-schema.org/draft-04/schema#","not":{"$ref":"https://example.invalid/schema"}});
    assert!(matches!(
        custom::validate(json!({}), schema),
        Err(Error::Unsupported(_))
    ));
    let value = json!({"x":(0..3000).collect::<Vec<_>>()});
    assert!(matches!(
        custom::validate(value, json!({"properties":{"x":{"uniqueItems":true}}})),
        Err(Error::Limit(_))
    ));
}

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-custom-schema-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn custom_schema_cli_uses_json_schema_files_and_keeps_diagnostics_redacted() {
    let dir = Directory::new();
    fs::write(dir.0.join("input.yaml"), "custom: 1\n").unwrap();
    fs::write(
        dir.0.join("custom.schema"),
        r#"{"properties":{"custom":{"type":"integer"}},"additionalProperties":false}"#,
    )
    .unwrap();
    for executable in [
        env!("CARGO_BIN_EXE_ae-check-config"),
        env!("CARGO_BIN_EXE_ae-node"),
    ] {
        let run = |args: &[&str]| {
            let mut command = Command::new(executable);
            command
                .current_dir(&dir.0)
                .env_clear()
                .env("AE__SYNC__PORT", "bad");
            if executable == env!("CARGO_BIN_EXE_ae-node") {
                command.arg("check_config");
            }
            command.args(args).output().unwrap()
        };
        assert!(run(&["input.yaml", "custom.schema"]).status.success());
        assert!(!run(&["input.yaml"]).status.success());
        fs::write(dir.0.join("bad.json"), r#"{"custom":"SYNTHETIC_SECRET"}"#).unwrap();
        for args in [
            vec!["bad.json", "custom.schema"],
            vec!["input.yaml", "missing.schema"],
        ] {
            let output = run(&args);
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert!(!String::from_utf8_lossy(&output.stderr).contains("SYNTHETIC_SECRET"));
        }
        assert!(!dir.0.join("chain").exists());
    }
}

#[test]
fn custom_checker_acceptance_matches_original_bundled_schema_files() {
    let dir = Directory::new();
    let schema = dir.0.join("schema.json");
    fs::write(&schema, include_bytes!("../src/configuration/schema.json")).unwrap();
    for fixture in [
        include_str!("fixtures/erlang_node_configuration.json"),
        include_str!("fixtures/erlang_node_configuration_aliases.json"),
    ] {
        let cases: Value = serde_json::from_str(fixture).unwrap();
        for case in cases["files"].as_array().unwrap() {
            let path = dir.0.join(format!(
                "value.{}",
                case["format"].as_str().unwrap_or("yaml")
            ));
            fs::write(&path, case["text"].as_str().unwrap()).unwrap();
            let result = custom::check_files(&path, &schema);
            assert_eq!(
                result.is_ok(),
                case["ok"].as_bool().unwrap(),
                "{}: {result:?}",
                case["name"]
            );
        }
    }
}
