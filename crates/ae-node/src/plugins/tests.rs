use super::*;
use crate::configuration::{
    Configuration,
    resolution::{Context, Directories},
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-plugin-unit-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn context(&self) -> Arc<Context> {
        Arc::new(
            Context::new(Directories {
                home: self.0.to_str().unwrap().into(),
                data: self.0.join("data").to_str().unwrap().into(),
                log: self.0.join("log").to_str().unwrap().into(),
            })
            .unwrap(),
        )
    }
    fn package(&self, name: &str, version: &str, extra: Value) {
        let dir = self.0.join("plugins").join(format!("{name}-{version}"));
        std::fs::create_dir_all(&dir).unwrap();
        let mut manifest =
            json!({"format":"aeternity-rust-plugin-v1","name":name,"version":version});
        manifest
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        std::fs::write(
            dir.join("plugin.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[test]
fn installed_numeric_versions_dependencies_and_visible_suggestions_are_data_only() {
    let temp = Temp::new();
    temp.package("data", "1.2", json!({}));
    temp.package("data", "1.10", json!({}));
    temp.package("main","1",json!({"dependencies":[{"name":"data"}],"suggestions":[{"path":["logging","level"],"value":"info"}]}));
    let config = Configuration::from_value(
        json!({"system":{"plugin_path":"plugins","plugins":[{"name":"main"}]}}),
    )
    .unwrap();
    let (configuration, plan) = Plan::prepare(
        &config,
        temp.context(),
        temp.0.clone(),
        BTreeMap::new(),
        Limits::default(),
    )
    .unwrap();
    assert_eq!(
        plan.packages()
            .map(|p| (p.name.as_str(), p.version.to_string()))
            .collect::<Vec<_>>(),
        vec![("data", "1.10".into()), ("main", "1".into())]
    );
    assert!(plan.packages().all(|p| p.executable.is_none()));
    assert_eq!(
        configuration.get(&["system", "plugin_path"]),
        Some(&json!(temp.0.join("plugins").to_str().unwrap()))
    );
    assert_eq!(
        configuration.get(&["logging", "level"]),
        Some(&json!("info"))
    );
    let configured=Configuration::from_value(json!({"system":{"plugin_path":"plugins","plugins":[{"name":"main"}]},"logging":{"level":"debug"}})).unwrap();
    let (configured, _) = Plan::prepare(
        &configured,
        temp.context(),
        temp.0.clone(),
        BTreeMap::new(),
        Limits::default(),
    )
    .unwrap();
    assert_eq!(configured.get(&["logging", "level"]), Some(&json!("debug")));
    let disabled =
        Configuration::from_value(json!({"system":{"plugin_path":"","plugins":[{"name":"main"}]}}))
            .unwrap();
    assert_eq!(
        Plan::prepare(
            &disabled,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default()
        )
        .unwrap()
        .1
        .packages()
        .count(),
        0
    );
}
#[test]
fn absolute_plugin_expansion_selects_packages_without_freezing_the_user_map() {
    let temp = Temp::new();
    temp.package("main", "1", json!({}));
    let initial = Arc::new(
        Context::new(Directories {
            home: temp.0.to_str().unwrap().into(),
            data: temp.0.join("plugins").to_str().unwrap().into(),
            log: temp.0.join("log").to_str().unwrap().into(),
        })
        .unwrap(),
    );
    let config = Configuration::from_value(json!({
        "system": {"plugin_path": "$DATA_DIR", "plugins": [{"name":"main"}]}
    }))
    .unwrap();
    let (prepared, plan) = Plan::prepare(
        &config,
        initial.clone(),
        temp.0.clone(),
        BTreeMap::new(),
        Limits::default(),
    )
    .unwrap();
    let path = ["system", "plugin_path"];
    assert_eq!(prepared.get(&path), Some(&json!("$DATA_DIR")));
    assert_eq!(
        prepared.resolve(&initial).unwrap().get(&path).unwrap(),
        Some(&json!(temp.0.join("plugins")))
    );
    assert_eq!(
        prepared
            .resolve(&temp.context())
            .unwrap()
            .get(&path)
            .unwrap(),
        Some(&json!(temp.0.join("data")))
    );
    assert_eq!(
        plan.packages().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["main"]
    );
}

#[test]
fn relative_plugin_expansion_keeps_native_absname_and_is_fixed_once() {
    let temp = Temp::new();
    let path = ["system", "plugin_path"];
    let absolute = temp.0.join("fixture//./child");
    for (input, expected) in [
        ("$DATA_DIR", temp.0.join("fixture/.")),
        ("./fixture//./", temp.0.join("fixture")),
        ("fixture/child/..", temp.0.join("fixture/child/..")),
        (absolute.to_str().unwrap(), absolute.clone()),
        ("", PathBuf::new()),
    ] {
        let initial = Arc::new(
            Context::new(Directories {
                home: temp.0.to_str().unwrap().into(),
                data: "./fixture//.".into(),
                log: "logs".into(),
            })
            .unwrap(),
        );
        let config =
            Configuration::from_value(json!({"system":{"plugin_path":input,"plugins":[]}}))
                .unwrap();
        let (prepared, plan) = Plan::prepare(
            &config,
            initial,
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default(),
        )
        .unwrap();
        assert_eq!(plan.packages().count(), 0);
        assert_eq!(prepared.get(&path), Some(&json!(expected)), "{input}");
        assert_eq!(
            prepared
                .resolve(&temp.context())
                .unwrap()
                .get(&path)
                .unwrap(),
            Some(&json!(expected)),
            "{input}"
        );
    }
}

#[test]
fn unavailable_plugin_roots_keep_config_without_requiring_an_installed_package() {
    let temp = Temp::new();
    std::fs::create_dir(temp.0.join("empty")).unwrap();
    std::fs::write(temp.0.join("ordinary"), "fixture").unwrap();
    for root in ["missing", "ordinary", "empty"] {
        let config = Configuration::from_value(json!({
            "system": {"plugin_path": root, "plugins": [{"name":"absent", "config":{"value":1}}]}
        }))
        .unwrap();
        let (prepared, plan) = Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default(),
        )
        .unwrap();
        assert_eq!(plan.packages().count(), 0, "{root}");
        assert_eq!(
            prepared.get(&["system", "plugins"]),
            config.get(&["system", "plugins"])
        );
        assert_eq!(
            prepared.get(&["system", "plugin_path"]),
            Some(&json!(temp.0.join(root)))
        );
    }
}

#[test]
fn unavailable_plugin_names_do_not_hide_installed_packages_or_missing_dependencies() {
    let temp = Temp::new();
    temp.package("plugin_data", "1", json!({}));
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"plugin_data"}]}),
    );
    temp.package(
        "broken",
        "1",
        json!({"dependencies":[{"name":"absent_dep"}]}),
    );
    let prepare = |names: &[&str]| {
        let plugins = names
            .iter()
            .map(|name| json!({"name":name}))
            .collect::<Vec<_>>();
        let config = Configuration::from_value(json!({"system":{"plugins":plugins}})).unwrap();
        Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default(),
        )
    };
    for names in [["absent", "main"], ["main", "absent"]] {
        let (prepared, plan) = prepare(&names).unwrap();
        assert_eq!(
            plan.packages().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["plugin_data", "main"]
        );
        assert_eq!(
            prepared.get(&["system", "plugins"]),
            Some(&json!([{"name":names[0]}, {"name":names[1]}]))
        );
    }
    assert_eq!(prepare(&["absent"]).unwrap().1.packages().count(), 0);
    assert!(
        matches!(prepare(&["absent","broken"]), Err(Error::Missing(name)) if name=="absent_dep")
    );
    let limits = Limits::default();
    let catalog = Catalog::discover(&temp.0.join("plugins"), &limits).unwrap();
    assert!(
        matches!(catalog.resolve(&["absent".into()],&limits), Err(Error::Missing(name)) if name=="absent")
    );
}

#[test]
fn deferred_plugin_edges_preserve_the_manifest_and_exclude_blocked_suggestions() {
    let temp = Temp::new();
    temp.package(
        "healthy",
        "1",
        json!({"suggestions":[{"path":["logging","level"],"value":"info"}]}),
    );
    temp.package("blocked", "1", json!({"dependencies":[{"name":"missing_fixture"}],"suggestions":[{"path":["logging","level"],"value":"warning"}]}));
    temp.package("outer","1",json!({"dependencies":[{"name":"blocked"}],"suggestions":[{"path":["logging","level"],"value":"debug"}]}));
    let prepare = |names: &[&str]| {
        let entries: Vec<_> = names.iter().map(|n| json!({"name":n})).collect();
        let input = Configuration::from_value(json!({"system":{"plugins":entries}})).unwrap();
        let (output, plan) = Plan::prepare(
            &input,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default(),
        )?;
        assert_eq!(
            output.get(&["system", "plugins"]),
            input.get(&["system", "plugins"])
        );
        assert_eq!(output.get(&["logging", "level"]), Some(&json!("info")));
        Ok::<_, Error>(plan)
    };
    for names in [
        &["blocked", "missing_fixture", "outer", "healthy"][..],
        &["outer", "missing_fixture", "blocked", "healthy"][..],
        &["outer", "healthy"][..],
    ] {
        let plan = prepare(names).unwrap();
        assert_eq!(
            plan.packages().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["blocked", "outer", "healthy"]
        );
        assert_eq!(
            plan.packages().next().unwrap().dependencies,
            [("missing_fixture".to_owned(), None)]
        );
    }
    assert!(
        matches!(prepare(&["outer","blocked","healthy"]),Err(Error::Missing(name)) if name=="missing_fixture")
    );
    assert!(
        matches!(prepare(&["blocked","healthy"]),Err(Error::Missing(name)) if name=="missing_fixture")
    );
    let limits = Limits::default();
    let catalog = Catalog::discover(&temp.0.join("plugins"), &limits).unwrap();
    assert!(
        matches!(catalog.resolve(&["outer".into(),"missing_fixture".into()],&limits),Err(Error::Missing(name)) if name=="missing_fixture")
    );
}

#[test]
fn deferred_plugin_edges_still_count_toward_limits_and_do_not_mask_other_errors() {
    let temp = Temp::new();
    temp.package(
        "blocked",
        "1",
        json!({"dependencies":[{"name":"missing_fixture"},{"name":"missing_implicit"}]}),
    );
    let prepare = |names: &[&str], limits| {
        let entries: Vec<_> = names.iter().map(|n| json!({"name":n})).collect();
        let config = Configuration::from_value(json!({"system":{"plugins":entries}})).unwrap();
        Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            limits,
        )
    };
    assert!(
        matches!(prepare(&["blocked","missing_fixture"],Limits::default()),Err(Error::Missing(name)) if name=="missing_implicit")
    );
    let all = ["blocked", "missing_fixture", "missing_implicit"];
    assert!(matches!(
        prepare(
            &all,
            Limits {
                dependency_edges: 1,
                ..Default::default()
            }
        ),
        Err(Error::Limit("dependency edges"))
    ));
    assert!(matches!(
        prepare(
            &all,
            Limits {
                active_packages: 2,
                ..Default::default()
            }
        ),
        Err(Error::Limit("selected packages"))
    ));
    temp.package(
        "missing_implicit",
        "1",
        json!({"dependencies":[{"name":"blocked"}]}),
    );
    assert!(
        matches!(prepare(&all,Limits::default()),Err(Error::DependencyCycle(name)) if name=="blocked")
    );
    temp.package("missing_fixture", "1", json!({}));
    temp.package(
        "pinned",
        "1",
        json!({"dependencies":[{"name":"missing_fixture","version":"2"}]}),
    );
    assert!(
        matches!(prepare(&["pinned","missing_fixture"],Limits::default()),Err(Error::VersionConflict(name)) if name=="missing_fixture")
    );
}

#[test]
fn empty_plugin_selection_expands_the_path_without_scanning_the_catalog() {
    let temp = Temp::new();
    temp.package("main", "1", json!({}));
    temp.package("extra", "1", json!({}));
    let prepare = |config: &Configuration, catalog_entries| {
        Plan::prepare(
            config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits {
                catalog_entries,
                active_packages: 1,
                ..Limits::default()
            },
        )
    };
    let plugins = temp.0.join("plugins");
    let ordinary = temp.0.join("ordinary");
    std::fs::create_dir(&ordinary).unwrap();
    for (system, expected) in [
        (json!({}), plugins.clone()),
        (json!({"plugins": []}), plugins.clone()),
        (json!({"plugin_path": "plugins"}), plugins.clone()),
        (
            json!({"plugin_path": "plugins", "plugins": []}),
            plugins.clone(),
        ),
        (json!({"plugin_path": "ordinary", "plugins": []}), ordinary),
        (json!({"plugin_path": plugins, "plugins": []}), plugins),
        (json!({"plugin_path": "", "plugins": []}), PathBuf::new()),
        (
            json!({"plugin_path": "absent", "plugins": []}),
            temp.0.join("absent"),
        ),
    ] {
        let config = Configuration::from_value(json!({"system": system})).unwrap();
        let (resolved, plan) = prepare(&config, 1).unwrap();
        assert_eq!(plan.packages().count(), 0);
        assert_eq!(
            resolved.get(&["system", "plugin_path"]),
            Some(&json!(expected))
        );
        assert_eq!(
            resolved.get(&["system", "plugins"]),
            config.get(&["system", "plugins"])
        );
    }

    let selected = Configuration::from_value(json!({
        "system": {"plugins": [{"name": "main"}]}
    }))
    .unwrap();
    assert!(matches!(
        prepare(&selected, 1),
        Err(Error::Limit("catalog entries"))
    ));
    let (_, plan) = prepare(&selected, 2).unwrap();
    assert_eq!(
        plan.packages().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["main"]
    );
}

#[test]
fn original_helper_rows_preserve_checked_maps_and_native_lookup_absence() {
    // Exact tagged original observations; no Rust-generated expected returns.
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/native_plugin_helpers.json"
    ))
    .unwrap();
    fn value(term: &Value) -> Value {
        if let Some(number) = term.get("integer") {
            return json!(number.as_str().unwrap().parse::<i64>().unwrap());
        }
        if let Some(bytes) = term.get("binary_hex") {
            let text = bytes.as_str().unwrap();
            let bytes: Vec<_> = text
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            return json!(String::from_utf8(bytes).unwrap());
        }
        if let Some(atom) = term.get("atom").and_then(Value::as_str) {
            return match atom {
                "true" => json!(true),
                "false" => json!(false),
                other => panic!("not a JSON value: {other}"),
            };
        }
        if let Some(items) = term.get("list").and_then(Value::as_array) {
            return Value::Array(items.iter().map(value).collect());
        }
        Value::Object(
            term["map"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    (
                        value(&entry[0]).as_str().unwrap().to_owned(),
                        value(&entry[1]),
                    )
                })
                .collect(),
        )
    }
    fn schema(term: &Value) -> Option<Value> {
        if term.get("atom").and_then(Value::as_str) == Some("undefined") {
            None
        } else {
            Some(value(term))
        }
    }
    let temp = Temp::new();
    temp.package(
        "aeplugin_fixture",
        "1",
        json!({"configuration":{"environment_prefix":"AEPLUGIN_CAPTURE"}}),
    );
    let limits = Limits::default();
    let packages = Catalog::discover(&temp.0.join("plugins"), &limits)
        .unwrap()
        .resolve(&["aeplugin_fixture".into()], &limits)
        .unwrap();
    let mut package = packages[0].as_ref().clone();
    // Explicit values recorded by the original adapter. No OS environment
    // changes or filesystem access at the original absolute directories.
    let mut context = Context::new(Directories {
        home: fixture["context"]["home"].as_str().unwrap().into(),
        data: fixture["context"]["data"].as_str().unwrap().into(),
        log: fixture["context"]["log"].as_str().unwrap().into(),
    })
    .unwrap();
    context
        .set("aeplugin_fixture".into(), "env_value".into(), json!(31))
        .unwrap();
    let mut configuration = Configuration::empty();
    let mut cached_schema = None;
    let mut checked_rows = 0;
    let mut lookup_rows = 0;
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 31);
    for row in rows {
        let input = &row["input"];
        if let Some(install) = input.get("install") {
            configuration = Configuration::from_value(install.clone()).unwrap();
        }
        if input.get("clear_schema").and_then(Value::as_bool) == Some(true) {
            cached_schema = None;
        }
        assert_eq!(cached_schema, schema(&row["cached_schema_before"]));
        let outcome = &row["outcome"];
        match input["operation"].as_str().unwrap() {
            "check" => {
                checked_rows += 1;
                package.schema =
                    Some(fixture["schemas"][input["schema"].as_str().unwrap()].clone());
                let environment = input["environment"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
                    .collect();
                let literal = configuration.user_map().clone();
                let result =
                    configuration::check(&package, &configuration, &context, &environment, &limits);
                // The same thirteen captured check operations now also cross
                // the actual file-loading seam, without changing native inputs.
                let filename = temp.0.join("checked-schema.json");
                std::fs::write(
                    &filename,
                    serde_json::to_vec(package.schema.as_ref().unwrap()).unwrap(),
                )
                .unwrap();
                let from_file = configuration::check_file(
                    &package,
                    &configuration,
                    &context,
                    &environment,
                    &filename,
                    "AEPLUGIN_CAPTURE",
                    &limits,
                );
                match (&result, &from_file) {
                    (Ok(left), Ok(right)) => {
                        assert_eq!(left.raw_user, right.raw_user);
                        assert_eq!(left.os_checked, right.os_checked);
                        assert_eq!(left.schema, right.schema);
                    }
                    (Err(left), Err(right)) => assert_eq!(left, right),
                    _ => panic!(
                        "file/declared check disagreement at native row {}",
                        row["id"]
                    ),
                }
                assert_eq!(configuration.user_map(), &literal);
                match row["id"].as_u64().unwrap() {
                    2 => assert!(matches!(result, Err(Error::NotConfigured))),
                    3 => assert!(matches!(
                        result,
                        Err(Error::Manifest("duplicate configured plugin"))
                    )),
                    17 | 19 => assert!(matches!(result, Err(Error::Configuration(_)))),
                    _ => {
                        assert_eq!(outcome["kind"], "return");
                        let checked = result.unwrap();
                        assert_eq!(checked.os_checked, value(&outcome["value"]));
                        cached_schema = Some(checked.schema);
                    }
                }
            }
            "find" => {
                lookup_rows += 1;
                let raw_user =
                    configuration::user(&package.name, &configuration, &context).unwrap();
                let checked = configuration::Checked {
                    raw_user,
                    os_checked: Value::Null,
                    schema: cached_schema.clone().unwrap_or_else(|| json!({})),
                };
                let path: Vec<_> = input["key"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap())
                    .collect();
                let literal = json!(41);
                let steps: Vec<_> = input["order"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| match v.as_str().unwrap() {
                        "user_config" => configuration::Step::User,
                        "schema_default" => configuration::Step::SchemaDefault,
                        "application" => configuration::Step::Application {
                            app: "aeplugin_fixture",
                            path: &["env_value"],
                        },
                        "literal" => configuration::Step::Value(&literal),
                        other => panic!("unexpected step: {other}"),
                    })
                    .collect();
                let expected =
                    if outcome["value"].get("atom").and_then(Value::as_str) == Some("undefined") {
                        None
                    } else {
                        let tuple = outcome["value"]["tuple"].as_array().unwrap();
                        assert_eq!(tuple[0]["atom"], "ok");
                        Some(value(&tuple[1]))
                    };
                assert_eq!(
                    checked.find(&path, &steps, &context).unwrap(),
                    expected,
                    "native row {}",
                    row["id"]
                );
            }
            // These observations are preserved for separate source reconciliation;
            // this test exercises only check_config and ordered find_config.
            "apply_os" | "user_map" | "directories" | "suggest" | "versions" => {}
            other => panic!("unexpected operation: {other}"),
        }
        assert_eq!(cached_schema, schema(&row["cached_schema_after"]));
    }
    assert_eq!((checked_rows, lookup_rows), (13, 10));
}

#[test]
fn checked_environment_defaults_and_application_lookup_preserve_native_order() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"configuration":{"schema":"schema.json","environment_prefix":"MAIN"}}),
    );
    let schema = json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object","properties":{"number":{"type":"integer","default":7},"group":{"type":"object","properties":{"value":{"type":"integer"}}},"default_only":{"type":"string","default":"schema"}}});
    std::fs::write(
        temp.0.join("plugins/main-1/schema.json"),
        serde_json::to_vec(&schema).unwrap(),
    )
    .unwrap();
    let config=Configuration::from_value(json!({"system":{"plugin_path":"plugins","plugins":[{"name":"main","config":{"number":1,"group":{"value":2}}}]}})).unwrap();
    let environment = BTreeMap::from([
        ("MAIN__NUMBER".into(), "-3".into()),
        ("MAIN__GROUP".into(), "{\"value\":4}".into()),
        ("MAIN__GROUP__VALUE".into(), "5".into()),
    ]);
    let (_, plan) = Plan::prepare(
        &config,
        temp.context(),
        temp.0.clone(),
        environment.clone(),
        Limits::default(),
    )
    .unwrap();
    let package = plan.packages().next().unwrap();
    let checked = configuration::check(
        package,
        &config,
        &temp.context(),
        &environment,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(checked.raw_user, json!({"number":1,"group":{"value":2}}));
    assert_eq!(checked.os_checked, json!({"number":-3,"group":{"value":5}}));
    use configuration::Step;
    let mut context = (*temp.context()).clone();
    context
        .set("main".into(), "number".into(), json!(11))
        .unwrap();
    assert_eq!(
        checked
            .find(&["number"], &[Step::SchemaDefault, Step::User], &context)
            .unwrap(),
        Some(json!(7))
    );
    assert_eq!(
        checked
            .find(&["number"], &[Step::User, Step::SchemaDefault], &context)
            .unwrap(),
        Some(json!(7))
    );
    assert_eq!(
        checked.find(&["number"], &[Step::User], &context).unwrap(),
        None
    );
    assert_eq!(
        checked
            .find(&["group", "value"], &[Step::User], &context)
            .unwrap(),
        None
    );
    assert_eq!(
        checked
            .find(
                &["unknown"],
                &[
                    Step::Application {
                        app: "main",
                        path: &["number"]
                    },
                    Step::Value(&json!(12))
                ],
                &context
            )
            .unwrap(),
        Some(json!(11))
    );
    assert_eq!(
        checked
            .find(
                &["default_only"],
                &[Step::User, Step::SchemaDefault],
                &context
            )
            .unwrap(),
        Some(json!("schema"))
    );
    assert_eq!(
        configuration::check(
            package,
            &Configuration::empty(),
            &temp.context(),
            &environment,
            &Limits::default()
        )
        .err(),
        Some(Error::NotConfigured)
    );
    // Native validates a nonempty OS patch before merging, including required
    // properties that may already exist in the raw map.
    let required = json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object","required":["number"],"properties":{"number":{"type":"integer"},"other":{"type":"integer"}}});
    assert!(
        crate::configuration::plugin_checked(
            &json!({"number":1}),
            &required,
            "MAIN",
            &BTreeMap::from([("MAIN__OTHER".into(), "2".into())]),
            Limits::default().configuration_bytes
        )
        .is_err()
    );
    assert_eq!(
        crate::configuration::plugin_checked(
            &json!({"number":1}),
            &required,
            "MAIN",
            &BTreeMap::new(),
            Limits::default().configuration_bytes
        )
        .unwrap(),
        json!({"number":1})
    );
    let (data, log) = configuration::directories("main", &context, &temp.0).unwrap();
    assert_eq!(data, temp.0.join("data/main"));
    assert_eq!(log, temp.0.join("log/main"));
    assert!(!data.exists());
}
#[test]
fn package_replacement_and_dependency_conflicts_are_explicit_plan_results() {
    let temp = Temp::new();
    temp.package("data", "1", json!({}));
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"data","version":"2"}]}),
    );
    let catalog = Catalog::discover(&temp.0.join("plugins"), &Limits::default()).unwrap();
    assert!(
        matches!(catalog.resolve(&["main".into()],&Limits::default()),Err(Error::VersionConflict(name)) if name=="data")
    );
    let packages = catalog
        .resolve(&["data".into()], &Limits::default())
        .unwrap();
    packages[0].verify().unwrap();
    temp.package("data", "1", json!({"suggestions":[]}));
    assert_eq!(
        packages[0].verify(),
        Err(Error::ChangedPackage("data".into()))
    );
}
#[test]
fn public_protocol_preserves_calls_host_requests_and_declared_errors() {
    use protocol::{HostFrame, PluginFrame};
    // Literal process-v1 wire contract, independent of the encoder/parser
    // round trips below: a four-byte big-endian payload length followed by
    // exact compact JSON. These are Rust interface vectors, not BEAM frames.
    const CALL_WIRE: &[u8] = b"\0\0\0\x44{\"arguments\":{\"amount\":2},\"id\":1,\"method\":\"increment\",\"type\":\"call\"}";
    const HOST_REPLY_WIRE: &[u8] =
        b"\0\0\0\x35{\"error\":\"not configured\",\"id\":2,\"type\":\"host_reply\"}";
    for (frame, wire) in [
        (
            HostFrame::Call {
                id: 1,
                method: "increment".into(),
                arguments: json!({"amount":2}),
            },
            CALL_WIRE,
        ),
        (
            HostFrame::HostReply {
                id: 2,
                result: Err("not configured".into()),
            },
            HOST_REPLY_WIRE,
        ),
    ] {
        assert_eq!(
            protocol::encode(&frame.value(), 1024).unwrap().as_slice(),
            wire
        );
        assert_eq!(
            HostFrame::parse(protocol::read(&mut &wire[..], 1024).unwrap()).unwrap(),
            frame
        );
    }
    for frame in [
        HostFrame::Call {
            id: 1,
            method: "increment".into(),
            arguments: json!({"amount":2}),
        },
        HostFrame::HostReply {
            id: 2,
            result: Err("not configured".into()),
        },
        HostFrame::Stop,
    ] {
        let encoded = protocol::encode(&frame.value(), 1024).unwrap();
        assert_eq!(
            HostFrame::parse(protocol::read(&mut encoded.as_slice(), 1024).unwrap()).unwrap(),
            frame
        );
    }
    for frame in [
        PluginFrame::Ready,
        PluginFrame::HostRequest {
            id: 3,
            operation: "mode".into(),
            arguments: json!({}),
        },
        PluginFrame::Reply {
            id: 1,
            result: Ok(json!(3)),
        },
        PluginFrame::Reply {
            id: 2,
            result: Err("ordinary refusal".into()),
        },
        PluginFrame::Stopped,
    ] {
        let mut bytes = Vec::new();
        protocol::write(&mut bytes, &frame.value(), 1024).unwrap();
        assert_eq!(
            PluginFrame::parse(protocol::read(&mut bytes.as_slice(), 1024).unwrap()).unwrap(),
            frame
        );
    }
}

#[test]
fn plugin_queue_limits_reject_counts_before_semaphore_construction() {
    let mut limits = Limits {
        queued_calls: tokio::sync::Semaphore::MAX_PERMITS,
        ..Default::default()
    };
    assert_eq!(limits.validate(), Err(Error::Limit("plugin limits")));
    limits.queued_calls = usize::MAX;
    assert_eq!(limits.validate(), Err(Error::Limit("plugin limits")));
    limits.queued_calls = 8;
    limits.validate().unwrap();
}

#[test]
fn standalone_candidate_validation_preserves_native_declared_schema_results() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_plugin_candidate_validation.json"
    ))
    .unwrap();
    fn value(term: &Value) -> Value {
        if let Some(number) = term.get("integer") {
            return json!(number.as_str().unwrap().parse::<i64>().unwrap());
        }
        if let Some(bytes) = term.get("binary_hex") {
            let text = bytes.as_str().unwrap();
            assert_eq!(text.len() % 2, 0);
            let bytes: Vec<_> = text
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            return json!(String::from_utf8(bytes).unwrap());
        }
        if let Some(atom) = term.get("atom").and_then(Value::as_str) {
            return match atom {
                "true" => json!(true),
                "false" => json!(false),
                other => panic!("not a JSON value: {other}"),
            };
        }
        if let Some(items) = term.get("list").and_then(Value::as_array) {
            return Value::Array(items.iter().map(value).collect());
        }
        Value::Object(
            term["map"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    (
                        value(&entry[0]).as_str().unwrap().to_owned(),
                        value(&entry[1]),
                    )
                })
                .collect(),
        )
    }
    let temp = Temp::new();
    temp.package("aeplugin_fixture", "1", json!({}));
    let limits = Limits::default();
    let packages = Catalog::discover(&temp.0.join("plugins"), &limits)
        .unwrap()
        .resolve(&["aeplugin_fixture".into()], &limits)
        .unwrap();
    let mut package = packages[0].as_ref().clone();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 14);
    let mut compared = (0, 0);
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], id);
        assert_eq!(row["before"], row["after"]);
        let outcome = &row["outcome"];
        if matches!(id, 0 | 12 | 13) {
            // Native application identity/filename controls are retained, but
            // do not belong to the declared-schema Rust API's domain.
            assert_eq!(outcome["kind"], "exception");
            assert_eq!(outcome["class"], "error");
            if id == 0 {
                assert_eq!(
                    outcome["reason"],
                    json!({"tuple":[{"atom":"badmatch"},{"atom":"undefined"}]})
                );
            } else {
                assert_eq!(outcome["reason"]["atom"], "cannot_locate_schema");
                assert_eq!(
                    row["logging_sink_observations"]["list"]
                        .as_array()
                        .unwrap()
                        .len(),
                    1
                );
            }
            continue;
        }
        let input = &row["input"];
        package.schema = Some(fixture["schemas"][input["schema"].as_str().unwrap()].clone());
        let schema = package.schema.clone();
        let candidate = input["candidate"].clone();
        let result = configuration::validate_declared(&package, candidate.clone(), &limits);
        assert_eq!(package.schema, schema);
        assert_eq!(outcome["kind"], "return");
        let returned = outcome["value"]["tuple"].as_array().unwrap();
        match returned[0]["atom"].as_str().unwrap() {
            "ok" => {
                compared.0 += 1;
                assert_eq!(result.unwrap(), value(&returned[1]), "native row {id}");
                assert_eq!(value(&returned[1]), candidate);
            }
            "error" => {
                compared.1 += 1;
                assert!(
                    matches!(result, Err(Error::Configuration(_))),
                    "native row {id}: {result:?}"
                );
                let error = &returned[1]["list"][0]["tuple"];
                assert_eq!(error[0]["atom"], "data_invalid");
                assert_eq!(
                    error[2]["atom"],
                    if matches!(id, 4 | 9) {
                        "wrong_type"
                    } else {
                        "missing_required_property"
                    }
                );
            }
            other => panic!("unexpected native result: {other}"),
        }
    }
    assert_eq!(compared, (7, 4));
    // Native successful absence remains absence; neither99 nor configured or
    // environment values are injected. Literal variable text stays literal.
    package.schema = Some(fixture["schemas"]["optional"].clone());
    assert_eq!(
        configuration::validate_declared(&package, json!({}), &limits).unwrap(),
        json!({})
    );
    let literal = json!({"number":10,"label":"$HOME/candidate"});
    assert_eq!(
        configuration::validate_declared(&package, literal.clone(), &limits).unwrap(),
        literal
    );

    // Source-derived API limits and missing-declaration behavior are separate
    // from native filename and application-context observations.
    let candidate = json!({"number":5});
    let exact = Limits {
        configuration_bytes: serde_json::to_vec(&candidate).unwrap().len(),
        ..Limits::default()
    };
    assert_eq!(
        configuration::validate_declared(&package, candidate.clone(), &exact).unwrap(),
        candidate
    );
    let short = Limits {
        configuration_bytes: exact.configuration_bytes - 1,
        ..exact
    };
    assert_eq!(
        configuration::validate_declared(&package, candidate, &short),
        Err(Error::Limit("plugin JSON bytes"))
    );
    assert!(matches!(
        configuration::validate_declared(&package, json!([]), &limits),
        Err(Error::Configuration(_))
    ));
    package.schema = None;
    assert_eq!(
        configuration::validate_declared(&package, json!({}), &limits),
        Err(Error::Unsupported("declared plugin schema"))
    );
}

#[test]
fn standalone_candidate_filename_validation_reconsults_priv_and_absolute_schemas() {
    use std::path::Path;

    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_plugin_candidate_validation.json"
    ))
    .unwrap();
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"configuration":{"schema":"declared.json"}}),
    );
    temp.package("other", "1", json!({}));
    let main = temp.0.join("plugins/main-1");
    let other = temp.0.join("plugins/other-1");
    for dir in [&main, &other] {
        std::fs::create_dir(dir.join("priv")).unwrap();
    }
    std::fs::write(
        main.join("declared.json"),
        serde_json::to_vec(&fixture["schemas"]["optional"]).unwrap(),
    )
    .unwrap();
    let limits = Limits::default();
    let packages = Catalog::discover(&temp.0.join("plugins"), &limits)
        .unwrap()
        .resolve(&["main".into(), "other".into()], &limits)
        .unwrap();
    let package = packages.iter().find(|p| p.name == "main").unwrap();
    let other_package = packages.iter().find(|p| p.name == "other").unwrap();
    let declared = package.schema.clone();
    let mut compared = (0, 0, 0);
    // Use the actual accepted native candidates and selected schema. The
    // ambient-OTP caller exception is outside this explicit-Package API.
    for row in fixture["rows"].as_array().unwrap().iter().skip(1) {
        assert_eq!(row["before"], row["after"]);
        let input = &row["input"];
        let name = format!("{}.json", input["schema"].as_str().unwrap());
        let filename = if input["relative"].as_bool().unwrap() {
            PathBuf::from(&name)
        } else {
            temp.0.join(&name)
        };
        let actual = if filename.is_absolute() {
            filename.clone()
        } else {
            main.join("priv").join(&filename)
        };
        let schema = &fixture["schemas"][input["schema"].as_str().unwrap()];
        if !schema.is_null() {
            std::fs::write(&actual, serde_json::to_vec(schema).unwrap()).unwrap();
        }
        let candidate = input["candidate"].clone();
        let result = configuration::validate_file(package, candidate.clone(), &filename, &limits);
        if row["outcome"]["kind"] == "exception" {
            compared.2 += 1;
            assert_eq!(row["outcome"]["reason"]["atom"], "cannot_locate_schema");
            assert!(matches!(
                result,
                Err(Error::Io(std::io::ErrorKind::NotFound))
            ));
        } else {
            match row["outcome"]["value"]["tuple"][0]["atom"]
                .as_str()
                .unwrap()
            {
                "ok" => {
                    compared.0 += 1;
                    assert_eq!(result.unwrap(), candidate);
                }
                "error" => {
                    compared.1 += 1;
                    assert!(matches!(result, Err(Error::Configuration(_))));
                }
                other => panic!("unexpected native result: {other}"),
            }
        }
        assert_eq!(package.schema, declared);
    }
    assert_eq!(compared, (7, 4, 2));

    let filename = Path::new("candidate.json");
    let selected = main.join("priv").join(filename);
    let optional = serde_json::to_vec(&fixture["schemas"]["optional"]).unwrap();
    let required = serde_json::to_vec(&fixture["schemas"]["required"]).unwrap();
    std::fs::write(&selected, &optional).unwrap();
    std::fs::write(other.join("priv").join(filename), &required).unwrap();
    // Relative lookup uses the caller's package, not a global schema cache.
    assert_eq!(
        configuration::validate_file(package, json!({}), filename, &limits).unwrap(),
        json!({})
    );
    assert!(matches!(
        configuration::validate_file(other_package, json!({}), filename, &limits),
        Err(Error::Configuration(_))
    ));
    std::fs::write(&selected, &required).unwrap();
    assert!(matches!(
        configuration::validate_file(package, json!({}), filename, &limits),
        Err(Error::Configuration(_))
    ));
    assert_eq!(
        configuration::validate_file(package, json!({"number":5}), filename, &limits).unwrap(),
        json!({"number":5})
    );
    // The original declared snapshot remains usable after a file reconsult.
    assert_eq!(
        configuration::validate_declared(package, json!({}), &limits).unwrap(),
        json!({})
    );
    assert_eq!(package.schema, declared);

    let absolute = temp.0.join("external.json");
    std::fs::write(&absolute, &optional).unwrap();
    assert_eq!(
        configuration::validate_file(package, json!({}), &absolute, &limits).unwrap(),
        json!({})
    );
    std::fs::write(&absolute, &required).unwrap();
    assert!(matches!(
        configuration::validate_file(package, json!({}), &absolute, &limits),
        Err(Error::Configuration(_))
    ));
    // Ordinary file/JSON errors are typed Rust refusals, not exact native
    // exception or warning representations.
    std::fs::write(&selected, b"{").unwrap();
    assert!(matches!(
        configuration::validate_file(package, json!({}), filename, &limits),
        Err(Error::Manifest("schema JSON"))
    ));
    std::fs::write(&selected, b"{} {}").unwrap();
    assert!(matches!(
        configuration::validate_file(package, json!({}), filename, &limits),
        Err(Error::Manifest("schema JSON"))
    ));
    std::fs::write(&selected, &optional).unwrap();
    let exact = Limits {
        configuration_bytes: optional.len(),
        ..Limits::default()
    };
    assert_eq!(
        configuration::validate_file(package, json!({}), filename, &exact).unwrap(),
        json!({})
    );
    let short = Limits {
        configuration_bytes: optional.len() - 1,
        ..Limits::default()
    };
    assert!(matches!(
        configuration::validate_file(package, json!({}), filename, &short),
        Err(Error::Limit("package file bytes"))
    ));
}
#[test]
fn configured_file_checks_reconsult_schema_and_select_explicit_environment_prefix() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/native_plugin_helpers.json"
    ))
    .unwrap();
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"configuration":{"schema":"schema.json","environment_prefix":"MANIFEST"}}),
    );
    let directory = temp.0.join("plugins/main-1");
    let base = serde_json::to_vec(&fixture["schemas"]["base"]).unwrap();
    let required = serde_json::to_vec(&fixture["schemas"]["required"]).unwrap();
    std::fs::write(directory.join("schema.json"), &base).unwrap();
    std::fs::create_dir(directory.join("priv")).unwrap();
    let filename = directory.join("priv/check.json");
    std::fs::write(&filename, &base).unwrap();
    let config = Configuration::from_value(json!({"system":{"plugin_path":"plugins","plugins":[{"name":"main","config":{"number":1}}]}})).unwrap();
    let environment = BTreeMap::from([
        ("MANIFEST__NUMBER".into(), "11".into()),
        ("SELECTED__NUMBER".into(), "-11".into()),
    ]);
    let limits = Limits::default();
    let (_, plan) = Plan::prepare(
        &config,
        temp.context(),
        temp.0.clone(),
        environment.clone(),
        limits.clone(),
    )
    .unwrap();
    let package = plan.packages().next().unwrap();
    let checked = configuration::check_file(
        package,
        &config,
        &temp.context(),
        &environment,
        std::path::Path::new("check.json"),
        "SELECTED",
        &limits,
    )
    .unwrap();
    assert_eq!(checked.raw_user, json!({"number":1}));
    assert_eq!(checked.os_checked, json!({"number":-11}));
    assert_eq!(checked.schema, fixture["schemas"]["base"]);
    std::fs::write(&filename, &required).unwrap();
    let changed = configuration::check_file(
        package,
        &config,
        &temp.context(),
        &environment,
        std::path::Path::new("check.json"),
        "UNSET",
        &limits,
    )
    .unwrap();
    assert_eq!(changed.os_checked, json!({"number":1}));
    assert_eq!(changed.schema, fixture["schemas"]["required"]);
    assert_eq!(checked.schema, fixture["schemas"]["base"]);
    let absolute = temp.0.join("absolute.json");
    std::fs::write(&absolute, &base).unwrap();
    assert_eq!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &environment,
            &absolute,
            "MANIFEST",
            &limits
        )
        .unwrap()
        .os_checked,
        json!({"number":11})
    );
    // Reconsulting files does not replace the manifest snapshot or prefix.
    assert_eq!(
        configuration::check(package, &config, &temp.context(), &environment, &limits)
            .unwrap()
            .schema,
        fixture["schemas"]["base"]
    );
    assert_eq!(
        configuration::check(package, &config, &temp.context(), &environment, &limits)
            .unwrap()
            .os_checked,
        json!({"number":11})
    );
    let literal = config.user_map().clone();
    let missing = temp.0.join("missing.json");
    assert!(matches!(
        configuration::check_file(
            package,
            &Configuration::empty(),
            &temp.context(),
            &environment,
            &missing,
            "SELECTED",
            &limits
        ),
        Err(Error::NotConfigured)
    ));
    let duplicate =
        Configuration::from_value(json!({"system":{"plugins":[{"name":"main"},{"name":"main"}]}}))
            .unwrap();
    assert!(matches!(
        configuration::check_file(
            package,
            &duplicate,
            &temp.context(),
            &environment,
            &missing,
            "SELECTED",
            &limits
        ),
        Err(Error::Manifest("duplicate configured plugin"))
    ));
    assert!(matches!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &environment,
            &missing,
            "SELECTED",
            &limits
        ),
        Err(Error::Io(std::io::ErrorKind::NotFound))
    ));
    let invalid = Configuration::from_value(
        json!({"system":{"plugins":[{"name":"main","config":{"number":"ordinary mismatch"}}]}}),
    )
    .unwrap();
    assert!(matches!(
        configuration::check_file(
            package,
            &invalid,
            &temp.context(),
            &environment,
            &absolute,
            "SELECTED",
            &limits
        ),
        Err(Error::Configuration(_))
    ));
    let bad_environment = BTreeMap::from([("SELECTED__NUMBER".into(), "not-an-integer".into())]);
    assert!(matches!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &bad_environment,
            &absolute,
            "SELECTED",
            &limits
        ),
        Err(Error::Configuration(_))
    ));
    let exact = Limits {
        configuration_bytes: base.len(),
        ..limits.clone()
    };
    assert!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &environment,
            &absolute,
            "SELECTED",
            &exact
        )
        .is_ok()
    );
    let smaller = Limits {
        configuration_bytes: base.len() - 1,
        ..limits.clone()
    };
    assert!(matches!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &environment,
            &absolute,
            "SELECTED",
            &smaller
        ),
        Err(Error::Limit("package file bytes"))
    ));
    // Explicit helper prefixes are not constrained by the manifest domain.
    // Only property names are uppercased; hyphens throughout the name change.
    for prefix in [String::new(), "mixed-prefix".into(), "P".repeat(129)] {
        let name = format!("{prefix}__NUMBER").replace('-', "_");
        let selected_environment = BTreeMap::from([(name, "23".into())]);
        let result = configuration::check_file(
            package,
            &config,
            &temp.context(),
            &selected_environment,
            &absolute,
            &prefix,
            &limits,
        )
        .unwrap();
        assert_eq!(result.raw_user, json!({"number":1}));
        assert_eq!(result.os_checked, json!({"number":23}));
    }
    // Bound total generated text across properties, not merely each prefix.
    let compact = json!({"$schema":"http://json-schema.org/draft-04/schema#","type":"object",
        "properties":{"a":{"type":"integer"},"b":{"type":"integer"},"c":{"type":"integer"},"d":{"type":"integer"}}});
    let compact_bytes = serde_json::to_vec(&compact).unwrap();
    // Each row stores a 67-byte name, a 1-byte path and a 7-byte type.
    let names_bytes = 4 * (64 + 2 + 1 + 1 + 7);
    assert!(compact_bytes.len() < names_bytes - 1);
    std::fs::write(&absolute, &compact_bytes).unwrap();
    let names_limit = Limits {
        configuration_bytes: names_bytes,
        ..limits.clone()
    };
    assert_eq!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &BTreeMap::new(),
            &absolute,
            &"P".repeat(64),
            &names_limit
        )
        .unwrap()
        .os_checked,
        json!({"number":1})
    );
    let fewer_names = Limits {
        configuration_bytes: names_bytes - 1,
        ..limits.clone()
    };
    assert!(matches!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &BTreeMap::new(),
            &absolute,
            &"P".repeat(64),
            &fewer_names
        ),
        Err(Error::Configuration(crate::configuration::Error::Limit(
            "plugin environment names bytes"
        )))
    ));
    // With no names generated, the explicit prefix itself uses the same limit.
    std::fs::write(&absolute, br#"{"type":"object"}"#).unwrap();
    assert!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &BTreeMap::new(),
            &absolute,
            &"P".repeat(names_bytes),
            &names_limit
        )
        .is_ok()
    );
    assert!(matches!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &BTreeMap::new(),
            &absolute,
            &"P".repeat(names_bytes + 1),
            &names_limit
        ),
        Err(Error::Limit("environment prefix bytes"))
    ));
    let mut untagged = fixture["schemas"]["base"].clone();
    untagged.as_object_mut().unwrap().remove("$schema");
    std::fs::write(&absolute, serde_json::to_vec(&untagged).unwrap()).unwrap();
    // Invalid environment text is never coerced when the root has no $schema.
    let untagged_checked = configuration::check_file(
        package,
        &config,
        &temp.context(),
        &bad_environment,
        &absolute,
        "SELECTED",
        &limits,
    )
    .unwrap();
    assert_eq!(untagged_checked.raw_user, json!({"number":1}));
    assert_eq!(untagged_checked.os_checked, untagged_checked.raw_user);
    assert_eq!(untagged_checked.schema, untagged);
    assert_eq!(
        configuration::schema_default(&untagged_checked.schema, &["number"]),
        None
    );
    assert!(matches!(
        configuration::check_file(
            package,
            &invalid,
            &temp.context(),
            &bad_environment,
            &absolute,
            "SELECTED",
            &limits
        ),
        Err(Error::Configuration(_))
    ));
    let mut untagged_package = package.clone();
    untagged_package.schema = Some(untagged);
    let declared = configuration::check(
        &untagged_package,
        &config,
        &temp.context(),
        &environment,
        &limits,
    )
    .unwrap();
    assert_eq!(declared.os_checked, declared.raw_user);
    // Presence of $schema without properties also yields native no-change.
    std::fs::write(
        &absolute,
        br#"{"$schema":"http://json-schema.org/draft-04/schema#","type":"object"}"#,
    )
    .unwrap();
    assert_eq!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &bad_environment,
            &absolute,
            "SELECTED",
            &limits
        )
        .unwrap()
        .os_checked,
        json!({"number":1})
    );
    std::fs::write(&absolute, b"{").unwrap();
    assert!(matches!(
        configuration::check_file(
            package,
            &config,
            &temp.context(),
            &environment,
            &absolute,
            "SELECTED",
            &limits
        ),
        Err(Error::Manifest("schema JSON"))
    ));
    assert_eq!(config.user_map(), &literal);
    assert_eq!(environment["MANIFEST__NUMBER"], "11");
    assert_eq!(environment["SELECTED__NUMBER"], "-11");
}

#[test]
fn plugin_schema_defaults_follow_root_and_nested_native_fallbacks() {
    // Source-derived aeu_env:schema_default cases; these do not claim additional
    // native captures beyond the separate retained native-helper fixture.
    for (schema, path, expected) in [
        (
            json!({"$schema":null,"properties":{"value":{"default":7}},"value":{"default":8}}),
            vec!["value"],
            Some(json!(7)),
        ),
        (
            json!({"properties":{"value":{"default":7}}}),
            vec!["value"],
            None,
        ),
        (
            json!({"properties":{"value":{"default":7}},"value":{"default":8}}),
            vec!["value"],
            Some(json!(8)),
        ),
        (
            json!({"$schema":null,"value":{"default":9}}),
            vec!["value"],
            Some(json!(9)),
        ),
        (
            json!({"$schema":null,"properties":{"other":{}},"value":{"default":10}}),
            vec!["value"],
            Some(json!(10)),
        ),
        (
            json!({"$schema":null,"properties":{"group":{"properties":{"value":{"default":11}},"value":{"default":12}}}}),
            vec!["group", "value"],
            Some(json!(11)),
        ),
        (
            json!({"$schema":null,"properties":{"group":{"properties":{"other":{}},"value":{"default":12}}}}),
            vec!["group", "value"],
            Some(json!(12)),
        ),
        (
            json!({"$schema":null,"properties":{"value":{"properties":{"default":13},"default":14}}}),
            vec!["value"],
            Some(json!(13)),
        ),
        (
            json!({"$schema":null,"properties":{"value":{"properties":{"other":{}},"default":14}}}),
            vec!["value"],
            Some(json!(14)),
        ),
        (
            json!({"$schema":null,"properties":{"default":15},"default":16}),
            vec![],
            Some(json!(15)),
        ),
        (
            json!({"properties":{"default":15},"default":16}),
            vec![],
            Some(json!(16)),
        ),
        (
            json!({"$schema":null,"properties":{"value":{}}}),
            vec!["value"],
            None,
        ),
    ] {
        assert_eq!(
            configuration::schema_default(&schema, &path).cloned(),
            expected,
            "schema={schema} path={path:?}"
        );
    }
}

#[test]
fn plugin_direct_scope_keeps_unselected_installed_descendants_out_of_startup() {
    let temp = Temp::new();
    temp.package("outer", "1", json!({"dependencies":[{"name":"bridge"}]}));
    temp.package("bridge", "1", json!({"dependencies":[{"name":"leaf"}]}));
    temp.package("second", "1", json!({"dependencies":[{"name":"leaf"}]}));
    temp.package(
        "leaf",
        "1",
        json!({"suggestions":[{"path":["logging","level"],"value":"info"}]}),
    );
    let prepare = |names: &[&str], limits| {
        let entries: Vec<_> = names.iter().map(|name| json!({"name":name})).collect();
        let input = Configuration::from_value(json!({"system":{"plugins":entries}})).unwrap();
        Plan::prepare(
            &input,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            limits,
        )
    };
    let names = |plan: &Plan| plan.packages().map(|p| p.name.clone()).collect::<Vec<_>>();
    let (config, plan) = prepare(&["outer"], Limits::default()).unwrap();
    assert_eq!(names(&plan), ["bridge", "outer"]);
    assert!(config.get(&["logging", "level"]).is_none());
    for blocked in ["bridge", "outer"] {
        assert_eq!(plan.unavailable_dependencies[blocked], "leaf");
    }
    let tight = Limits {
        active_packages: 2,
        ..Default::default()
    };
    assert!(prepare(&["outer"], tight.clone()).is_ok());
    assert!(matches!(
        prepare(
            &["outer"],
            Limits {
                dependency_edges: 1,
                ..tight
            }
        ),
        Err(Error::Limit("dependency edges"))
    ));
    for (selection, expected) in [
        (["outer", "bridge"], vec!["leaf", "bridge", "outer"]),
        (["outer", "leaf"], vec!["leaf", "bridge", "outer"]),
        (
            ["outer", "second"],
            vec!["leaf", "bridge", "outer", "second"],
        ),
        (
            ["second", "outer"],
            vec!["leaf", "second", "bridge", "outer"],
        ),
    ] {
        let (config, plan) = prepare(&selection, Limits::default()).unwrap();
        assert_eq!(names(&plan), expected);
        assert!(plan.unavailable_dependencies.is_empty());
        assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
    }
    // Explicit catalog resolution still traverses the complete package graph.
    let limits = Limits::default();
    let catalog = Catalog::discover(&temp.0.join("plugins"), &limits).unwrap();
    let all = catalog.resolve(&["outer".into()], &limits).unwrap();
    assert_eq!(
        all.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["leaf", "bridge", "outer"]
    );
}

#[test]
fn plugin_direct_scope_skips_unstaged_requirements_but_checks_shared_edges() {
    let temp = Temp::new();
    temp.package("outer", "1", json!({"dependencies":[{"name":"bridge"}]}));
    temp.package(
        "bridge",
        "1",
        json!({"dependencies":[{"name":"leaf","version":"2"}]}),
    );
    temp.package("leaf", "1", json!({}));
    let limits = Limits::default();
    let catalog = Catalog::discover(&temp.0.join("plugins"), &limits).unwrap();
    let selected = catalog
        .resolve_configured(&["outer".into()], &limits)
        .unwrap();
    assert_eq!(
        selected.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["bridge", "outer"]
    );
    for names in [["outer", "bridge"], ["outer", "leaf"]] {
        assert!(
            matches!(catalog.resolve_configured(&names.map(String::from),&limits),Err(Error::VersionConflict(name)) if name=="leaf")
        );
    }
}

#[test]
fn plugin_repeated_selection_discovers_once_but_keeps_explicit_config_ambiguous() {
    let temp = Temp::new();
    temp.package("data", "1", json!({}));
    temp.package("consumer", "1", json!({"dependencies":[{"name":"data"}]}));
    let limits = Limits::default();
    for entries in [
        json!([{"name":"data"},{"name":"data"},{"name":"consumer"}]),
        json!([{"name":"data","config":{"value":7}},{"name":"consumer"},{"name":"data","config":{"value":7}}]),
        json!([{"name":"consumer"},{"name":"data","config":{"value":2}},{"name":"data","config":{"value":1}}]),
        json!([{"name":"data"},{"name":"data","config":{"value":3}},{"name":"consumer"},{"name":"data","config":{"value":4}}]),
    ] {
        let config = Configuration::from_value(json!({"system":{"plugins":entries}})).unwrap();
        let (stored, plan) = Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            limits.clone(),
        )
        .unwrap();
        assert_eq!(stored.get(&["system", "plugins"]), Some(&entries));
        assert_eq!(
            plan.packages().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["data", "consumer"]
        );
        let data = plan.packages().next().unwrap();
        assert!(matches!(
            configuration::check(data, &stored, &temp.context(), &BTreeMap::new(), &limits),
            Err(Error::Manifest("duplicate configured plugin"))
        ));
        assert!(matches!(
            configuration::check_file(
                data,
                &stored,
                &temp.context(),
                &BTreeMap::new(),
                std::path::Path::new("unread.json"),
                "DATA",
                &limits
            ),
            Err(Error::Manifest("duplicate configured plugin"))
        ));
        assert_eq!(
            configuration::user("consumer", &stored, &temp.context()).unwrap(),
            json!({})
        );
    }
}

#[test]
fn plugin_repeated_selection_of_absent_packages_keeps_limits_and_missing_edges() {
    let temp = Temp::new();
    temp.package("main", "1", json!({"dependencies":[{"name":"absent"}]}));
    let config = Configuration::from_value(
        json!({"system":{"plugins":[{"name":"absent"},{"name":"main"},{"name":"absent"}]}}),
    )
    .unwrap();
    let prepare = |limits| {
        Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            limits,
        )
    };
    let (stored, plan) = prepare(Limits::default()).unwrap();
    assert_eq!(
        stored.get(&["system", "plugins"]),
        config.get(&["system", "plugins"])
    );
    assert_eq!(plan.packages().count(), 1);
    assert_eq!(plan.unavailable_dependencies["main"], "absent");
    assert!(matches!(
        prepare(Limits {
            active_packages: 2,
            ..Limits::default()
        }),
        Err(Error::Limit("selected packages"))
    ));
}

#[test]
fn plugin_selected_version_ignores_unselected_and_superseded_package_resources() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1.2",
        json!({"runtime":{"kind":"process-v1","executable":"missing"}}),
    );
    temp.package(
        "main",
        "1.10",
        json!({"suggestions":[{"path":["logging","level"],"value":"info"}]}),
    );
    temp.package("broken", "1", json!({"dependencies":false}));
    temp.package("worker", "1", json!({"dependencies":[{"name":"main"}]}));
    temp.package(
        "pinned",
        "1",
        json!({"dependencies":[{"name":"main","version":"1.2"}]}),
    );
    let prepare = |name: &str| {
        let config =
            Configuration::from_value(json!({"system":{"plugins":[{"name":name}]}})).unwrap();
        Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default(),
        )
    };
    for name in ["main", "worker"] {
        let (config, plan) = prepare(name).unwrap();
        let main = plan.packages().next().unwrap();
        assert_eq!(main.name, "main");
        assert_eq!(main.version.to_string(), "1.10");
        assert_eq!(plan.packages().last().unwrap().name, name);
        assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
        main.verify().unwrap();
    }
    assert_eq!(prepare("absent").unwrap().1.packages().count(), 0);
    assert!(matches!(
        prepare("pinned"),
        Err(Error::Io(std::io::ErrorKind::NotFound))
    ));
    assert!(matches!(
        prepare("broken"),
        Err(Error::Manifest("dependencies"))
    ));
    // Explicit discovery still checks the entire catalog.
    assert!(matches!(
        Catalog::discover(&temp.0.join("plugins"), &Limits::default()),
        Err(Error::Manifest("dependencies"))
    ));
}

#[test]
fn plugin_selected_version_rejects_bad_latest_and_keeps_explicit_pins() {
    let temp = Temp::new();
    temp.package("data", "1.2", json!({}));
    temp.package(
        "data",
        "1.10",
        json!({"configuration":{"schema":"missing.json"}}),
    );
    temp.package("auto", "1", json!({"dependencies":[{"name":"data"}]}));
    temp.package(
        "pinned",
        "1",
        json!({"dependencies":[{"name":"data","version":"1.2"}]}),
    );
    let prepare = |name: &str| {
        let config =
            Configuration::from_value(json!({"system":{"plugins":[{"name":name}]}})).unwrap();
        Plan::prepare(
            &config,
            temp.context(),
            temp.0.clone(),
            BTreeMap::new(),
            Limits::default(),
        )
    };
    for name in ["data", "auto"] {
        assert!(matches!(
            prepare(name),
            Err(Error::Io(std::io::ErrorKind::NotFound))
        ));
    }
    let (_, plan) = prepare("pinned").unwrap();
    let chosen = plan.packages().next().unwrap();
    assert_eq!(chosen.version.to_string(), "1.2");
    temp.package("data", "1.2", json!({"suggestions":[]}));
    assert!(matches!(chosen.verify(),Err(Error::ChangedPackage(name)) if name=="data"));
}

#[test]
fn plugin_version_spelling_breaks_numeric_ties_before_loading_resources() {
    for winner_first in [false, true] {
        let temp = Temp::new();
        temp.package("main", "1.9", json!({}));
        temp.package("main", "1.010", json!({"dependencies":false}));
        temp.package(
            "main",
            "1.10",
            json!({"suggestions":[{"path":["logging","level"],"value":"info"}]}),
        );
        temp.package("worker", "1", json!({"dependencies":[{"name":"main"}]}));
        temp.package(
            "pinned",
            "1",
            json!({"dependencies":[{"name":"main","version":"01.010"}]}),
        );
        temp.package("healthy", "1", json!({}));
        let root = temp.0.join("plugins");
        // Arbitrary package paths must not decide a tie.
        let chosen = root.join(if winner_first { "a" } else { "z" });
        std::fs::rename(root.join("main-1.10"), &chosen).unwrap();
        let prepare = |name: &str| {
            let config =
                Configuration::from_value(json!({"system":{"plugins":[{"name":name}]}})).unwrap();
            Plan::prepare(
                &config,
                temp.context(),
                temp.0.clone(),
                BTreeMap::new(),
                Limits::default(),
            )
        };
        for target in ["main", "worker", "pinned"] {
            let (config, plan) = prepare(target).unwrap();
            let main = plan.packages().next().unwrap();
            assert_eq!(main.name, "main");
            assert_eq!(main.directory, chosen);
            assert_eq!(main.version, Version::parse("1.010").unwrap());
            assert_eq!(main.version.to_string(), "1.10");
            assert_eq!(plan.packages().last().unwrap().name, target);
            assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
            main.verify().unwrap();
        }
        let manifest = chosen.join("plugin.json");
        let mut invalid: Value =
            serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
        invalid["configuration"] = json!({"schema":"absent.json"});
        std::fs::write(manifest, serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert!(matches!(
            prepare("worker"),
            Err(Error::Io(std::io::ErrorKind::NotFound))
        ));
        assert_eq!(prepare("healthy").unwrap().1.packages().count(), 1);
        // Even a shadowed version cannot be declared twice with identical text.
        temp.package("main", "copy", json!({"version":"1.010"}));
        assert!(matches!(
            prepare("healthy"),
            Err(Error::Manifest("duplicate package version"))
        ));
    }
}

#[test]
fn plugin_version_spelling_preserves_selected_text_and_numeric_pin_comparisons() {
    let temp = Temp::new();
    for version in ["001.10", "1.010", "01.010"] {
        temp.package("main", version, json!({}));
    }
    let root = temp.0.join("plugins");
    let limits = Limits::default();
    let selected = |name: &str| {
        let packages = Catalog::configured(&root, &[name.to_owned()], &limits).unwrap();
        assert_eq!(packages.len(), 1);
        packages[0].version.to_string()
    };
    assert_eq!(selected("main"), "1.010");
    temp.package("main", "1.010.0", json!({}));
    assert_eq!(selected("main"), "1.010.0");
    temp.package("zero", "2.0", json!({}));
    temp.package("zero", "2.00", json!({}));
    assert_eq!(selected("zero"), "2.00");
    assert_eq!(
        Version::parse("2.00").unwrap(),
        Version::parse("02.0").unwrap()
    );
    assert_ne!(
        Version::parse("2.00").unwrap(),
        Version::parse("2.0.0").unwrap()
    );
    assert!(matches!(
        Catalog::discover(&root, &limits),
        Err(Error::Manifest("duplicate package version"))
    ));
}

#[test]
fn plugin_mixed_catalog_selects_legacy_only_when_required() {
    let temp = Temp::new();
    let root = temp.0.join("plugins");
    temp.package("healthy", "1", json!({}));
    temp.package("consumer", "1", json!({"dependencies":[{"name":"old"}]}));
    temp.package("client", "1", json!({"dependencies":[{"name":"archived"}]}));
    std::fs::create_dir_all(root.join("old-3/ebin")).unwrap();
    std::fs::create_dir_all(root.join("unversioned/ebin")).unwrap();
    std::fs::write(root.join("archived-1.2.ez"), b"opaque archive").unwrap();
    let limits = Limits::default();
    let selected = |target: &str| Catalog::configured(&root, &[target.to_owned()], &limits);
    assert_eq!(selected("healthy").unwrap()[0].name, "healthy");
    assert!(selected("absent").unwrap().is_empty());
    for target in ["old", "unversioned", "archived", "client", "consumer"] {
        assert!(
            matches!(selected(target), Err(Error::LegacyRuntimeUnsupported)),
            "{target}"
        );
    }
    assert!(matches!(
        Catalog::discover(&root, &limits),
        Err(Error::LegacyRuntimeUnsupported)
    ));
    let limited = Limits {
        catalog_entries: 5,
        active_packages: 5,
        ..limits
    };
    assert!(matches!(
        Catalog::configured(&root, &["healthy".into()], &limited),
        Err(Error::Limit("catalog entries"))
    ));
}

#[test]
fn plugin_mixed_catalog_ranks_legacy_versions_and_explicit_pins() {
    for archive in [false, true] {
        let temp = Temp::new();
        let root = temp.0.join("plugins");
        temp.package(
            "data-lib",
            "1.10",
            json!({"configuration":{"environment_prefix":"DATA_LIB"}}),
        );
        temp.package(
            "automatic",
            "1",
            json!({"dependencies":[{"name":"data-lib"}]}),
        );
        temp.package(
            "pinned",
            "1",
            json!({"dependencies":[{"name":"data-lib","version":"1.10"}]}),
        );
        let legacy = |version: &str| {
            if archive {
                std::fs::write(
                    root.join(format!("data-lib-{version}.ez")),
                    b"opaque archive",
                )
                .unwrap();
            } else {
                std::fs::create_dir_all(root.join(format!("data-lib-{version}/ebin"))).unwrap();
            }
        };
        let selected =
            |target: &str| Catalog::configured(&root, &[target.to_owned()], &Limits::default());
        legacy("1.2");
        legacy("01.10");
        if archive {
            legacy("1.10");
        }
        for name in ["data-lib", "automatic", "pinned"] {
            assert_eq!(selected(name).unwrap()[0].version.to_string(), "1.10");
        }
        legacy("1.11");
        for name in ["data-lib", "automatic"] {
            assert!(matches!(
                selected(name),
                Err(Error::LegacyRuntimeUnsupported)
            ));
        }
        assert_eq!(selected("pinned").unwrap()[0].version.to_string(), "1.10");
    }
}

#[test]
fn plugin_environment_alias_paths_keep_types_and_parent_precedence() {
    let schema = json!({
        "$schema":"http://json-schema.org/draft-04/schema#",
        "type":"object",
        "properties":{
            "log-level":{"type":"integer"},
            "log_level":{"type":"string"},
            "Limit":{"type":"integer"},
            "limit":{"type":"string"},
            "LIMIT":{"type":"integer"},
            "is-set":{"type":"boolean"},
            "is_set":{"type":"string"},
            "log":{"type":"object","properties":{"level":{"type":"integer"},"extra":{"type":"string"}}},
            "log__level":{"type":"string"},
            "log-data":{"type":"object","properties":{"level":{"type":"integer"}}},
            "log_data":{"type":"object","properties":{"level":{"type":"string"}}}
        }
    });
    let raw = json!({"log-level":8,"log_level":"old","retained":"yes"});
    let environment = BTreeMap::from([
        ("MAIN__LOG_LEVEL".into(), "007".into()),
        ("MAIN__LIMIT".into(), "004".into()),
        ("MAIN__IS_SET".into(), "false".into()),
        ("MAIN__LOG".into(), r#"{"level":1,"extra":"keep"}"#.into()),
        ("MAIN__LOG__LEVEL".into(), "003".into()),
        ("MAIN__LOG_DATA__LEVEL".into(), "009".into()),
    ]);
    assert_eq!(
        crate::configuration::plugin_checked(&raw, &schema, "MAIN", &environment, 1 << 20).unwrap(),
        json!({
            "retained":"yes","log-level":7,"log_level":"007",
            "Limit":4,"limit":"004","LIMIT":4,"is-set":false,"is_set":"false",
            "log":{"level":3,"extra":"keep"},"log__level":"003",
            "log-data":{"level":9},"log_data":{"level":"009"}
        })
    );
    let mut untagged = schema;
    untagged.as_object_mut().unwrap().remove("$schema");
    assert_eq!(
        crate::configuration::plugin_checked(&raw, &untagged, "MAIN", &environment, 1 << 20)
            .unwrap(),
        raw
    );
}

#[test]
fn plugin_environment_alias_invalid_sibling_stops_the_whole_override() {
    let schema = json!({
        "$schema":"http://json-schema.org/draft-04/schema#","type":"object",
        "properties":{
            "log-level":{"type":"integer","minimum":10},"log_level":{"type":"string"},
            "is-set":{"type":"boolean"},"is_set":{"type":"string"}
        }
    });
    let raw = json!({"retained":"yes"});
    for (name, value) in [("MAIN__LOG_LEVEL", "invalid"), ("MAIN__IS_SET", "off")] {
        let env = BTreeMap::from([(name.to_owned(), value.to_owned())]);
        assert!(matches!(
            crate::configuration::plugin_checked(&raw,&schema,"MAIN",&env,1 << 20),
            Err(crate::configuration::Error::Environment {name: actual}) if actual==name
        ));
    }
    let env = BTreeMap::from([("MAIN__LOG_LEVEL".into(), "7".into())]);
    assert!(crate::configuration::plugin_checked(&raw, &schema, "MAIN", &env, 1 << 20).is_err());
    assert_eq!(
        crate::configuration::plugin_checked(&raw, &schema, "OTHER", &env, 1 << 20).unwrap(),
        raw
    );
}

#[test]
fn plugin_environment_alias_hyphenated_package_and_manifest_prefixes() {
    let temp = Temp::new();
    let root = temp.0.join("plugins");
    let schema = json!({
        "$schema":"http://json-schema.org/draft-04/schema#","type":"object",
        "properties":{"step-count":{"type":"integer"}}
    });
    temp.package(
        "data-lib",
        "1",
        json!({"configuration":{"schema":"schema.json"}}),
    );
    temp.package(
        "main",
        "1",
        json!({"configuration":{"schema":"schema.json","environment_prefix":"Mixed-Prefix"}}),
    );
    for name in ["data-lib", "main"] {
        std::fs::write(
            root.join(format!("{name}-1/schema.json")),
            serde_json::to_vec(&schema).unwrap(),
        )
        .unwrap();
    }
    let config = Configuration::from_value(
        json!({"system":{"plugins":[{"name":"data-lib"},{"name":"main"}]}}),
    )
    .unwrap();
    let environment = BTreeMap::from([
        ("DATA_LIB__STEP_COUNT".into(), "+09".into()),
        ("Mixed_Prefix__STEP_COUNT".into(), "8".into()),
        ("Mixed-Prefix__STEP-COUNT".into(), "11".into()),
        ("MIXED_PREFIX__STEP_COUNT".into(), "12".into()),
    ]);
    let limits = Limits::default();
    for (name, expected) in [("data-lib", 9), ("main", 8)] {
        let packages = Catalog::configured(&root, &[name.to_owned()], &limits).unwrap();
        let checked = configuration::check(
            &packages[0],
            &config,
            &temp.context(),
            &environment,
            &limits,
        )
        .unwrap();
        assert_eq!(checked.os_checked, json!({"step-count":expected}));
        assert_eq!(checked.raw_user, json!({}));
    }
    for prefix in ["".to_owned(), "not.valid".to_owned(), "P".repeat(129)] {
        temp.package(
            "invalid",
            "1",
            json!({"configuration":{"environment_prefix":prefix}}),
        );
        assert!(matches!(
            Catalog::configured(&root, &["invalid".into()], &limits),
            Err(Error::Manifest("environment prefix"))
        ));
    }
}

fn captured_plugin_input(source: &str) -> Context {
    let temp = Temp::new();
    let path = temp.0.join("operator.config");
    std::fs::write(&path, source).unwrap();
    let snapshot = crate::configuration::application_input::Snapshot::capture(
        &[path],
        &temp.0,
        &temp.0,
        &Default::default(),
    )
    .unwrap();
    let mut context = (*temp.context()).clone();
    snapshot.apply(&mut context).unwrap();
    context
}

fn lookup_plugin_input(
    context: &Context,
    app: &str,
    path: &[&str],
) -> Result<Option<Value>, Error> {
    use configuration::Step;
    configuration::Checked {
        raw_user: json!({"request":101}),
        os_checked: json!({"request":101}),
        schema: json!({}),
    }
    .find(
        &["request"],
        &[
            Step::User,
            Step::Application { app, path },
            Step::Value(&json!(88)),
        ],
        context,
    )
}

#[test]
fn plugin_operator_environment_preserves_values_instead_of_falling_through() {
    let context = captured_plugin_input(
        r#"[{main, [{base_delay,13},{enabled,false},{label,<<"alpha">>},
        {scaling,0.25},{mode,passive},{nothing,null},{empty,[]},{windows,[1,2,3]},
        {mapping,#{tick=>9}},{missing_ref,{'$value',"$env(no_such)"}}]},
        {aecore,[{network_id,<<"ae_dev">>},{persist,false},{block_gas_limit,6000000}]}]."#,
    );
    for (app, key, expected) in [
        ("main", "base_delay", json!(13)),
        ("main", "enabled", json!(false)),
        ("main", "label", json!("alpha")),
        ("main", "scaling", json!(0.25)),
        ("main", "mode", json!("passive")),
        ("main", "nothing", Value::Null),
        ("main", "empty", json!([])),
        ("main", "windows", json!([1, 2, 3])),
        ("main", "mapping", json!({"tick":9})),
        ("main", "missing_ref", json!("undefined")),
        ("main", "other", json!(88)),
        ("aecore", "network_id", json!("ae_dev")),
        ("aecore", "persist", json!(false)),
        ("aecore", "block_gas_limit", json!(6000000)),
    ] {
        assert_eq!(
            lookup_plugin_input(&context, app, &[key]),
            Ok(Some(expected)),
            "{app}.{key}"
        );
    }
}

#[test]
fn plugin_operator_environment_expands_then_selects_ordered_properties() {
    use configuration::Step;
    let context = captured_plugin_input(
        r#"[{main,[{base_delay,13},{label,<<"alpha">>},
        {policy,[{tick,{'$value',"$env(base_delay)"}},{tick,42},{sub,[{floor,0}]}]},
        {alias,{'$value',"$env(policy)"}},{fragment,<<"prefix-$env(label)">>},
        {mapping,#{tick=>9}},{tuple_mismatch,[{tick,1,2},{tick,3}]},
        {unordered,[ignored,{<<"tick">>,99},{tick,7}]}]}]."#,
    );
    for (path, expected) in [
        (vec!["policy", "tick"], json!(13)),
        (vec!["policy", "sub", "floor"], json!(0)),
        (vec!["alias", "tick"], json!(13)),
        (vec!["fragment"], json!("prefix-alpha")),
        (vec!["mapping", "tick"], json!(88)),
        (vec!["policy", "other"], json!(88)),
        (vec!["unordered", "tick"], json!(7)),
    ] {
        assert_eq!(
            lookup_plugin_input(&context, "main", &path),
            Ok(Some(expected)),
            "{path:?}"
        );
    }
    assert_eq!(
        lookup_plugin_input(&context, "main", &["tuple_mismatch", "tick"]),
        Err(Error::Resolution)
    );
    let checked = configuration::Checked {
        raw_user: json!({}),
        os_checked: json!({}),
        schema: json!({}),
    };
    assert_eq!(
        checked.find(
            &["request"],
            &[
                Step::Value(&json!(91)),
                Step::Application {
                    app: "main",
                    path: &["tuple_mismatch", "tick"]
                }
            ],
            &context
        ),
        Ok(Some(json!(91)))
    );
    assert_eq!(
        checked.find(
            &["request"],
            &[
                Step::Application {
                    app: "main",
                    path: &["no_such"]
                },
                Step::Application {
                    app: "main",
                    path: &["base_delay"]
                }
            ],
            &context
        ),
        Ok(Some(json!(13)))
    );
}

#[test]
fn plugin_operator_environment_explicit_replacement_masks_the_whole_top_key() {
    let mut context = captured_plugin_input("[{main,[{policy,[{tick,13},{keep,7}]},{other,25}]}].");
    assert_eq!(
        lookup_plugin_input(&context, "main", &["policy"]),
        Ok(Some(json!([["tick", 13], ["keep", 7]])))
    );
    context
        .set("main".into(), "policy".into(), json!([["tick", 19]]))
        .unwrap();
    assert_eq!(
        lookup_plugin_input(&context, "main", &["policy", "tick"]),
        Ok(Some(json!(19)))
    );
    assert_eq!(
        lookup_plugin_input(&context, "main", &["policy", "keep"]),
        Ok(Some(json!(88)))
    );
    assert_eq!(
        lookup_plugin_input(&context, "main", &["other"]),
        Ok(Some(json!(25)))
    );
}

#[test]
fn plugin_operator_environment_unrepresentable_terms_are_errors_when_selected() {
    let context = captured_plugin_input(
        r#"[{main,[{collision,#{tick=>1,<<"tick">>=>2}},
        {nontext,<<255>>},{improper,[1|tail]},{ok_value,42}]}]."#,
    );
    for key in ["collision", "nontext", "improper"] {
        assert_eq!(
            lookup_plugin_input(&context, "main", &[key]),
            Err(Error::Resolution),
            "{key}"
        );
    }
    assert_eq!(
        lookup_plugin_input(&context, "main", &["ok_value"]),
        Ok(Some(json!(42)))
    );
}

fn write_plugin_descriptor(temp: &Temp, directory: &str, contents: &str) {
    let path = temp.0.join("plugins").join(directory);
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("plugin.json"), contents).unwrap();
}

#[test]
fn plugin_descriptor_selection_defers_only_identifiable_inactive_errors() {
    let temp = Temp::new();
    temp.package("main", "1.10", json!({}));
    temp.package("other", "1", json!({}));
    let root = temp.0.join("plugins");
    let limits = Limits::default();
    for (broken, error) in [
        ("{", "JSON"),
        ("", "JSON"),
        ("{} {}", "JSON"),
        ("null", "format"),
        (
            r#"{"name":"unused","version":"1","format":"unknown"}"#,
            "format",
        ),
        (
            r#"{"format":"aeternity-rust-plugin-v1","version":"1"}"#,
            "name",
        ),
        (
            r#"{"format":"aeternity-rust-plugin-v1","name":"unused"}"#,
            "version",
        ),
        (
            r#"{"format":"aeternity-rust-plugin-v1","name":"unused","version":"bad"}"#,
            "numeric version",
        ),
    ] {
        write_plugin_descriptor(&temp, "unused-1", broken);
        let selected =
            Catalog::configured(&root, &["main".into(), "other".into()], &limits).unwrap();
        assert_eq!(
            selected.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["main", "other"]
        );
        assert!(
            Catalog::configured(&root, &["absent".into()], &limits)
                .unwrap()
                .is_empty()
        );
        for names in [vec!["unused".into()], vec!["main".into(), "unused".into()]] {
            assert!(
                matches!(Catalog::configured(&root,&names,&limits),Err(Error::Manifest(reason)) if reason==error)
            );
        }
        assert!(
            matches!(Catalog::discover(&root,&limits),Err(Error::Manifest(reason)) if reason==error)
        );
    }
}

#[test]
fn plugin_descriptor_selection_follows_numeric_rank_and_dependency_pins() {
    let temp = Temp::new();
    temp.package("main", "1.10", json!({}));
    temp.package("worker", "1", json!({"dependencies":[{"name":"main"}]}));
    temp.package(
        "pinned",
        "1",
        json!({"dependencies":[{"name":"main","version":"1.10"}]}),
    );
    temp.package(
        "old",
        "1",
        json!({"dependencies":[{"name":"main","version":"1.2"}]}),
    );
    let root = temp.0.join("plugins");
    let selected = |name: &str| Catalog::configured(&root, &[name.to_owned()], &Limits::default());
    write_plugin_descriptor(&temp, "main-1.2", "{");
    write_plugin_descriptor(&temp, "main-1.010", "");
    write_plugin_descriptor(&temp, "unused-1", "{} {}");
    for name in ["main", "worker", "pinned"] {
        let packages = selected(name).unwrap();
        assert_eq!(packages[0].version.to_string(), "1.10");
        assert_eq!(packages.last().unwrap().name, name);
        packages[0].verify().unwrap();
    }
    assert!(matches!(selected("old"), Err(Error::Manifest("JSON"))));
    write_plugin_descriptor(&temp, "main-1.11", "{}");
    for name in ["main", "worker"] {
        assert!(matches!(selected(name), Err(Error::Manifest("format"))));
    }
    assert_eq!(selected("pinned").unwrap()[0].version.to_string(), "1.10");
    // Repairing the next version re-enables automatic selection on a fresh scan.
    temp.package("main", "1.11", json!({}));
    assert_eq!(selected("worker").unwrap()[0].version.to_string(), "1.11");
}

#[test]
fn plugin_descriptor_selection_preserves_ties_limits_and_ambiguity_errors() {
    let temp = Temp::new();
    temp.package("warm", "1", json!({}));
    temp.package("main", "1.010", json!({}));
    temp.package("worker", "1", json!({"dependencies":[{"name":"main"}]}));
    write_plugin_descriptor(&temp, "main-1.10", "{");
    let root = temp.0.join("plugins");
    let limits = Limits::default();
    let selected = |name: &str| Catalog::configured(&root, &[name.to_owned()], &limits);
    assert_eq!(selected("warm").unwrap().len(), 1);
    for name in ["worker", "main"] {
        assert!(matches!(selected(name), Err(Error::Manifest("JSON"))));
    }
    let bounded = Limits {
        manifest_bytes: 256,
        ..Default::default()
    };
    write_plugin_descriptor(&temp, "unused-2", &"x".repeat(257));
    assert!(matches!(
        Catalog::configured(&root, &["warm".into()], &bounded),
        Err(Error::Limit("package file bytes"))
    ));
    write_plugin_descriptor(&temp, "unused-2", r#"{"name":"different"}"#);
    assert!(matches!(selected("warm"), Err(Error::Manifest("format"))));
    write_plugin_descriptor(&temp, "unused-2", r#"{"version":"02"}"#);
    assert!(matches!(selected("warm"), Err(Error::Manifest("format"))));
    write_plugin_descriptor(&temp, "unused-2", "{}");
    write_plugin_descriptor(&temp, "unversioned", "[");
    assert!(matches!(selected("warm"), Err(Error::Manifest("JSON"))));
    // A second valid descriptor claiming the same exact identity is ambiguous.
    write_plugin_descriptor(
        &temp,
        "unversioned",
        r#"{"format":"aeternity-rust-plugin-v1","name":"main","version":"1.10"}"#,
    );
    assert!(matches!(
        selected("warm"),
        Err(Error::Manifest("duplicate package version"))
    ));
}

fn prepare_optional_plugins(temp: &Temp, names: &[&str]) -> Result<(Configuration, Plan), Error> {
    let entries: Vec<_> = names.iter().map(|n| json!({"name":n})).collect();
    let input = Configuration::from_value(json!({"system":{"plugins":entries}})).unwrap();
    Plan::prepare(
        &input,
        temp.context(),
        temp.0.clone(),
        BTreeMap::new(),
        Limits::default(),
    )
}

#[test]
fn plugin_optional_application_distinguishes_direct_discovery_from_activation() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({
            "dependencies":[{"name":"missing","version":"2"}],
            "optional_applications":["missing","missing","unrelated"],
            "suggestions":[{"path":["logging","level"],"value":"info"}]
        }),
    );
    temp.package("unrelated", "1", json!({}));
    // The original plugin loader still requires every unlisted direct dependency.
    assert!(
        matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::Missing(name)) if name=="missing")
    );
    for names in [["main", "missing"], ["missing", "main"]] {
        let (config, plan) = prepare_optional_plugins(&temp, &names).unwrap();
        assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
        assert_eq!(plan.packages().count(), 1);
        let main = plan.packages().next().unwrap();
        assert_eq!(main.name, "main");
        assert_eq!(
            main.dependencies,
            [("missing".to_string(), Some(Version::parse("2").unwrap()))]
        );
    }
    let limits = Limits::default();
    let catalog = Catalog::discover(&temp.0.join("plugins"), &limits).unwrap();
    assert_eq!(catalog.resolve(&["main".into()], &limits).unwrap().len(), 1);
    assert!(
        matches!(catalog.resolve(&["missing".into()],&limits),Err(Error::Missing(name)) if name=="missing")
    );
    // Availability makes a pin binding again. An optional declaration cannot
    // turn a version mismatch into a missing package.
    temp.package("missing", "1", json!({}));
    assert!(
        matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::VersionConflict(name)) if name=="missing")
    );
    temp.package("missing", "2", json!({}));
    let (_, plan) = prepare_optional_plugins(&temp, &["main"]).unwrap();
    assert_eq!(
        plan.packages().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["missing", "main"]
    );
}

#[test]
fn plugin_optional_application_resolves_against_staged_names_for_plan_suggestions() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({
            "dependencies":[{"name":"library"}],
            "suggestions":[{"path":["logging","level"],"value":"debug"}]
        }),
    );
    temp.package(
        "library",
        "1",
        json!({
            "dependencies":[{"name":"extra"}],
            "optional_applications":["extra"],
            "suggestions":[{"path":["logging","level"],"value":"info"}]
        }),
    );
    let (config, plan) = prepare_optional_plugins(&temp, &["main"]).unwrap();
    assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
    assert!(plan.unavailable_dependencies.is_empty());
    assert!(
        matches!(prepare_optional_plugins(&temp,&["main","library"]),Err(Error::Missing(name)) if name=="extra")
    );
    temp.package(
        "extra",
        "1",
        json!({"dependencies":[{"name":"unavailable"}]}),
    );
    let (config, plan) = prepare_optional_plugins(&temp, &["main"]).unwrap();
    assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
    assert_eq!(plan.packages().count(), 2);
    let (config, plan) =
        prepare_optional_plugins(&temp, &["main", "extra", "unavailable"]).unwrap();
    assert_eq!(config.get(&["logging", "level"]), None);
    for name in ["extra", "library", "main"] {
        assert_eq!(
            plan.unavailable_dependencies.get(name).map(String::as_str),
            Some("unavailable")
        );
    }
}

#[test]
fn plugin_optional_application_validates_only_selected_metadata_and_keeps_limits() {
    let temp = Temp::new();
    temp.package("healthy", "1", json!({}));
    let root = temp.0.join("plugins");
    for (invalid, reason) in [
        (json!("bad"), "optional applications"),
        (json!(null), "optional applications"),
        (json!([1]), "optional application name"),
        (json!([""]), "package name"),
    ] {
        temp.package("main", "1", json!({"optional_applications":invalid}));
        assert_eq!(
            prepare_optional_plugins(&temp, &["healthy"])
                .unwrap()
                .1
                .packages()
                .count(),
            1
        );
        assert!(
            matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::Manifest(message)) if message==reason)
        );
        assert!(
            matches!(Catalog::discover(&root,&Limits::default()),Err(Error::Manifest(message)) if message==reason)
        );
    }
    let limits = Limits {
        dependency_edges: 1,
        ..Default::default()
    };
    temp.package(
        "main",
        "1",
        json!({"optional_applications":["unused","unused"]}),
    );
    assert!(matches!(
        Catalog::configured(&root, &["main".into()], &limits),
        Err(Error::Limit("optional applications"))
    ));
    temp.package("main","1",json!({"dependencies":[{"name":"extra"},{"name":"missing"}],"optional_applications":["extra"]}));
    assert!(matches!(
        Catalog::configured(&root, &["main".into()], &limits),
        Err(Error::Limit("dependency edges"))
    ));
}

#[test]
fn plugin_host_application_skips_unversioned_packages_but_keeps_declared_edges() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({
            "dependencies":[{"name":"kernel"},{"name":"stdlib"},{"name":"kernel"}],
            "suggestions":[{"path":["logging","level"],"value":"info"}]
        }),
    );
    // Finding a bundle of the same name must not make it a plugin dependency.
    for name in ["kernel", "stdlib"] {
        temp.package(name, "1", json!({"dependencies":false}));
    }
    let (config, plan) = prepare_optional_plugins(&temp, &["main"]).unwrap();
    assert_eq!(config.get(&["logging", "level"]), Some(&json!("info")));
    assert_eq!(plan.packages().count(), 1);
    let main = plan.packages().next().unwrap();
    assert_eq!(main.name, "main");
    assert_eq!(
        main.dependencies,
        [
            ("kernel".into(), None),
            ("stdlib".into(), None),
            ("kernel".into(), None)
        ]
    );
    assert!(plan.unavailable_dependencies.is_empty());
    // Explicitly configured roots still undergo ordinary validation.
    assert!(matches!(
        prepare_optional_plugins(&temp, &["kernel"]),
        Err(Error::Manifest("dependencies"))
    ));
}

#[test]
fn plugin_host_application_keeps_real_missing_failures_and_versioned_dependencies() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"kernel"},{"name":"missing"},{"name":"stdlib"}]}),
    );
    assert!(
        matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::Missing(name))if name=="missing")
    );
    let (_, plan) = prepare_optional_plugins(&temp, &["main", "missing"]).unwrap();
    assert_eq!(
        plan.unavailable_dependencies
            .get("main")
            .map(String::as_str),
        Some("missing")
    );

    // Pins explicitly request a package version. Neither casing nor a
    // similar name creates a new application supplied by the host.
    for name in ["Kernel", "stdlib_tools"] {
        temp.package(
            "main",
            "1",
            json!({"dependencies":[{"name":"kernel"},{"name":name}]}),
        );
        assert!(
            matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::Missing(missing))if missing==name)
        );
    }
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"stdlib"},{"name":"kernel","version":"2"}]}),
    );
    assert!(
        matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::Missing(name))if name=="kernel")
    );
    temp.package("kernel", "1", json!({}));
    assert!(
        matches!(prepare_optional_plugins(&temp,&["main"]),Err(Error::VersionConflict(name))if name=="kernel")
    );
    temp.package("kernel", "2", json!({}));
    let (_, plan) = prepare_optional_plugins(&temp, &["main"]).unwrap();
    assert_eq!(
        plan.packages()
            .map(|p| (p.name.as_str(), p.version.to_string()))
            .collect::<Vec<_>>(),
        [("kernel", "2".into()), ("main", "1".into())]
    );
}

#[test]
fn plugin_host_application_counts_all_edges_in_the_resolved_graph() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"kernel"},{"name":"helper"}]}),
    );
    temp.package("helper", "1", json!({"dependencies":[{"name":"stdlib"}]}));
    let root = temp.0.join("plugins");
    let mut limits = Limits {
        dependency_edges: 2,
        ..Default::default()
    };
    let catalog = Catalog::discover(&root, &limits).unwrap();
    let names = ["main".into()];
    assert!(matches!(
        catalog.resolve(&names, &limits),
        Err(Error::Limit("dependency edges"))
    ));
    assert!(matches!(
        catalog.resolve_configured(&names, &limits),
        Err(Error::Limit("dependency edges"))
    ));
    limits.dependency_edges = 3;
    for packages in [
        catalog.resolve(&names, &limits).unwrap(),
        catalog.resolve_configured(&names, &limits).unwrap(),
    ] {
        assert_eq!(
            packages.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["helper", "main"]
        );
    }
}

#[test]
fn plugin_missing_dependencies_groups_shared_and_optional_direct_names() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({
            "dependencies":[{"name":"kernel"},{"name":"zebra"},{"name":"alpha"},{"name":"zebra"}],
            "optional_applications":["zebra","alpha"]
        }),
    );
    temp.package(
        "worker",
        "1",
        json!({"dependencies":[{"name":"middling"},{"name":"alpha"},{"name":"stdlib"}]}),
    );
    let failure = |names: &[&str]| {
        let error = prepare_optional_plugins(&temp, names).err().unwrap();
        format!("{error:?}")
    };
    for roots in [
        &["main", "worker"][..],
        &["worker", "main"],
        &["main", "absent", "worker"],
    ] {
        assert_eq!(
            failure(roots),
            r#"MissingDependencies(["alpha", "middling", "zebra"])"#
        );
    }
    assert_eq!(
        failure(&["main"]),
        r#"MissingDependencies(["alpha", "zebra"])"#
    );
    // Naming an absent package defers it to startup. Having the package
    // installed removes it from the report as well.
    let remaining = r#"MissingDependencies(["middling", "zebra"])"#;
    assert_eq!(failure(&["main", "alpha", "worker"]), remaining);
    temp.package("alpha", "1", json!({}));
    assert_eq!(failure(&["main", "worker"]), remaining);
    assert!(matches!(
        prepare_optional_plugins(&temp, &["main"]),
        Err(Error::Missing(name)) if name == "zebra"
    ));
}

#[test]
fn plugin_missing_dependencies_limits_selection_to_configured_roots() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"library"},{"name":"zebra"},{"name":"alpha"}]}),
    );
    temp.package(
        "library",
        "1",
        json!({"dependencies":[{"name":"hidden"},{"name":"zebra"}]}),
    );
    for (roots, expected) in [
        (&["main"][..], r#"MissingDependencies(["alpha", "zebra"])"#),
        (
            &["main", "library"],
            r#"MissingDependencies(["alpha", "hidden", "zebra"])"#,
        ),
    ] {
        let error = prepare_optional_plugins(&temp, roots).err().unwrap();
        assert_eq!(format!("{error:?}"), expected);
    }
    assert!(matches!(
        prepare_optional_plugins(&temp, &["main", "zebra"]),
        Err(Error::Missing(name)) if name == "alpha"
    ));
    for name in ["alpha", "zebra"] {
        temp.package(name, "1", json!({}));
    }
    let (_, plan) = prepare_optional_plugins(&temp, &["main"]).unwrap();
    for name in ["library", "main"] {
        assert_eq!(
            plan.unavailable_dependencies.get(name).map(String::as_str),
            Some("hidden")
        );
    }
}

#[test]
fn plugin_missing_dependencies_respects_edge_limits_pins_and_strict_resolution() {
    let temp = Temp::new();
    temp.package(
        "main",
        "1",
        json!({"dependencies":[{"name":"zebra"},{"name":"alpha"},{"name":"zebra"},{"name":"kernel","version":"1"}]}),
    );
    let root = temp.0.join("plugins");
    let names = ["main".to_owned()];
    let limits = Limits {
        dependency_edges: 3,
        ..Default::default()
    };
    assert!(matches!(
        Catalog::configured(&root, &names, &limits),
        Err(Error::Limit("dependency edges"))
    ));
    let limits = Limits {
        dependency_edges: 4,
        ..Default::default()
    };
    let error = Catalog::configured(&root, &names, &limits).err().unwrap();
    assert_eq!(
        format!("{error:?}"),
        r#"MissingDependencies(["alpha", "kernel", "zebra"])"#
    );
    let catalog = Catalog::discover(&root, &limits).unwrap();
    assert!(matches!(
        catalog.resolve(&names, &limits),
        Err(Error::Missing(name)) if name == "zebra"
    ));
}
