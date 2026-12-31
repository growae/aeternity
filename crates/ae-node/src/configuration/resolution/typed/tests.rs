use super::*;
use crate::configuration::{
    application_input::{Environment, parse_term},
    http::startup,
};
use serde_json::json;

fn captured_context(settings: &[(&str, &str, &str)]) -> Context {
    let mut context = Context::new(Directories {
        home: "/fixed-setup-home".into(),
        data: "/fixed-setup-data".into(),
        log: "/fixed-setup-log".into(),
    })
    .unwrap();
    let mut environment = Environment::default();
    for (app, key, value) in settings {
        environment = environment
            .with_arguments(app, &[vec![(*key).into(), (*value).into()]])
            .unwrap();
    }
    context.set_operator_environment(Arc::new(environment));
    context
}

#[test]
fn captured_peer_password_preserves_setup_bytes_and_empty_default() {
    assert!(peer_password(&captured_context(&[])).unwrap().is_empty());
    for (term, expected) in [
        ("<<>>", &b""[..]),
        ("<<255,0>>", &[255, 0]),
        (r#""sample""#, b"sample"),
        ("[65, [66], <<67>>]", b"ABC"),
        (r#"<<"$DATA_DIR/item">>"#, b"/demo/item"),
    ] {
        let ctx = captured_context(&[
            ("setup", "data_dir", r#""/demo""#),
            ("aecore", "peer_password", term),
        ]);
        assert_eq!(peer_password(&ctx).unwrap(), expected);
    }
}

fn native(value: &Value) -> Term {
    if let Some(s) = value["atom"].as_str() {
        return Term::Atom(s.into());
    }
    if let Some(s) = value["integer"].as_str() {
        return Term::Integer(s.parse().unwrap());
    }
    if let Some(s) = value["string"].as_str() {
        return Term::List(
            s.chars()
                .map(|c| Term::Integer(u32::from(c).into()))
                .collect(),
        );
    }
    if let Some(s) = value["binary_hex"].as_str() {
        return value::binary(hex::decode(s).unwrap());
    }
    if let Some(s) = value["float_bits_hex"].as_str() {
        return Term::Float(u64::from_str_radix(s, 16).unwrap());
    }
    if let Some(v) = value["list"].as_array() {
        return Term::List(v.iter().map(native).collect());
    }
    if let Some(v) = value["tuple"].as_array() {
        return Term::Tuple(v.iter().map(native).collect());
    }
    if let Some(v) = value["map"].as_array() {
        return Term::Map(v.iter().map(|v| (native(&v[0]), native(&v[1]))).collect());
    }
    if let Some(v) = value["improper_list"].as_object() {
        return Term::Improper(
            v["head"].as_array().unwrap().iter().map(native).collect(),
            Box::new(native(&v["tail"])),
        );
    }
    if let Some(v) = value["bitstring"].as_object() {
        return Term::Bits {
            bytes: hex::decode(v["bytes_hex"].as_str().unwrap()).unwrap(),
            length: v["bits"].as_u64().unwrap() as usize,
        };
    }
    if let Some(v) = value["external_fun"].as_array() {
        return Term::ExternalFun {
            module: v[0].as_str().unwrap().into(),
            function: v[1].as_str().unwrap().into(),
            arity: v[2].as_u64().unwrap() as u8,
        };
    }
    panic!("unknown captured term {value}");
}
fn ok(term: Term) -> Term {
    Term::Tuple(vec![Term::Atom("ok".into()), term])
}
fn actual(context: &Context, request: &Value) -> Result<Term, Error> {
    let app = request["app"].as_str().unwrap();
    let key = request["key"].as_str().unwrap();
    let mut state = State::new(context)?;
    let raw = context
        .operator_environment()
        .unwrap()
        .get(app, key)
        .unwrap();
    let keyed = request["op"] == "keyed";
    let visited = if keyed {
        vec![Visit::Setting(key.into())]
    } else {
        Vec::new()
    };
    let term = state.expand(app, raw, &visited, 0)?;
    if keyed {
        return Ok(term);
    }
    if request["op"] != "path" {
        return Ok(ok(term));
    }
    let path = request["path"]
        .as_array()
        .unwrap()
        .iter()
        .skip(1)
        .map(|v| v.as_str().unwrap())
        .collect::<Vec<_>>();
    Ok(lookup(&term, &path)?.map_or_else(|| Term::Atom("undefined".into()), |v| ok(v.clone())))
}
#[test]
fn original_typed_setup_values_scopes_and_error_classes_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/operator_http/typed_setup.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 16);
    let mut calls = 0;
    for row in rows {
        let mut context = captured_context(&[]);
        let mut environment = Environment::default();
        for setting in row["settings"].as_array().unwrap() {
            let term = native(&setting["value"]);
            let source = value::literal(&term).unwrap();
            assert_eq!(parse_term(&format!("{source}.")).unwrap(), term);
            let key = value::literal(&Term::Atom(setting["key"].as_str().unwrap().into())).unwrap();
            environment = environment
                .with_arguments(setting["app"].as_str().unwrap(), &[vec![key, source]])
                .unwrap();
        }
        context.set_operator_environment(Arc::new(environment));
        if let Some(names) = row["known_atoms"].as_array() {
            for name in names {
                context.intern(name.as_str().unwrap().into()).unwrap();
            }
        }
        if let Some(names) = row["unknown_atoms"].as_array() {
            let state = State::new(&context).unwrap();
            for name in names {
                assert!(!state.atoms.contains(name.as_str().unwrap()));
            }
        }
        for (request, expected) in row["requests"]
            .as_array()
            .unwrap()
            .iter()
            .zip(row["expected"].as_array().unwrap())
        {
            calls += 1;
            match actual(&context, request) {
                Ok(value) => {
                    assert_eq!(expected["kind"], "return", "{} {request}", row["id"]);
                    assert_eq!(value, native(&expected["value"]), "{} {request}", row["id"]);
                }
                Err(Error::SetupCycle(key)) => {
                    let reason = Term::Tuple(vec![
                        Term::Atom("error".into()),
                        Term::Tuple(vec![Term::Atom("loop_detected".into()), Term::Atom(key)]),
                    ]);
                    let (class, reason) = if request["op"] == "keyed" {
                        ("error", reason)
                    } else {
                        (
                            "throw",
                            Term::Tuple(vec![Term::Atom("___SETUP_THROW___".into()), reason]),
                        )
                    };
                    assert_eq!(expected["kind"], "exception");
                    assert_eq!(expected["class"], class);
                    assert_eq!(native(&expected["reason"]), reason);
                }
                Err(Error::Setup(_)) => {
                    assert_eq!(expected["kind"], "exception");
                    assert_eq!(expected["class"], "error");
                    assert_eq!(native(&expected["reason"]), Term::Atom("badarg".into()));
                }
                Err(error) => panic!("{} {request}: {error}", row["id"]),
            }
        }
    }
    assert_eq!(calls, 31);
}
#[test]
fn operator_listener_routes_preserve_defaults_and_explicit_precedence() {
    let mut context = captured_context(&[
        ("aehttp", "chosen_port", "0"),
        (
            "aehttp",
            "external",
            "[{<<\"port\">>,9},{port,{'$value',\"$env(chosen_port)\"}},{port,8},{acceptors,1}]",
        ),
        ("aehttp", "internal", "[{port,0},{acceptors,2}]"),
        ("aehttp", "rosetta", "[{port,0},{acceptors,3}]"),
        ("aehttp", "rosetta_offline", "[{port,0},{acceptors,4}]"),
        (
            "aehttp",
            "http",
            "[{websocket,[{listen_address,{'$binary',\"$env(address)\"}}]}]",
        ),
        ("aehttp", "address", "\"127.0.0.1\""),
        (
            "aehttp",
            "channel",
            "[{websocket,[{port,0},{handlers,5},{acceptors,99},{listen_address,<<\"127.0.0.2\">>}]}]",
        ),
        ("aehttp", "protocol_options", "[{max_skip_body_length,42}]"),
    ]);
    let configuration = Configuration { value: json!({}) };
    let resolved = configuration.resolve(&context).unwrap();
    let http = startup::Startup::resolve(&resolved).unwrap();
    for (i, endpoint) in http.endpoints.iter().enumerate() {
        assert_eq!(endpoint.port, 0);
        assert_eq!(endpoint.acceptors, i + 1);
        assert_eq!(endpoint.address.to_string(), "127.0.0.1");
    }
    assert_eq!(http.max_skip_body_length, 42);
    let channel = startup::channel::Startup::resolve(&resolved).unwrap();
    assert_eq!((channel.port, channel.acceptors), (json!(0), json!(5)));
    assert_eq!(channel.address.to_string(), "127.0.0.2");
    assert_eq!(channel.max_skip_body_length, 42);
    context
        .set(
            "aehttp".into(),
            "external".into(),
            json!([["port", 17], ["acceptors", 6]]),
        )
        .unwrap();
    let embedded = startup::Startup::resolve(&configuration.resolve(&context).unwrap()).unwrap();
    assert_eq!(
        (
            embedded.endpoints[0].port.clone(),
            embedded.endpoints[0].acceptors.clone()
        ),
        (json!(17), json!(6))
    );
    let configuration = Configuration {
        value: json!({"http":{"external":{"port":19,"acceptors":7,"listen_address":"127.0.0.3"}},"websocket":{"channel":{"acceptors":8}}}),
    };
    let resolved = configuration.resolve(&context).unwrap();
    let user = startup::Startup::resolve(&resolved).unwrap();
    assert_eq!(
        (
            user.endpoints[0].port.clone(),
            user.endpoints[0].acceptors.clone()
        ),
        (json!(19), json!(7))
    );
    assert_eq!(user.endpoints[0].address.to_string(), "127.0.0.3");
    assert_eq!(
        startup::channel::Startup::resolve(&resolved)
            .unwrap()
            .acceptors,
        8
    );
    let empty = captured_context(&[]);
    let empty_config = Configuration { value: json!({}) };
    assert_eq!(
        startup::Startup::resolve(&empty_config.resolve(&empty).unwrap())
            .unwrap()
            .endpoints[0]
            .port,
        3013
    );
}
#[test]
fn operator_whole_value_errors_do_not_override_prior_configuration() {
    let context = captured_context(&[
        ("aehttp", "loop", "<<\"$env(loop)\">>"),
        (
            "aehttp",
            "external",
            "[{port,0},{acceptors,1},{unused,<<\"$env(loop)\">>}]",
        ),
    ]);
    assert!(matches!(
        application_path(&context, "aehttp", &["external", "port"]),
        Err(Error::SetupCycle(_))
    ));
    let configuration = Configuration {
        value: json!({"http":{"external":{"port":0,"acceptors":1}}}),
    };
    assert!(startup::Startup::resolve(&configuration.resolve(&context).unwrap()).is_ok());
    for term in ["'127.0.0.1'", "\"127.0.0.1\"", "{'$string',\"$env(ip)\"}"] {
        let input = format!("[{{websocket,[{{listen_address,{term}}}]}}]");
        let context = captured_context(&[
            ("aehttp", "ip", "<<\"127.0.0.1\">>"),
            ("aehttp", "http", &input),
        ]);
        assert!(
            application_path(&context, "aehttp", &["http", "websocket", "listen_address"]).is_err()
        );
    }
    let context = captured_context(&[
        ("aehttp", "external", "#{port=>1}"),
        ("aehttp", "internal", "[{port,1,extra},{port,2}]"),
    ]);
    assert_eq!(
        application_path(&context, "aehttp", &["external", "port"]).unwrap(),
        None
    );
    assert_eq!(
        application_path(&context, "aehttp", &["internal", "port"]),
        Err(Error::Lookup)
    );
    let context = captured_context(&[
        ("aehttp", "'$setup_vars'", "[{[key],{value,7}}]"),
        ("aehttp", "external", "[{port,{'$value',[36,key]}}]"),
    ]);
    assert_eq!(
        application_path(&context, "aehttp", &["external", "port"]).unwrap(),
        Some(json!(7))
    );
    let context = captured_context(&[("aehttp", "external", "[{port,7}|tail]")]);
    assert_eq!(
        application_path(&context, "aehttp", &["external", "port"]).unwrap(),
        Some(json!(7))
    );
    assert_eq!(
        application_path(&context, "aehttp", &["external", "acceptors"]),
        Err(Error::Lookup)
    );
}
#[test]
fn typed_expansion_refusal_is_bounded_and_keeps_snapshot() {
    let mut context = captured_context(&[(
        "aehttp",
        "external",
        "[{port,0},{unused,<<\"$BIG$BIG$BIG$BIG$BIG$BIG$BIG$BIG$BIG$BIG\">>}]",
    )]);
    let before = context
        .operator_environment()
        .unwrap()
        .applications()
        .clone();
    context
        .set_global_variables(vec![
            Definition::new(
                "BIG".into(),
                Variable::Literal(Value::String("x".repeat(1 << 20))),
            )
            .unwrap(),
        ])
        .unwrap();
    assert_eq!(
        application_path(&context, "aehttp", &["external", "port"]),
        Err(Error::Limit)
    );
    assert_eq!(
        context.operator_environment().unwrap().applications(),
        &before
    );
    let context = captured_context(&[
        (
            "aehttp",
            "'$setup_vars'",
            "[{\"CALL\",{apply,example,module,[]}}]",
        ),
        ("aehttp", "external", "[{port,{'$value',\"$CALL\"}}]"),
    ]);
    assert_eq!(
        application_path(&context, "aehttp", &["external", "port"]),
        Err(Error::UnsupportedExpansion(
            "dynamic Erlang setup apply callback"
        ))
    );
}
