use super::*;
use ae_sync::chain::pow::{configuration as mining, producer};
use ae_types::AccountPublicKey;
use num_bigint::BigInt;

fn number(v: &BigInt) -> Value {
    serde_json::from_str(&v.to_string()).unwrap()
}
fn definition(m: &mining::Miner, bits: &BigInt) -> Value {
    json!({"executable":m.executable,"extra_args":m.extra_args,"executable_group":m.executable_group,"hex_encoded_header":m.hex_encoded_header,"repeats":number(&m.repeats),"edge_bits":number(bits),"addressed_instances":m.addressed_instances.as_ref().map(|ids|ids.iter().map(number).collect::<Vec<_>>())})
}
#[test]
fn application_miner_tuples_match_native_selection_guards_order_and_instances() {
    let rows: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_application_miners.json")).unwrap();
    let mut accepted = 0;
    assert_eq!(rows.as_array().unwrap().len(), 26);
    for row in rows.as_array().unwrap() {
        let cfg = Configuration::from_value(json!({"mining":{"cuckoo":row["user"]}})).unwrap();
        let mut ctx = context();
        if !row["sys"].is_null() {
            ctx.set("aecore".into(), "aec_mining".into(), row["sys"].clone())
                .unwrap();
        }
        let resolved = cfg.resolve(&ctx).unwrap();
        let result = resolved.mining(&Default::default());
        if row["check"]["status"] != "ok"
            || row["result"]["status"] != "ok"
            || row["graph"]["status"] != "ok"
        {
            assert!(result.is_err(), "{row}");
            continue;
        }
        let parsed = result.unwrap_or_else(|e| panic!("{e:?}: {row}"));
        assert_eq!(number(&parsed.edge_bits), row["graph"]["value"]);
        let configs: Vec<_> = parsed
            .miners
            .iter()
            .map(|m| definition(m, &parsed.edge_bits))
            .collect();
        assert_eq!(json!(configs), row["result"]["configs"], "{row}");
        let instances: Vec<_> = parsed.instances().unwrap().iter().map(|i| json!({"id":i.native_id,"device":i.device.as_ref().map(number),"state":"available","config":definition(&parsed.miners[i.configuration_index],&parsed.edge_bits)})).collect();
        assert_eq!(json!(instances), row["result"]["instances"], "{row}");
        accepted += 1;
    }
    assert_eq!(accepted, 12);
}

#[test]
fn captured_application_miners_expand_and_prepare_exact_external_worker_configuration() {
    use std::sync::Arc;
    let cfg = Configuration::empty();
    let mut ctx = context();
    ctx.set("aecore".into(), "exec".into(), json!("selected"))
        .unwrap();
    ctx.set(
        "aecore".into(),
        "aec_mining".into(),
        json!([
            15,
            [
                [
                    "$env(exec)",
                    "--first  $HOME\tlast",
                    true,
                    3,
                    [2, 0, 2],
                    "aecuckooprebuilt"
                ],
                ["ordinary", "", false, 2, null, "aecuckoo"]
            ]
        ]),
    )
    .unwrap();
    let snapshot = cfg.capture(Arc::new(ctx.clone())).unwrap();
    ctx.set("aecore".into(), "aec_mining".into(), json!([29, []]))
        .unwrap();
    let fallback = mining::System {
        edge_bits: 17.into(),
        miners: vec![mining::Miner::new("fallback".into())],
    };
    let parsed = snapshot.resolved().mining(&fallback).unwrap();
    assert_eq!(parsed.edge_bits, 15.into());
    let prepared = parsed
        .prepare(
            &mining::Directories {
                cuckoo: Some("/miners".into()),
                prebuilt: Some("/prebuilt".into()),
            },
            Default::default(),
            producer::mining::Config::new(AccountPublicKey([1; 32])),
        )
        .unwrap();
    assert_eq!(prepared.config.edge_bits.get(), 15);
    assert_eq!(
        prepared
            .instances
            .iter()
            .map(|i| i.native_id)
            .collect::<Vec<_>>(),
        vec![3, 2, 1, 0]
    );
    assert_eq!(
        prepared
            .instances
            .iter()
            .map(|i| i.device.clone())
            .collect::<Vec<_>>(),
        vec![Some(2.into()), Some(0.into()), Some(2.into()), None]
    );
    for worker in &prepared.config.instances[..3] {
        let external = worker.external.as_ref().unwrap();
        assert_eq!(worker.repeats, 3);
        assert_eq!(external.executable, PathBuf::from("/prebuilt/selected"));
        assert_eq!(external.directory, PathBuf::from("/prebuilt"));
        assert_eq!(
            external.extra_args,
            vec![
                std::ffi::OsString::from("--first"),
                std::ffi::OsString::from("/release\tlast")
            ]
        );
        assert!(external.hex_header);
    }
    let ordinary = &prepared.config.instances[3];
    assert_eq!(ordinary.repeats, 2);
    assert_eq!(
        ordinary.external.as_ref().unwrap().executable,
        PathBuf::from("/miners/ordinary")
    );
    assert!(!ordinary.external.as_ref().unwrap().hex_header);
    assert!(
        cfg.resolve(&ctx)
            .unwrap()
            .mining(&fallback)
            .unwrap()
            .miners
            .is_empty()
    );
    ctx.remove("aecore", "aec_mining");
    assert_eq!(
        cfg.resolve(&ctx).unwrap().mining(&fallback).unwrap().miners,
        fallback.miners
    );
}

fn operator(overrides: &[&str]) -> Context {
    use ae_node::configuration::application_input::{AecoreArguments, Snapshot};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut args = AecoreArguments::default();
    if !overrides.is_empty() {
        args.push(
            &overrides
                .iter()
                .copied()
                .map(Into::into)
                .collect::<Vec<_>>(),
        )
        .unwrap();
    }
    let snapshot = Snapshot::capture_with_aecore(
        &["tests/fixtures/operator_config/packaged.config".into()],
        root,
        root,
        &Default::default(),
        &args,
    )
    .unwrap();
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    ctx
}

#[test]
fn operator_cuckoo_reads_packaged_and_development_settings() {
    let cfg = Configuration::empty();
    let fallback = mining::System::default();
    let packaged = operator(&[]);
    let production = cfg.resolve(&packaged).unwrap().mining(&fallback).unwrap();
    assert_eq!(production.edge_bits, 29.into());
    assert_eq!(production.miners[0].extra_args, "-t 1");
    // config/dev1/sys.config, supplied via the operator argument overlay.
    let dev = operator(&[
        "aec_mining",
        r#"{15,[{<<"mean15-generic">>, <<"-t 5">>, false, 10, undefined, <<"aecuckoo">>} ]}"#,
    ]);
    let resolved = cfg.resolve(&dev).unwrap();
    assert_eq!(resolved.mining_edge_bits(&29.into()).unwrap(), 15.into());
    let parsed = resolved.mining(&fallback).unwrap();
    assert_eq!(parsed.edge_bits, 15.into());
    assert_eq!(parsed.miners.len(), 1);
    let m = &parsed.miners[0];
    assert_eq!(m.executable, "mean15-generic");
    assert_eq!(m.extra_args, "-t 5");
    assert_eq!(m.repeats, 10.into());
    assert_eq!(m.addressed_instances, None);
}

#[test]
fn operator_cuckoo_expands_typed_tuples_and_keeps_embedding_precedence() {
    let mut ctx = operator(&[
        "graph_size",
        "15",
        "exec_name",
        r#"<< "selected" >>"#,
        "aec_mining",
        r#"{{'$value',"$env(graph_size)"},[
         {<<"$env(exec_name)">>, <<>>, true, 2, [3,1,3], <<"aecuckooprebuilt">>},
         {<<"spare">>, <<"--quiet">>, false, 1, [], <<"aecuckoo">>}
        ]}"#,
    ]);
    let cfg = Configuration::empty();
    let system = mining::System::default();
    let parsed = cfg.resolve(&ctx).unwrap().mining(&system).unwrap();
    assert_eq!(parsed.edge_bits, 15.into());
    assert_eq!(parsed.miners[0].executable, "spare");
    assert_eq!(parsed.miners[0].addressed_instances, Some(vec![]));
    assert_eq!(parsed.miners[1].executable, "selected");
    assert_eq!(parsed.miners[1].executable_group, "aecuckooprebuilt");
    assert!(parsed.miners[1].hex_encoded_header);
    assert_eq!(
        parsed
            .instances()
            .unwrap()
            .iter()
            .map(|x| (x.native_id, x.device.clone()))
            .collect::<Vec<_>>(),
        vec![
            (2, Some(3.into())),
            (1, Some(1.into())),
            (0, Some(3.into()))
        ]
    );
    ctx.set("aecore".into(), "aec_mining".into(), json!([29, []]))
        .unwrap();
    let embedded = cfg.resolve(&ctx).unwrap().mining(&system).unwrap();
    assert_eq!(embedded.edge_bits, 29.into());
    assert!(embedded.miners.is_empty());
}

#[test]
fn operator_cuckoo_validates_only_selected_settings() {
    let bad_rows = operator(&["aec_mining", "{15, [not_a_tuple]}"]);
    let empty = Configuration::empty();
    let partial = empty.resolve(&bad_rows).unwrap();
    assert_eq!(partial.mining_edge_bits(&29.into()).unwrap(), 15.into());
    assert!(partial.mining(&Default::default()).is_err());
    let modern = Configuration::from_value(json!({"mining":{"cuckoo":{"miners":[]}}})).unwrap();
    let explicit = modern
        .resolve(&bad_rows)
        .unwrap()
        .mining(&Default::default())
        .unwrap();
    assert!(explicit.miners.is_empty());
    assert_eq!(explicit.edge_bits, 15.into());
    let user = Configuration::from_value(json!({"mining":{"cuckoo":{"edge_bits":29,"miners":[]}}}))
        .unwrap();
    let bad_edge = operator(&["aec_mining", "{bad, bad}"]);
    assert!(
        empty
            .resolve(&bad_edge)
            .unwrap()
            .mining_edge_bits(&29.into())
            .is_err()
    );
    assert_eq!(
        user.resolve(&bad_edge)
            .unwrap()
            .mining_edge_bits(&15.into())
            .unwrap(),
        29.into()
    );
    let malformed = operator(&["aec_mining", "[15, []]"]);
    assert!(
        user.resolve(&malformed)
            .unwrap()
            .mining_edge_bits(&29.into())
            .is_err()
    );
}

#[test]
fn operator_cuckoo_rejects_wrong_native_term_types() {
    let cfg = Configuration::empty();
    for row in [
        r#"{"text",<<>>,false,1,undefined,<<"aecuckoo">>}"#,
        r#"{<<"a">>,<<>>,<<"true">>,1,undefined,<<"aecuckoo">>}"#,
        r#"{<<"a">>,<<>>,false,1.0,undefined,<<"aecuckoo">>}"#,
        r#"{<<"a">>,<<>>,false,1,null,<<"aecuckoo">>}"#,
        r#"{<<"a">>,<<>>,false,1,[0,1],aecuckoo}"#,
        r#"[<<"a">>,<<>>,false,1,[],<<"aecuckoo">>]"#,
    ] {
        let ctx = operator(&["aec_mining", &format!("{{29,[{row}]}}")]);
        assert!(
            cfg.resolve(&ctx)
                .unwrap()
                .mining(&Default::default())
                .is_err(),
            "{row}"
        );
    }
}
