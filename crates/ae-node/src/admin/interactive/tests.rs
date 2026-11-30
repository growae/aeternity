use super::*;
#[test]
fn interactive_requests_preserve_native_actions_and_classify_mutations_before_io() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_interactive_actions.json"
    ))
    .unwrap();
    for row in native["rows"].as_array().unwrap() {
        let line = row["input"]["line"].as_str().unwrap();
        let request = Request::parse(vec!["cli".into(), line.into()]).unwrap();
        let plan = cli::plan(line).unwrap();
        assert_eq!(request.timeout, Duration::from_secs(10));
        assert_eq!(request.operation.mutates(), plan.mutates());
        assert_eq!(
            request.operation.outcome(),
            if is_peer(&plan) {
                "peer command"
            } else {
                "transaction"
            }
        );
        assert_eq!(request.operation, Operation::Interactive(plan));
    }
    for tail in [
        vec![],
        vec!["show", "extra"],
        vec!["show", "-t"],
        vec!["show", "-t", "60001"],
        vec!["show", "-t", "-1"],
        vec!["show", "-t", "1", "extra"],
    ] {
        assert!(
            Request::parse(
                std::iter::once("cli")
                    .chain(tail)
                    .map(str::to_owned)
                    .collect()
            )
            .is_err()
        );
    }
    assert!(Request::parse(vec!["cli".into(), "x".repeat(cli::MAX_LINE_BYTES + 1)]).is_err());
    assert!(
        Request::parse(vec!["cli".into(), "show".into(), "-t".into(), "0".into()])
            .unwrap()
            .timeout
            .is_zero()
    );
    assert_eq!(
        Request::parse(vec!["cli".into(), "show \"status\"".into()])
            .unwrap()
            .operation,
        Operation::Interactive(Plan::Reply("Error executing command"))
    );
}
#[test]
fn raw_signed_ports_and_full_ttl_range_match_original_interactive_formatters() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_interactive_raw_values.json"
    ))
    .unwrap();
    for row in native["rows"].as_array().unwrap() {
        let input = &row["input"];
        let output = if input["line"].as_str().unwrap().starts_with("show tx_pool") {
            cli::format::inspection(
                input["failures"].as_u64().unwrap(),
                input["was_visited"].as_bool().unwrap(),
                &input["ttl"].as_str().unwrap().parse().unwrap(),
            )
            .unwrap()
        } else {
            use ae_p2p::address::Port;
            let port = Port::from_decimal(input["port"].as_str().unwrap()).unwrap();
            let second = Port::from(1u16);
            let mut key = [0; 32];
            key[31] = 7;
            let mut key2 = key;
            key2[31] = 8;
            cli::format::peers(&[
                cli::format::Peer {
                    host: "é.example".as_bytes(),
                    port: Some(&port),
                    key: ae_types::PeerPublicKey(key),
                },
                cli::format::Peer {
                    host: b"127.0.0.1",
                    port: Some(&second),
                    key: ae_types::PeerPublicKey(key2),
                },
            ])
            .unwrap()
        };
        assert_eq!(hex::encode(output), row["result"]["output"]);
    }
    assert_eq!(native["rows"].as_array().unwrap().len(), 9);
}
