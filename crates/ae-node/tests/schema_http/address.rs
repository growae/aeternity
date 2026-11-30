use super::*;

#[test]
fn native_default_address_selection() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/schema_http/address.json")).unwrap();
    let v4 = TcpListener::bind("127.0.0.1:0").unwrap();
    let v6 = TcpListener::bind("[::1]:0").unwrap();
    let dual4 = TcpListener::bind("127.0.0.1:0").unwrap();
    let dual6 = TcpListener::bind((
        std::net::Ipv6Addr::LOCALHOST,
        dual4.local_addr().unwrap().port(),
    ))
    .unwrap();
    let ports = BTreeMap::from([
        ("V4", v4.local_addr().unwrap().port().to_string()),
        ("V6", v6.local_addr().unwrap().port().to_string()),
        ("DUAL", dual4.local_addr().unwrap().port().to_string()),
    ]);
    let replacements: Vec<_> = ports
        .iter()
        .map(|(k, v)| (format!("@{k}@"), v.clone()))
        .collect();
    let mut servers = Vec::new();
    for (listener, family) in [(v4, "v4"), (v6, "v6"), (dual4, "v4"), (dual6, "v6")] {
        let mut routes = BTreeMap::new();
        for case in &cases {
            let name = case["name"].as_str().unwrap();
            let schema = json!({"enum":[{"source":family}]}).to_string();
            routes.insert(format!("/{name}/final"), response(200, schema.as_bytes()));
            let start = if let Some(location) = case["redirect"].as_str() {
                format!("HTTP/1.1 302 Fixture\r\nContent-Length: 2\r\nConnection: close\r\nLocation: {location}\r\n\r\n{{}}")
                    .into_bytes()
            } else {
                response(200, schema.as_bytes())
            };
            routes.insert(format!("/{name}/start"), start);
        }
        servers.push((
            family,
            Server::new(listener, false, routes, replacements.clone()),
        ));
    }
    let dir = Directory::new();
    let ca = dir.0.join("ca.pem");
    fs::write(
        &ca,
        format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
            STANDARD.encode(CA)
        ),
    )
    .unwrap();
    let mut differences = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        for (_, server) in &servers {
            server.requests.lock().unwrap().clear();
        }
        let uri = case["uri"]
            .as_str()
            .unwrap()
            .replace("@PORT@", &ports[case["endpoint"].as_str().unwrap()]);
        let mut options = settings();
        options.trust_paths = Some(vec![ca.clone()]);
        let result = dir.check(json!({"$ref":uri}), case["value"].clone(), options);
        if result.is_ok() != case["ok"].as_bool().unwrap() {
            differences.push(format!("{name}: expected {}, got {result:?}", case["ok"]));
        }
        if matches!(result, Err(Error::Limit(_) | Error::Unsupported(_))) {
            differences.push(format!("{name}: unexpected operational failure {result:?}"));
        }
        let mut requests: Vec<_> = servers
            .iter()
            .flat_map(|(family, server)| {
                server
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|r| {
                        let path = r.lines().next().unwrap().split_whitespace().nth(1).unwrap();
                        format!("{family} {path}")
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        requests.sort();
        if json!(requests) != case["requests"] {
            differences.push(format!(
                "{name}: expected requests {}, got {requests:?}",
                case["requests"]
            ));
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
