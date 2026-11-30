use super::*;

#[test]
fn native_malformed_http_responses() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/schema_http/wire.json")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut routes = BTreeMap::new();
    let mut sequences = BTreeMap::new();
    for case in &cases {
        let name = case["name"].as_str().unwrap();
        for (path, raw) in case["routes"].as_object().unwrap() {
            let path = format!("/{name}/{path}");
            if let Some(raw) = raw.as_str() {
                routes.insert(path, STANDARD.decode(raw).unwrap());
            } else {
                sequences.insert(
                    path,
                    raw.as_array()
                        .unwrap()
                        .iter()
                        .map(|v| STANDARD.decode(v.as_str().unwrap()).unwrap())
                        .collect(),
                );
            }
        }
    }
    let server = Server::with_sequences(listener, false, routes, Vec::new(), sequences);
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
        server.requests.lock().unwrap().clear();
        let schema: Value =
            serde_json::from_str(&case["schema"].to_string().replace("@HTTP@", &base)).unwrap();
        let mut options = settings();
        options.trust_paths = Some(vec![ca.clone()]);
        let result = dir.check(schema, case["value"].clone(), options);
        if result.is_ok() != case["ok"].as_bool().unwrap() {
            differences.push(format!("{name}: expected {}, got {result:?}", case["ok"]));
        }
        if matches!(result, Err(Error::Limit(_) | Error::Unsupported(_))) {
            differences.push(format!("{name}: unexpected operational failure {result:?}"));
        }
        let mut paths: Vec<_> = server
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| {
                r.lines()
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .to_owned()
            })
            .collect();
        paths.sort();
        if json!(paths) != case["wire_paths"] {
            differences.push(format!(
                "{name}: expected requests {}, got {paths:?}",
                case["wire_paths"]
            ));
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

#[test]
fn native_wire_limits_remain_unnegatable() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
    let routes = BTreeMap::from([
        (
            "/headers".into(),
            [
                b"HTTP/1.1 200 OK\r\n".as_slice(),
                b"X: y\r\n".repeat(65).as_slice(),
                b"\r\n{}",
            ]
            .concat(),
        ),
        (
            "/interim".into(),
            [b"HTTP/1.1 100 OK\r\n\r\n".repeat(17), response(200, b"{}")].concat(),
        ),
        (
            "/length".into(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 16777217\r\n\r\n".to_vec(),
        ),
        (
            "/extension".into(),
            [
                chunked.as_slice(),
                b"2;",
                vec![b'x'; 1024].as_slice(),
                b"\r\n{}\r\n0\r\n\r\n",
            ]
            .concat(),
        ),
        (
            "/trailer".into(),
            [
                chunked.as_slice(),
                b"2\r\n{}\r\n0\r\nX:",
                vec![b'x'; 65536].as_slice(),
                b"\r\n\r\n",
            ]
            .concat(),
        ),
        (
            "/metadata".into(),
            [
                b"HTTP/1.1 200 OK\r\nLocation: ".as_slice(),
                vec![b'x'; 4097].as_slice(),
                b"\r\nContent-Length: 2\r\n\r\n{}",
            ]
            .concat(),
        ),
    ]);
    let mut routes = routes;
    routes.insert(
        "/malformed-header".into(),
        [
            b"HTTP/1.1 200 OK\r\n".as_slice(),
            vec![b'x'; 65536].as_slice(),
            b"\r\n\r\n{}",
        ]
        .concat(),
    );
    let paths: Vec<_> = routes.keys().cloned().collect();
    let _server = Server::new(listener, false, routes, Vec::new());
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
    for path in paths {
        let mut options = settings();
        options.trust_paths = Some(vec![ca.clone()]);
        let result = dir.check(json!({"$schema":"http://json-schema.org/draft-04/schema#","not":{"$ref":format!("{base}{path}")}}),json!({}),options);
        assert!(matches!(result, Err(Error::Limit(_))), "{path}: {result:?}");
    }
}
