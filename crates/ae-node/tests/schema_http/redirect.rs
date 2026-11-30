use super::*;

fn observed(endpoint: usize, raw: &str) -> Value {
    let header = |name: &str| {
        raw.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    };
    json!({"endpoint":endpoint,"target":raw.lines().next().unwrap().split(' ').nth(1).unwrap(),"host":header("host"),"authorization":header("authorization")})
}

#[test]
fn native_initial_urls_redirect_targets_and_credentials() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/schema_http/redirect.json")).unwrap();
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
        let bounded = case["result"]["outcome"] == "timeout";
        for negate in if bounded {
            vec![false, true]
        } else {
            vec![false]
        } {
            let listeners: Vec<_> = (0..3)
                .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
                .collect();
            let mut replacements = Vec::new();
            for (i, listener) in listeners.iter().enumerate() {
                replacements.push((
                    format!("@HOST{}@", i + 1),
                    listener.local_addr().unwrap().to_string(),
                ));
                replacements.push((
                    format!("@PORT{}@", i + 1),
                    listener.local_addr().unwrap().port().to_string(),
                ));
            }
            let mut expanded = case.to_string();
            for (from, to) in &replacements {
                expanded = expanded.replace(from, to);
            }
            let expanded: Value = serde_json::from_str(&expanded).unwrap();
            let requests = expanded["requests"].as_array().unwrap();
            let locations = expanded["locations"].as_array().unwrap();
            let mut servers = Vec::new();
            for (i, listener) in listeners.into_iter().enumerate() {
                let mut sequences: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
                for (stage, request) in requests.iter().enumerate() {
                    if request["endpoint"] != i + 1 {
                        continue;
                    }
                    let bytes = if let Some(location) = locations.get(stage) {
                        format!("HTTP/1.1 302 Found\r\nContent-Length: 2\r\nConnection: close\r\nLocation: {}\r\n\r\n{{}}",location.as_str().unwrap()).into_bytes()
                    } else {
                        response(200, b"{}")
                    };
                    sequences
                        .entry(request["target"].as_str().unwrap().to_owned())
                        .or_default()
                        .push(bytes);
                }
                servers.push(Server::with_sequences(
                    listener,
                    i == 2,
                    BTreeMap::new(),
                    Vec::new(),
                    sequences,
                ));
            }
            let mut options = settings();
            options.trust_paths = Some(vec![ca.clone()]);
            let reference = json!({"$ref":expanded["uri"]});
            let schema = if negate {
                json!({"$schema":"http://json-schema.org/draft-04/schema#","not":reference})
            } else {
                reference
            };
            let result = dir.check(schema, json!({}), options);
            let matched = if bounded {
                matches!(result, Err(Error::Unsupported(_)))
            } else {
                result.is_ok() == case["result"]["ok"].as_bool().unwrap()
                    && !matches!(result, Err(Error::Limit(_) | Error::Unsupported(_)))
            };
            if !matched {
                differences.push(format!(
                    "{} negate={negate}: expected {}, got {result:?}",
                    case["name"], case["result"]
                ));
            }
            for (i, server) in servers.iter().enumerate() {
                let actual: Vec<_> = server
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|r| observed(i + 1, r))
                    .collect();
                let expected: Vec<_> = requests
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| r["endpoint"] == i + 1)
                    .map(|(stage, r)| {
                        let mut r = r.clone();
                        if case["strip_auth_after"]
                            .as_u64()
                            .is_some_and(|n| stage >= n as usize)
                        {
                            r["authorization"] = Value::Null;
                        }
                        r
                    })
                    .collect();
                if actual != expected {
                    differences.push(format!(
                        "{} negate={negate} endpoint {}: expected {expected:?}, got {actual:?}",
                        case["name"],
                        i + 1
                    ));
                }
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
