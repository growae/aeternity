use super::*;

#[test]
fn parent_pin_retry_preserves_native_lookup_steps_without_fallback() {
    let fixture: J = serde_json::from_str(include_str!("../fixtures/hc_pin_rpc.json")).unwrap();
    let mut cases = 0;
    for row in fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| !row["result"].is_null())
    {
        cases += 1;
        let chain = if row["chain"] == "aeternity" {
            Chain::Aeternity
        } else {
            Chain::Dogecoin
        };
        let l = listener();
        let fallback = listener();
        let service =
            Service::spawn(vec![node(&l, chain), node(&fallback, chain)], config()).unwrap();
        let requests = row["requests"].as_array().unwrap().clone();
        let replies = row["replies"].as_array().unwrap().clone();
        let server = thread::spawn(move || {
            for (i, expected) in requests.iter().enumerate() {
                let mut stream = accept(&l);
                let first = read_request(&mut stream);
                let url = String::from_utf8(bytes(&expected["url"])).unwrap();
                let path = url.strip_prefix("http://primary.example:1234").unwrap();
                let method = expected["method"].as_str().unwrap().to_ascii_uppercase();
                assert!(
                    first
                        .0
                        .starts_with(&format!("{method} {path} HTTP/1.1\r\n"))
                );
                if method == "POST" {
                    assert_eq!(first.1, term(&expected["body"]));
                }
                stream.write_all(b"HTTP/1.1 503 Busy\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                stream.flush().unwrap();
                drop(stream);
                let mut repeated = accept(&l);
                assert_eq!(read_request(&mut repeated), first);
                let body = serde_json::to_vec(&term(&replies[i]["body"])).unwrap();
                write!(
                    repeated,
                    "HTTP/1.1 {} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    replies[i]["status"],
                    body.len()
                )
                .unwrap();
                repeated.write_all(&body).unwrap();
            }
            l
        });
        assert_eq!(
            service.client().fetch(b"th_opaque").unwrap(),
            expected(row),
            "{}",
            row["name"]
        );
        drop(service);
        let l = server.join().unwrap();
        assert!(l.accept().is_err() && fallback.accept().is_err());
    }
    assert_eq!(cases, 6);
    let l = listener();
    let service = Service::spawn(vec![node(&l, Chain::Bitcoin)], config()).unwrap();
    assert_eq!(service.client().fetch(b"unsupported").unwrap(), None);
    drop(service);
    assert!(l.accept().is_err());
}

#[test]
fn pin_owner_shutdown_joins_after_retry_response_without_fallback() {
    let l = listener();
    let fallback = listener();
    let service = Service::spawn(
        vec![
            node(&l, Chain::Aeternity),
            node(&fallback, Chain::Aeternity),
        ],
        config(),
    )
    .unwrap();
    let (ready, seen) = mpsc::sync_channel(1);
    let server = thread::spawn(move || {
        let mut stream = accept(&l);
        let first = read_request(&mut stream);
        stream.write_all(b"HTTP/1.1 503 Busy\r\nRetry-After: 2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        stream.flush().unwrap();
        drop(stream);
        ready.send(()).unwrap();
        (l, first)
    });
    let client = service.client();
    let old = client.clone();
    let request = thread::spawn(move || client.fetch(b"th_opaque"));
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    let started = Instant::now();
    drop(service);
    assert_eq!(request.join().unwrap(), Err(Error::Closed));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(old.check(), Err(Error::Closed));
    let (l, first) = server.join().unwrap();
    assert!(
        first
            .0
            .starts_with("GET /v3/transactions/th_opaque HTTP/1.1\r\n")
    );
    assert!(l.accept().is_err() && fallback.accept().is_err());
}
