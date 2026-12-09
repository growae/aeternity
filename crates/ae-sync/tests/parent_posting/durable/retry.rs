use super::*;

#[test]
fn retrying_broadcast_keeps_one_durable_intent_and_identical_signed_request() {
    let fixture: J = serde_json::from_str(include_str!("../../fixtures/hc_post.json")).unwrap();
    for name in ["ae_ok", "doge_first"] {
        let row = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap();
        let chain = if row["chain"] == "ae" {
            Chain::Aeternity
        } else {
            Chain::Dogecoin
        };
        let mut store = Store::new();
        let l = listener();
        let fallback = listener();
        let service = service(
            store.db(),
            vec![node(&l, chain), node(&fallback, chain)],
            Default::default(),
            Some(signing()),
        );
        let requests = row["requests"].as_array().unwrap().clone();
        let replies = row["replies"].as_array().unwrap().clone();
        let db = store.db();
        let server = thread::spawn(move || {
            let last = requests.len() - 1;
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
                assert_eq!(
                    first.0.contains("Authorization: Basic dTpw\r\n"),
                    chain == Chain::Dogecoin
                );
                if i == last {
                    let records = db
                        .parent_posts()
                        .unwrap()
                        .records(Default::default())
                        .unwrap();
                    assert_eq!(records.len(), 1);
                    assert!(records[0].response.is_none());
                    stream.write_all(b"HTTP/1.1 503 Busy\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    stream.flush().unwrap();
                    drop(stream);
                    stream = accept(&l);
                    assert_eq!(read_request(&mut stream), first);
                    let again = db
                        .parent_posts()
                        .unwrap()
                        .records(Default::default())
                        .unwrap();
                    assert_eq!(again.len(), 1);
                    assert_eq!(again[0].intent, records[0].intent);
                    assert_eq!(again[0].transaction, records[0].transaction);
                    assert!(again[0].response.is_none());
                }
                reply(
                    &mut stream,
                    replies[i]["status"].as_u64().unwrap() as u16,
                    &term(&replies[i]["body"]),
                );
            }
            l
        });
        let mut request = post();
        request.amount = Unsigned::from_decimal(row["amount"].as_str().unwrap()).unwrap();
        request.fee = Unsigned::from_decimal(row["fee"].as_str().unwrap()).unwrap();
        let result = wait(&mut service.client().post(request).unwrap());
        let Outcome::Submitted { hash, submission } = result else {
            panic!("{result:?}")
        };
        assert_eq!(hash, bytes(&row["result"]["hash"]));
        service.shutdown().unwrap();
        let l = server.join().unwrap();
        assert!(l.accept().is_err() && fallback.accept().is_err());
        store.reopen();
        let records = store.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].transaction, submission.transaction.as_ref());
        assert_eq!(records[0].response, Some(hash));
    }
}

#[test]
fn retry_cancel_shutdown_and_deadline_preserve_durable_possible_submission() {
    let fixture: J = serde_json::from_str(include_str!("../../fixtures/hc_post.json")).unwrap();
    for name in ["ae_ok", "doge_first"] {
        for action in ["cancel", "shutdown", "deadline"] {
            let row = fixture["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["name"] == name)
                .unwrap();
            let chain = if row["chain"] == "ae" {
                Chain::Aeternity
            } else {
                Chain::Dogecoin
            };
            let mut store = Store::new();
            let l = listener();
            let fallback = listener();
            let cfg = Config {
                lookup_timeout: if action == "deadline" {
                    Duration::from_millis(500)
                } else {
                    Duration::from_secs(4)
                },
                ..config()
            };
            let mut service = Some(
                Service::spawn_journalled(
                    chain,
                    vec![node(&l, chain), node(&fallback, chain)],
                    cfg,
                    Some(signing()),
                    Journal {
                        database: store.db(),
                        network: b"parent_network".to_vec(),
                        limits: Default::default(),
                    },
                )
                .unwrap(),
            );
            let client = service.as_ref().unwrap().client();
            let requests = row["requests"].as_array().unwrap().clone();
            let replies = row["replies"].as_array().unwrap().clone();
            let (ready, seen) = mpsc::sync_channel(1);
            let server = thread::spawn(move || {
                let last = requests.len() - 1;
                let mut submission = None;
                for (i, expected) in requests.iter().enumerate() {
                    let mut stream = accept(&l);
                    let (head, body) = read_request(&mut stream);
                    let url = String::from_utf8(bytes(&expected["url"])).unwrap();
                    let path = url.strip_prefix("http://primary.example:1234").unwrap();
                    let method = expected["method"].as_str().unwrap().to_ascii_uppercase();
                    assert!(head.starts_with(&format!("{method} {path} HTTP/1.1\r\n")));
                    if method == "POST" {
                        assert_eq!(body, term(&expected["body"]));
                    }
                    if i == last {
                        stream.write_all(b"HTTP/1.1 503 Busy\r\nRetry-After: 2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        stream.flush().unwrap();
                        drop(stream);
                        submission = Some(body);
                        ready.send(()).unwrap();
                    } else {
                        reply(
                            &mut stream,
                            replies[i]["status"].as_u64().unwrap() as u16,
                            &term(&replies[i]["body"]),
                        );
                    }
                }
                (l, submission.unwrap())
            });
            let mut request = post();
            request.amount = Unsigned::from_decimal(row["amount"].as_str().unwrap()).unwrap();
            request.fee = Unsigned::from_decimal(row["fee"].as_str().unwrap()).unwrap();
            let mut pending = client.post(request).unwrap();
            seen.recv_timeout(Duration::from_secs(3)).unwrap();
            let before = store.records();
            assert_eq!(before.len(), 1);
            assert!(before[0].response.is_none());
            let started = Instant::now();
            match action {
                "cancel" => pending.cancel(),
                "shutdown" => service.take().unwrap().shutdown().unwrap(),
                "deadline" => (),
                _ => unreachable!(),
            }
            let result = wait(&mut pending);
            let Outcome::Unknown { submission, reason } = result else {
                panic!("{result:?}")
            };
            assert_eq!(
                reason,
                Failure::Local(if action == "deadline" {
                    Error::Deadline
                } else {
                    Error::Closed
                })
            );
            assert!(started.elapsed() < Duration::from_secs(1));
            if let Some(service) = service {
                service.shutdown().unwrap();
            }
            assert!(matches!(client.post(post()), Err(Error::Closed)));
            let (l, body) = server.join().unwrap();
            if chain == Chain::Aeternity {
                assert_eq!(
                    ae_codec::api::encode(
                        ae_codec::api::ApiType::Transaction,
                        &submission.transaction
                    ),
                    body["tx"]
                );
            } else {
                assert_eq!(&*submission.transaction, b"signed");
                assert_eq!(body["method"], "sendrawtransaction");
            }
            assert!(l.accept().is_err() && fallback.accept().is_err());
            store.reopen();
            let records = store.records();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].intent, before[0].intent);
            assert_eq!(records[0].transaction, submission.transaction.as_ref());
            assert!(records[0].response.is_none());
        }
    }
}
