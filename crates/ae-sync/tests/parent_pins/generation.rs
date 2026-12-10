use super::*;
use ae_sync::parent_pins::{
    Client,
    generation::{Outcome, Request, Response},
};
use num_bigint::BigInt;

fn wait(request: &mut Request) -> Result<Response, Error> {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(result) = request.try_result() {
            assert!(request.try_result().is_none());
            return result;
        }
        assert!(Instant::now() < end, "generation request stalled");
        thread::sleep(Duration::from_millis(1));
    }
}
fn retry(client: &Client, hash: &str) -> Request {
    let end = Instant::now() + Duration::from_secs(2);
    loop {
        match client.generation_by_hash(hash) {
            Ok(request) => return request,
            Err(Error::Busy) if Instant::now() < end => thread::sleep(Duration::from_millis(1)),
            Err(e) => panic!("generation admission {e:?}"),
        }
    }
}
fn reply(s: &mut impl Write, status: u16, body: &[u8]) {
    write!(
        s,
        "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .unwrap();
    s.write_all(body).unwrap();
}
#[test]
fn original_generation_helpers_preserve_previous_height_paths_and_unshaped_json() {
    let data: J =
        serde_json::from_str(include_str!("../fixtures/hc_parent_generations.json")).unwrap();
    assert_eq!(data["rows"].as_array().unwrap().len(), 76);
    for row in data["rows"].as_array().unwrap() {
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
        let expected_request = row["requests"][0].clone();
        let response = row["reply"].clone();
        let server = thread::spawn(move || {
            let mut s = accept(&l);
            let (head, body) = read_request(&mut s);
            let url = String::from_utf8(bytes(&expected_request["url"])).unwrap();
            let path = url.strip_prefix("http://primary.example:1234").unwrap();
            assert_eq!(expected_request["method"], "get");
            assert!(head.starts_with(&format!("GET {path} HTTP/1.1\r\n")));
            assert!(!head.contains("Authorization:"));
            assert_eq!(body, J::Null);
            if response.get("error").is_none() {
                let body = response
                    .get("raw")
                    .map(bytes)
                    .unwrap_or_else(|| serde_json::to_vec(&term(&response["body"])).unwrap());
                reply(&mut s, response["status"].as_u64().unwrap() as u16, &body);
            }
            l
        });
        let query = row["query"]["tuple"].as_array().unwrap();
        let client = service.client();
        let mut request = if query[0]["atom"] == "hash" {
            client
                .generation_by_hash(&String::from_utf8(bytes(&query[1]["binary"])).unwrap())
                .unwrap()
        } else {
            let height: BigInt = query[1]["integer"].as_str().unwrap().parse().unwrap();
            client.generation_by_height(&height).unwrap()
        };
        let actual = wait(&mut request).unwrap();
        let expected = match row["result"]["kind"].as_str().unwrap() {
            "value" => Outcome::Value(term(&row["result"]["value"])),
            "not_found" => Outcome::NotFound,
            "other" => Outcome::OtherError,
            _ => panic!(),
        };
        assert_eq!(
            actual.outcome(),
            &expected,
            "{} {:?}",
            row["name"],
            row["query"]
        );
        service.shutdown().unwrap();
        assert_eq!(actual.outcome(), &expected);
        assert!(fallback.accept().is_err());
        assert!(server.join().unwrap().accept().is_err());
    }
}
#[test]
fn unread_and_cloned_generation_replies_retain_capacity_until_released() {
    let l = listener();
    let service = Service::spawn(
        vec![node(&l, Chain::Aeternity)],
        Config {
            maximum_pending: 1,
            ..config()
        },
    )
    .unwrap();
    let (sent, received) = mpsc::channel();
    let server = thread::spawn(move || {
        for name in ["first", "unread", "last"] {
            let mut s = accept(&l);
            let (head, _) = read_request(&mut s);
            assert!(head.starts_with(&format!("GET /v3/generations/hash/{name} HTTP/1.1\r\n")));
            reply(&mut s, 200, b"{\"micro_blocks\":[]}");
            sent.send(()).unwrap();
        }
        l
    });
    let client = service.client();
    let mut first = client.generation_by_hash("first").unwrap();
    assert!(matches!(
        client.generation_by_hash("blocked"),
        Err(Error::Busy)
    ));
    let response = wait(&mut first).unwrap();
    received.recv_timeout(Duration::from_secs(2)).unwrap();
    let clone = response.clone();
    drop(response);
    assert!(matches!(
        client.generation_by_hash("blocked"),
        Err(Error::Busy)
    ));
    drop(clone);
    let unread = retry(&client, "unread");
    received.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(matches!(
        client.generation_by_hash("blocked"),
        Err(Error::Busy)
    ));
    drop(unread);
    let mut last = retry(&client, "last");
    let response = wait(&mut last).unwrap();
    received.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(
        response.outcome(),
        &Outcome::Value(json!({"micro_blocks":[]}))
    );
    service.shutdown().unwrap();
    assert_eq!(
        response.outcome(),
        &Outcome::Value(json!({"micro_blocks":[]}))
    );
    assert!(matches!(
        client.generation_by_hash("closed"),
        Err(Error::Closed)
    ));
    assert!(server.join().unwrap().accept().is_err());
}
#[test]
fn cancelled_active_and_queued_generation_reads_release_the_shared_worker() {
    let l = listener();
    let service = Service::spawn(
        vec![node(&l, Chain::Aeternity)],
        Config {
            maximum_pending: 2,
            ..config()
        },
    )
    .unwrap();
    let (started, ready) = mpsc::channel();
    let server = thread::spawn(move || {
        let mut first = accept(&l);
        let (head, _) = read_request(&mut first);
        assert!(head.starts_with("GET /v3/generations/hash/active "));
        started.send(()).unwrap();
        assert_eq!(first.read(&mut [0; 1]).unwrap(), 0);
        let mut last = accept(&l);
        let (head, _) = read_request(&mut last);
        assert!(head.starts_with("GET /v3/generations/hash/retry "));
        reply(&mut last, 200, b"null");
        l
    });
    let client = service.client();
    let mut active = client.generation_by_hash("active").unwrap();
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    let mut queued = client.generation_by_hash("queued").unwrap();
    assert!(matches!(
        client.generation_by_hash("full"),
        Err(Error::Busy)
    ));
    queued.cancel();
    assert!(matches!(wait(&mut queued), Err(Error::Closed)));
    // The queued job still owns its slot until the single worker retires it.
    assert!(matches!(
        client.generation_by_hash("full"),
        Err(Error::Busy)
    ));
    active.cancel();
    assert!(matches!(wait(&mut active), Err(Error::Closed)));
    let mut next = retry(&client, "retry");
    assert_eq!(wait(&mut next).unwrap().outcome(), &Outcome::Value(J::Null));
    service.shutdown().unwrap();
    assert!(server.join().unwrap().accept().is_err());
}
#[test]
fn generation_and_pin_reads_share_queue_without_leaking_failed_admission() {
    let l = listener();
    let service = Service::spawn(
        vec![node(&l, Chain::Aeternity)],
        Config {
            maximum_pending: 1,
            ..config()
        },
    )
    .unwrap();
    let (started, ready) = mpsc::channel();
    let server = thread::spawn(move || {
        let mut active = accept(&l);
        let (head, _) = read_request(&mut active);
        assert!(head.starts_with("GET /v3/transactions/pin-active "));
        started.send(()).unwrap();
        assert_eq!(active.read(&mut [0; 1]).unwrap(), 0);
        let mut next = accept(&l);
        let (head, _) = read_request(&mut next);
        assert!(head.starts_with("GET /v3/generations/hash/retry "));
        reply(&mut next, 200, b"null");
        l
    });
    let client = service.client();
    let active = client.request(b"pin-active").unwrap();
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    let queued = client.request(b"pin-queued").unwrap();
    assert!(matches!(
        client.generation_by_hash("full"),
        Err(Error::Busy)
    ));
    drop(queued);
    drop(active);
    let mut next = retry(&client, "retry");
    assert_eq!(wait(&mut next).unwrap().outcome(), &Outcome::Value(J::Null));
    service.shutdown().unwrap();
    assert!(server.join().unwrap().accept().is_err());
}

#[test]
fn generation_limits_and_parent_profile_reject_before_io_and_allow_retry() {
    let empty = Service::spawn_configured(Chain::Aeternity, vec![], config(), None).unwrap();
    assert!(matches!(
        empty.client().generation_by_height(&0.into()),
        Err(Error::NoParents)
    ));
    empty.shutdown().unwrap();
    for chain in [Chain::Bitcoin, Chain::Dogecoin] {
        let l = listener();
        let service = Service::spawn(vec![node(&l, chain)], config()).unwrap();
        assert!(matches!(
            service.client().generation_by_hash("hash"),
            Err(Error::Configuration)
        ));
        assert!(matches!(
            service.client().generation_by_height(&7.into()),
            Err(Error::Configuration)
        ));
        service.shutdown().unwrap();
        assert!(l.accept().is_err());
    }
    let l = listener();
    let service = Service::spawn(
        vec![node(&l, Chain::Aeternity)],
        Config {
            maximum_pending: 1,
            maximum_hash_bytes: 4,
            maximum_number_digits: 2,
            maximum_body_bytes: 1024,
            ..config()
        },
    )
    .unwrap();
    let client = service.client();
    assert!(matches!(
        client.generation_by_hash("12345"),
        Err(Error::ResourceLimit)
    ));
    // Subtraction is performed before the final signed decimal-length check.
    assert!(matches!(
        client.generation_by_height(&BigInt::from(-99)),
        Err(Error::ResourceLimit)
    ));
    assert!(matches!(
        client.generation_by_height(&(BigInt::from(1) << 100)),
        Err(Error::ResourceLimit)
    ));
    assert!(l.accept().is_err());
    let server = thread::spawn(move || {
        let mut first = accept(&l);
        let (head, _) = read_request(&mut first);
        assert!(head.starts_with("GET /v3/generations/height/99 "));
        write!(first, "HTTP/1.1 200 OK\r\nContent-Length: 1025\r\n\r\n").unwrap();
        drop(first);
        let mut next = accept(&l);
        let (head, _) = read_request(&mut next);
        assert!(head.starts_with("GET /v3/generations/hash/1234 "));
        reply(&mut next, 200, b"[]");
        l
    });
    let mut too_large = client.generation_by_height(&100.into()).unwrap();
    assert!(matches!(wait(&mut too_large), Err(Error::ResourceLimit)));
    let mut next = retry(&client, "1234");
    assert_eq!(
        wait(&mut next).unwrap().outcome(),
        &Outcome::Value(json!([]))
    );
    service.shutdown().unwrap();
    assert!(server.join().unwrap().accept().is_err());
}
#[test]
fn parent_timeout_lookup_deadline_and_shutdown_remain_distinct() {
    for mode in ["parent", "lookup", "shutdown"] {
        let l = listener();
        let mut cfg = config();
        if mode == "parent" {
            cfg.request_timeout = Duration::from_millis(80);
        }
        if mode == "lookup" {
            cfg.lookup_timeout = Duration::from_millis(80);
        }
        let service = Service::spawn(vec![node(&l, Chain::Aeternity)], cfg).unwrap();
        let (started, ready) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut s = accept(&l);
            read_request(&mut s);
            started.send(()).unwrap();
            assert_eq!(s.read(&mut [0; 1]).unwrap(), 0);
            l
        });
        let mut request = service.client().generation_by_hash("waiting").unwrap();
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        if mode == "shutdown" {
            service.shutdown().unwrap();
            assert!(matches!(wait(&mut request), Err(Error::Closed)));
        } else {
            let result = wait(&mut request);
            if mode == "parent" {
                assert_eq!(result.unwrap().outcome(), &Outcome::NotFound);
            } else {
                assert!(matches!(result, Err(Error::Deadline)));
            }
            service.shutdown().unwrap();
        }
        assert!(server.join().unwrap().accept().is_err());
    }
}
