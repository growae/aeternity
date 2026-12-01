use super::*;
use ae_chain::repository::Read;
use ae_node::http::Target;
#[path = "../../../common/commitment.rs"]
mod fixture;

fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["name_service".into()].into(),
        header_bytes: 128 << 10,
        ..config()
    }
}
#[tokio::test]
async fn commitment_http_matches_composed_native_queries_in_both_stores_without_state_changes() {
    let fixture = fixture::corpus();
    for persist in [false, true] {
        let lab = Lab::new();
        let p = super::internal::prepared(&lab, persist, true);
        let db = p.configured().chain().database().clone();
        assert_eq!(db.is_persistent(), persist);
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let workers = h.pow().unwrap().workers().unwrap();
        let keys = workers.bindings().keys.unwrap().current().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        let key_calls = keys.info().submitted;
        let pool_calls = pool.info().submitted;
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let mut comparisons = 0;
        for row in fixture["rows"].as_array().unwrap() {
            let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
            if input["kind"] != "real" || input["failure"] != "none" {
                continue;
            }
            let version = if row["module"] == "oas_endpoints" {
                "v3"
            } else {
                "v2"
            };
            let query = input["query_base"].as_str().unwrap();
            let (code,headers,body)=request(address,&format!("GET /{version}/debug/names/commitment-id?{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\n\r\n")).await;
            let expected = &row["result"]["response"];
            assert_eq!(
                u64::from(code),
                expected["code"].as_u64().unwrap(),
                "{input} {row}"
            );
            if row["result"]["kind"] == "stream_error" {
                assert!(body.is_empty(), "{input}");
                assert!(!headers.contains_key("x-ae-height"));
                assert!(!headers.contains_key("access-control-allow-origin"));
            } else {
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    expected["body"],
                    "{input} {row}"
                );
                assert_eq!(headers["x-ae-height"], "0");
                assert_eq!(
                    headers["access-control-allow-origin"],
                    "https://client.example"
                );
            }
            comparisons += 1;
        }
        assert_eq!(comparisons, 2770);
        for query in [
            format!("name={}&salt=1", "a".repeat(4097)),
            format!("name=a.chain&salt={}", "1".repeat(4097)),
            format!("name=a.chain&salt=1&extra={}", "x".repeat(64 << 10)),
        ] {
            let (code, headers, body) =
                get(address, &format!("/v3/debug/names/commitment-id?{query}")).await;
            assert_eq!((code, body), (503, json!({"reason":"Temporary overload"})));
            assert_eq!(headers["retry-after"], "3");
        }
        assert_eq!(keys.info().submitted, key_calls);
        assert_eq!(pool.info().submitted, pool_calls);
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        assert!(h.status().ready);
        assert!(running.shutdown().await.unwrap().status().joined);
        assert!(server.status().joined);
        assert!(TcpStream::connect(address).await.is_err());
    }
}
#[tokio::test]
async fn commitment_http_keeps_debug_gate_and_listener_target_before_query_validation() {
    let lab = Lab::new();
    let mut running = super::internal::prepared(&lab, false, false)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let servers = running
        .listen_http_group(vec![internal(), config()], None)
        .await
        .unwrap();
    for version in ["v2", "v3"] {
        for method in ["GET", "POST"] {
            let raw = format!(
                "{method} /{version}/debug/names/commitment-id?int-as-string=invalid HTTP/1.1\r\nHost: localhost\r\nAccept: text/html\r\nConnection: close\r\n\r\n"
            );
            let (code, headers, _) = request(servers[0].status().address, &raw).await;
            assert_eq!(code, if method == "GET" { 403 } else { 405 });
            if method == "POST" {
                assert_eq!(headers["allow"], "GET");
            }
            assert_eq!(request(servers[1].status().address, &raw).await.0, 404);
        }
    }
    assert!(running.shutdown().await.unwrap().status().joined);
}
