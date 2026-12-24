use super::*;
use crate::family::http::{get, request};

async fn count(address: std::net::SocketAddr, expected: u64) {
    for version in ["v2", "v3"] {
        for strings in [false, true] {
            let (code, headers, body) = get(
                address,
                &format!("/{version}/debug/channels/fsm-count?int-as-string={strings}"),
            )
            .await;
            assert_eq!((code, body), (200, json!({"count":expected})));
            assert!(headers.contains_key("x-ae-height"));
            assert_eq!(
                headers["access-control-allow-origin"],
                "https://client.example"
            );
        }
    }
}

#[tokio::test]
async fn channel_count_http_tracks_funding_aliases_leave_and_anonymous_cached_initiator() {
    let (mut world, _) = World::funding_with_debug(false, "", true).await;
    let h = world.running.handle();
    let listeners = h.http().unwrap().listeners();
    let address = listeners[1].address;
    count(address, 2).await;
    // Publishing on-chain names must not count the same actors twice.
    crate::family::http::channels::watcher::mine(&h, Kind::Micro).await;
    crate::family::http::channels::watcher::mine(&h, Kind::Key).await;
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    count(address, 2).await;
    for listener in [&listeners[0], &listeners[2], &listeners[3]] {
        for version in ["v2", "v3"] {
            let (status,_,_) = request(listener.address,&format!("GET /{version}/debug/channels/fsm-count HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(status, 404);
        }
    }
    for query in ["int-as-string=invalid", "ignored=%GG", "=value"] {
        let (code,headers,body) = request(address,&format!("GET /v3/debug/channels/fsm-count?{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\n\r\n")).await;
        assert_eq!(code, 200);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"count":2})
        );
        assert!(headers.contains_key("x-ae-height"));
        assert!(headers.contains_key("access-control-allow-origin"));
    }
    world.leave().await;
    count(address, 0).await;
    world.b = connect(
        world.address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    token(&next(&mut world.b).await);
    assert_eq!(h.channels().unwrap().admitted, 1);
    count(address, 0).await;
    world.a = connect(
        world.address,
        &returning(&world.channel, "initiator", &world.a_token),
    )
    .await;
    token(&next(&mut world.a).await);
    event(&mut world.a, "channels.update").await;
    event(&mut world.b, "channels.update").await;
    assert_eq!(h.channels().unwrap().admitted, 2);
    // Original restarted initiators do not register the gproc counter.
    count(address, 1).await;
    world.update().await;
    count(address, 1).await;
    world.leave().await;
    count(address, 0).await;
    world.stop().await;
    assert!(TcpStream::connect(address).await.is_err());
}

#[tokio::test]
async fn channel_count_http_keeps_method_before_debug_authorization_and_accept() {
    let world = World::new(false).await;
    let address = world.running.handle().http().unwrap().listeners()[1].address;
    for version in ["v2", "v3"] {
        for method in ["GET", "POST", "HEAD"] {
            let (code,headers,_) = request(address,&format!("{method} /{version}/debug/channels/fsm-count?int-as-string=invalid HTTP/1.1\r\nHost: localhost\r\nAccept: text/plain\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(code, if method == "GET" { 403 } else { 405 });
            if method != "GET" {
                assert_eq!(headers["allow"], "GET");
            }
        }
    }
    world.stop().await;
}
