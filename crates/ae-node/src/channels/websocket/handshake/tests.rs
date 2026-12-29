use super::*;
use crate::channels::recording::{Control, Observer};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

fn request(target: &str) -> String {
    format!(
        "GET {target} HTTP/1.1\r\nHost: example.invalid\r\nConnection: Upgrade\r\n\
         Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    )
}
async fn pair(target: &str) -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    client.write_all(request(target).as_bytes()).await.unwrap();
    (server, client)
}
async fn exchange(
    observer: &Observer,
    target: &str,
    expected: u16,
    params: Option<Result<usize, core::Failure>>,
) {
    let (server, mut client) = pair(target).await;
    match accept(server, &Config::default(), observer).await {
        Ok(upgrade) => {
            let bytes = target.split_once('?').map_or(0, |(_, qs)| qs.len());
            assert_eq!(upgrade.query_bytes, bytes);
            assert_eq!(Some(upgrade.params.map(|_| bytes)), params, "{target}");
        }
        Err(Error::NativeStartup(core::Failure::MalformedQuery)) if expected == 400 => (),
        Err(Error::Transport(error)) if matches!(expected, 404 | 500) => {
            assert!(
                matches!(*error,tungstenite::Error::Http(ref r) if r.status().as_u16()==expected)
            );
        }
        Err(error) => panic!("{target} {error:?}"),
    }
    let mut response = String::new();
    timeout(Duration::from_secs(5), client.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(
        headers.starts_with(&format!("HTTP/1.1 {expected} ")),
        "{target} {response}"
    );
    assert!(body.is_empty(), "{target}");
    let has = |header: &str| headers.lines().any(|s| s.eq_ignore_ascii_case(header));
    assert_eq!(has("upgrade: websocket"), expected == 101, "{target}");
    assert_eq!(has("connection: Upgrade"), expected == 101, "{target}");
    let challenge = headers
        .lines()
        .filter_map(|s| s.split_once(": "))
        .find(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-accept"))
        .map(|(_, v)| v);
    assert_eq!(
        challenge,
        (expected == 101).then_some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    );
    if expected != 101 {
        assert!(has("content-length: 0"), "{target} {response}");
    }
}

#[tokio::test]
async fn channel_routes_then_parses_query_before_the_upgrade() {
    let control = Control::new(None);
    let observer = control.observer("websocket");
    // Cowboy stream commands with the original sc_ws_handler:init/2.
    for path in [
        "/channel",
        "/channel/",
        "/channels",
        "/channel/extra",
        "/channel//",
    ] {
        let found = matches!(path, "/channel" | "/channel/");
        for qs in [
            "slogan=",
            "protocol=json-rpc&role=responder",
            "a=1&&a=2&flag&slogan=hello+world%21",
            "slogan=10%25",
            "protocol=other",
        ] {
            exchange(
                &observer,
                &format!("{path}?{qs}"),
                if found { 101 } else { 404 },
                found.then_some(Ok(qs.len())),
            )
            .await;
        }
        for qs in [
            "slogan=10%",
            "name=%2",
            "value=%x9",
            "=missing",
            "foo=1&=bad",
        ] {
            exchange(
                &observer,
                &format!("{path}?{qs}"),
                if found { 400 } else { 404 },
                None,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn empty_parsed_query_follows_shipped_traces_across_log_level_changes() {
    use crate::operational_log::{Level, Owner, Settings};
    let root = std::env::temp_dir().join(format!("channel-upgrade-log-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let mut settings = Settings {
        root: root.clone(),
        level: None,
        hwm: None,
        history_layout: None,
    };
    let owner = Owner::open(settings.clone(), Default::default()).unwrap();
    let logger = owner.handle();
    let control = Control::new(Some(logger.channel_output()));
    let observer = control.observer("websocket");
    for level in [
        None,
        Some(Level::Info),
        Some(Level::Warning),
        Some(Level::Error),
        Some(Level::None),
        Some(Level::Debug),
    ] {
        settings.level = level;
        logger.configure(settings.clone()).unwrap();
        if level == Some(Level::Info) {
            control.start(Default::default()).unwrap();
        }
        for path in ["/channel", "/channel/"] {
            for suffix in ["", "?", "?&&"] {
                exchange(&observer, &format!("{path}{suffix}"), 500, None).await;
            }
        }
        exchange(&observer, "/channel?foo", 101, Some(Ok(3))).await;
        exchange(&observer, "/channel?slogan=", 101, Some(Ok(7))).await;
        exchange(&observer, "/channel?=missing", 400, None).await;
        exchange(&observer, "/channels", 404, None).await;
    }
    assert_eq!(control.status()["records"], 0);
    assert_eq!(owner.shutdown().await.unwrap().accepted, 0);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn unlogged_empty_query_and_local_pair_budget_keep_their_upgrade_timing() {
    let control = Control::new(None);
    let observer = control.observer("websocket");
    for recording in [false, true] {
        if recording {
            control.start(Default::default()).unwrap();
        }
        for path in ["/channel", "/channel/"] {
            for suffix in ["", "?", "?&&"] {
                let bytes = suffix.trim_start_matches('?').len();
                exchange(&observer, &format!("{path}{suffix}"), 101, Some(Ok(bytes))).await;
            }
        }
    }
    let query = "a=1&".repeat(128);
    exchange(
        &observer,
        &format!("/channel?{query}"),
        101,
        Some(Ok(query.len())),
    )
    .await;
    exchange(
        &observer,
        &format!("/channel?{query}a=1"),
        101,
        Some(Err(core::Failure::Capacity)),
    )
    .await;
}

#[tokio::test]
async fn local_header_limit_still_precedes_channel_query_handling() {
    let config = Config {
        header_bytes: 1024,
        ..Default::default()
    };
    let control = Control::new(None);
    let observer = control.observer("websocket");
    let mut target = "/channel?slogan=".to_string();
    target.push_str(&"a".repeat(config.header_bytes - request(&target).len()));
    assert_eq!(request(&target).len(), 1024);
    let (server, _client) = pair(&target).await;
    let upgrade = accept(server, &config, &observer).await.unwrap();
    assert!(upgrade.params.is_ok());
    drop(upgrade);
    target.push('%');
    assert_eq!(request(&target).len(), 1025);
    let (server, _client) = pair(&target).await;
    let Err(Error::Transport(error)) = accept(server, &config, &observer).await else {
        panic!("expected header limit")
    };
    assert!(matches!(*error,tungstenite::Error::Io(ref e) if e.kind()==io::ErrorKind::InvalidData));
}

#[tokio::test]
async fn synchronous_owner_failure_sends_only_close_1011() {
    let control = Control::new(None);
    let observer = control.observer("websocket");
    let config = Config::default();
    for error in [
        Error::OwnerClosed,
        Error::OwnerException("bad_action_from_state_function"),
        Error::Timeout,
    ] {
        let callback_exit = !matches!(error, Error::Timeout);
        let (server, mut client) = pair("/channel").await;
        let mut socket = accept(server, &config, &observer).await.unwrap().socket;
        let result = super::super::finish_request(&mut socket, &config, Err(error)).await;
        assert!(result.is_err());
        drop(socket);

        let mut wire = Vec::new();
        timeout(Duration::from_secs(5), client.read_to_end(&mut wire))
            .await
            .unwrap()
            .unwrap();
        let end = wire.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        assert!(wire.starts_with(b"HTTP/1.1 101 "));
        if callback_exit {
            assert_eq!(&wire[end..], &[0x88, 0x02, 0x03, 0xf3]);
        } else {
            assert!(wire[end..].is_empty());
        }
    }
}

#[tokio::test]
async fn client_closes_keep_the_status_code_and_drop_the_reason() {
    let control = Control::new(None);
    let observer = control.observer("websocket");
    let config = Config::default();
    for input in [
        None,
        Some((1000u16, "")),
        Some((1000, "done")),
        Some((1001, "à bientôt")),
        Some((4001, "closing channel")),
    ] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let (upgrade, client) = tokio::join!(
            accept(server, &config, &observer),
            tokio_tungstenite::client_async("ws://localhost/channel", client),
        );
        let mut server = upgrade.unwrap().socket;
        let (mut client, _) = client.unwrap();
        client
            .close(input.map(|(code, reason)| CloseFrame {
                code: code.into(),
                reason: reason.into(),
            }))
            .await
            .unwrap();
        let Some(Ok(Message::Close(frame))) = server.next().await else {
            panic!("expected client close");
        };
        super::super::acknowledge_close(server, frame, &config)
            .await
            .unwrap();
        let Some(Ok(Message::Close(reply))) = timeout(Duration::from_secs(5), client.next())
            .await
            .unwrap()
        else {
            panic!("missing close acknowledgement");
        };
        assert_eq!(
            reply,
            input.map(|(code, _)| CloseFrame {
                code: code.into(),
                reason: Default::default(),
            })
        );
    }
}
