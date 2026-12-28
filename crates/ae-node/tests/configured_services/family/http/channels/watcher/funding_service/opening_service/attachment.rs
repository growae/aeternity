use super::*;
use ae_channels::codec::Message;

#[derive(Clone, Copy)]
pub(in super::super) enum Case {
    Accept,
    RouteExpired,
    MissingTimeout,
    ValidSignature,
    MissingSignature,
    ExpiredThenSignature,
    ClientDrop,
    Stop,
    Shutdown,
}
async fn check(case: Case) {
    super::super::run(super::super::Case::Opening(super::Case::Attachment(case))).await;
}
#[tokio::test]
async fn attachment_lookup_cancels_event_timer_until_valid_callback_returns() {
    check(Case::Accept).await;
}
#[tokio::test]
async fn expired_route_during_account_read_allows_another_open_on_the_same_listener() {
    check(Case::RouteExpired).await;
}
#[tokio::test]
async fn rejected_attachment_rearms_idle_timer_after_blocked_lookup() {
    check(Case::MissingTimeout).await;
}
#[tokio::test]
async fn attachment_reply_precedes_queued_signature_and_first_open_forwarding() {
    check(Case::ValidSignature).await;
}
#[tokio::test]
async fn rejected_attachment_reply_precedes_queued_signature() {
    check(Case::MissingSignature).await;
}
#[tokio::test]
async fn attachment_drains_expired_command_before_next_pre_open_signature() {
    check(Case::ExpiredThenSignature).await;
}
#[tokio::test]
async fn attachment_lookup_finishes_before_queued_client_disconnect() {
    check(Case::ClientDrop).await;
}
#[tokio::test]
async fn explicit_stop_interrupts_owned_attachment_lookup() {
    check(Case::Stop).await;
}
#[tokio::test]
async fn runtime_retirement_interrupts_owned_attachment_lookup() {
    check(Case::Shutdown).await;
}

fn signed() -> ae_execution::channels::state::Signed {
    let rows: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_client_signing.json"
    )))
    .unwrap();
    ae_execution::channels::state::Signed::decode(
        &hex::decode(rows["cases"][0]["signed"].as_str().unwrap()).unwrap(),
    )
    .unwrap()
}
fn native(lookup: &str, queued: &str) -> serde_json::Value {
    let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_attachment_events.json"
    )))
    .unwrap();
    assert_eq!(rows.len(), 4);
    let row = rows
        .into_iter()
        .find(|row| row["lookup"] == lookup && row["queued"] == queued)
        .unwrap();
    assert_eq!(row["blocked_past_timer"], true);
    assert_eq!(row["timer_rearmed"], true);
    row
}
pub(super) async fn run(case: Case, handle: &ae_node::runtime::Handle, input: super::Input) {
    let super::Input {
        listener,
        mut setup,
        admission,
        budget,
    } = input;
    let missing = matches!(case, Case::MissingTimeout | Case::MissingSignature);
    if missing {
        setup.terms.initiator = [13; 32];
    }
    let address = listener.local_addr();
    let config = Config {
        timeouts: ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
            "awaiting_open".into(),
            ae_channels::timers::Value::Milliseconds(500.into()),
        )]))
        .unwrap(),
        ..Default::default()
    };
    let importer = handle.importer().unwrap();
    // Hold the shared executor's entire byte allowance. Wildcard account reads
    // wait without opening a database snapshot or blocking this runtime.
    let held = importer.service_work_wait(128 << 20).await.unwrap();
    let (mut service, mut client) = handle
        .start_channel_opening(Request::Accept(Box::new(listener)), config)
        .unwrap();
    up(&mut client).await;
    let mut peer = opening::connect_pending(
        address,
        setup.clone(),
        &admission,
        budget.clone(),
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    let sender = peer.sender();
    sender
        .try_send(&peer.open([9; 32]).unwrap(), deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    // This exceeds the initial event timer. Remaining alive with keep_running
    // disabled proves request arrival cancelled it before lookup blocked.
    assert!(matches!(
        service
            .finish(Instant::now() + Duration::from_millis(750))
            .await,
        Err(Error::Timeout)
    ));
    if matches!(case, Case::RouteExpired) {
        // Wait for the first route to close while the account lookup is
        // still blocked. Only the replacement may reach the client.
        assert!(
            tokio::time::timeout_at(deadline(), peer.receive())
                .await
                .unwrap()
                .is_none()
        );
        peer.shutdown().await;
        drop(held);
        let replacement = opening::connect(
            address,
            [10; 32],
            setup,
            &admission,
            budget,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("channel_open".into())
        );
        service.stop();
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Stopped)
        ));
        replacement.shutdown().await;
        return;
    }
    if matches!(case, Case::Stop | Case::Shutdown) {
        if matches!(case, Case::Stop) {
            service.stop();
        } else {
            handle.request_shutdown();
        }
        let result = service.finish(deadline()).await;
        assert!(matches!(
            (case, result),
            (Case::Stop, Err(Error::Stopped)) | (Case::Shutdown, Err(Error::Runtime(_)))
        ));
        drop(held);
        return;
    }
    if matches!(case, Case::ClientDrop) {
        drop(client);
        assert!(matches!(
            service
                .finish(Instant::now() + Duration::from_millis(30))
                .await,
            Err(Error::Timeout)
        ));
        drop(held);
        let reason = match service.finish(deadline()).await {
            Err(Error::ClientDisconnected) => "client_disconnected",
            _ => panic!("client disconnect must follow attachment callback"),
        };
        assert_eq!(reason, native("basic", "client_down")["reason"]);
        return;
    }
    let mut expired = if matches!(case, Case::ExpiredThenSignature) {
        let mut ticket = service
            .handle
            .submit_signature(
                SignTag::Create,
                signed(),
                Instant::now() + Duration::from_millis(20),
            )
            .unwrap();
        assert!(matches!(
            ticket
                .wait(Instant::now() + Duration::from_millis(40))
                .await,
            Err(CommandError::Timeout)
        ));
        Some(ticket)
    } else {
        None
    };
    let mut signature = if matches!(
        case,
        Case::ValidSignature | Case::MissingSignature | Case::ExpiredThenSignature
    ) {
        let mut ticket = service
            .handle
            .submit_signature(SignTag::Create, signed(), deadline())
            .unwrap();
        assert!(matches!(
            ticket
                .wait(Instant::now() + Duration::from_millis(30))
                .await,
            Err(CommandError::Timeout)
        ));
        Some(ticket)
    } else {
        None
    };
    drop(held);
    if let Some(ticket) = expired.as_mut() {
        assert!(matches!(
            ticket.wait(deadline()).await,
            Err(CommandError::Timeout)
        ));
        assert!(matches!(
            ticket.wait(deadline()).await,
            Err(CommandError::Completed)
        ));
    }
    if let Some(ticket) = signature.as_mut() {
        assert!(matches!(
            ticket.wait(deadline()).await,
            Err(CommandError::Protocol)
        ));
        let reason = match service.finish(deadline()).await {
            Err(Error::Opening(opening::Error::Protocol)) => "protocol_error",
            _ => panic!("queued signature must precede channel_open"),
        };
        assert_eq!(
            reason,
            native(if missing { "missing" } else { "basic" }, "signature")["reason"]
        );
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ae_node::channels::client::ExitReason::Atom(
                "protocol_error".into()
            ))
        );
        assert!(
            client.recv(deadline()).await.is_err(),
            "channel_open must not be reported before the queued signature"
        );
        return;
    }
    if missing {
        // There was no stale event timeout during the callback; after rejection
        // the callback starts a fresh idle interval (and so do routing retries).
        assert!(matches!(
            service
                .finish(Instant::now() + Duration::from_millis(100))
                .await,
            Err(Error::Timeout)
        ));
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("timeout".into())
        );
        let reason = match service.finish(deadline()).await {
            Err(Error::EventTimeout(state)) if state == "awaiting_open" => "normal",
            _ => panic!("fresh idle timeout after rejected attachment"),
        };
        assert_eq!(reason, native("missing", "none")["reason"]);
    } else {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("channel_open".into())
        );
        let frame = tokio::time::timeout_at(deadline(), peer.receive())
            .await
            .unwrap()
            .unwrap();
        let Message::ChannelAccept(message) = frame.message().unwrap() else {
            panic!("channel_accept")
        };
        peer.check_accept(&message).unwrap();
        drop(frame);
        service.stop();
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Stopped)
        ));
    }
}
