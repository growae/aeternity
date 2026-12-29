use super::*;

fn restored(error: restore::Error) -> Error {
    Error::Returning(Box::new(startup::returning::Error::Use(
        startup::UseError::Restore(error),
    )))
}

#[test]
fn missing_state_trees_and_unsigned_state_stop_without_a_json_response() {
    let absent = restore::Error::Cache(cache::Error::Cache(Box::new(
        ae_channels::cache::Error::MissingStateTrees,
    )));
    for error in [absent, restore::Error::MissingSignedState] {
        assert_eq!(rejection(&restored(error)), Rejection::Stop);
    }
}

#[test]
fn final_existing_client_refusal_selects_normal_stop() {
    let (attachment, _receiver) = client::Attachment::new().unwrap();
    let error = Error::Reconnect(Box::new(CommandError::Client(Box::new(
        client::Error::ExistingClient(attachment.id()),
    ))));
    assert_eq!(rejection(&error), Rejection::Stop);
}

#[test]
fn live_owner_loss_before_or_during_reconnect_escapes_websocket_init() {
    for error in [
        Error::StartupUse(Box::new(startup::UseError::Command(CommandError::Closed))),
        Error::Reconnect(Box::new(CommandError::Closed)),
    ] {
        assert_eq!(rejection(&error), Rejection::Exception);
    }
}

#[test]
fn local_runtime_failures_do_not_masquerade_as_ordinary_stops() {
    for error in [
        Error::Timeout,
        Error::StartupUse(Box::new(startup::UseError::Unavailable)),
        Error::Reconnect(Box::new(CommandError::Timeout)),
        Error::StartupUse(Box::new(startup::UseError::Command(CommandError::Capacity))),
        restored(restore::Error::Cache(cache::Error::Capacity)),
    ] {
        assert_eq!(rejection(&error), Rejection::Abort);
    }
}

#[test]
fn restored_responder_out_of_range_listen_port_stops_without_json() {
    use startup::fresh::StartError;
    let restored = |error| Error::Returning(Box::new(startup::returning::Error::Startup(error)));
    assert_eq!(
        rejection(&restored(StartError::Malformed("listen_port"))),
        Rejection::Stop
    );
    for error in [
        StartError::Malformed("port"),
        StartError::Malformed("host"),
        StartError::Unavailable,
        StartError::Timeout,
    ] {
        assert_eq!(rejection(&restored(error)), Rejection::Abort);
    }
}
