use super::*;
use crate::channels::recording::Control;
use ae_channels::startup::init::{CheckError, Error as Init};
use startup::fresh::{AdmissionError, StartError};

fn listener() -> StartError {
    StartError::Opening(ae_channels::opening::Error::Listener(
        ae_channels::listener::manager::Error::Listener(ae_channels::listener::Error::Io(
            std::io::ErrorKind::AddrInUse,
        )),
    ))
}

fn count() -> StartError {
    StartError::Admission(AdmissionError::Admission(
        ae_channels::admission::Error::ChannelCountLimitExceeded,
    ))
}

fn policy() -> StartError {
    StartError::Admission(AdmissionError::Check(CheckError::Native(Init::Rejected(
        "responder_port_not_allowed",
    ))))
}

#[test]
fn trace_distinguishes_startup_reasons_sharing_one_client_response() {
    let trace = Control::new(None);
    trace.start(Default::default()).unwrap();
    let mut expected = vec![];
    let reference: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_listener_start.json"
    )))
    .unwrap();
    let occupied = reference["live"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["case_name"] == "occupied")
        .unwrap();
    assert_eq!(occupied["result"]["stop"], "failed_noise_session_start");
    for (make, reason) in [
        (listener as fn() -> StartError, "failed_noise_session_start"),
        (policy, "responder_port_not_allowed"),
        (count, "channel_count_limit_exceeded"),
    ] {
        let reply = commands::startup_error(&make()).unwrap();
        let frame = jsonrpc::error_response(&reply, Some(&Default::default()), None).unwrap();
        assert_eq!(frame["error"]["code"], -32603);
        assert_eq!(occupied["response"], frame);
        for (category, error) in [
            ("fresh", Error::Fresh(Box::new(make()))),
            (
                "returning",
                Error::Returning(Box::new(startup::returning::Error::Startup(make()))),
            ),
        ] {
            record(&trace, Err(error));
            expected.push(json!({"error":category, "startup_reason":reason}));
        }
    }
    record(
        &trace,
        Err(Error::Fresh(Box::new(StartError::Malformed("port")))),
    );
    record(&trace, Err(Error::Timeout));
    record(&trace, Ok(()));
    expected.extend([
        json!({"error":"fresh"}),
        json!({"error":"timeout"}),
        json!({"error":null}),
    ]);
    trace.stop().unwrap();
    let path = std::env::temp_dir().join(format!(
        "channel-startup-reasons-{}.ndjson",
        std::process::id()
    ));
    trace.save(&path).unwrap();
    let saved = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    let events: Vec<Value> = saved
        .lines()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .filter(|row| row["event"]["component"] == "websocket")
        .map(|row| {
            assert_eq!(row["event"]["name"], "returned");
            row["event"]["fields"].clone()
        })
        .collect();
    assert_eq!(events, expected);
}

fn record(trace: &Control, result: Result<(), Error>) {
    let mut scope = Scope {
        observer: trace.observer("websocket"),
        returned: false,
    };
    scope.returned(&result);
}
