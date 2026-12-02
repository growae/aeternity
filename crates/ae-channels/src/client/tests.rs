use super::*;
use serde_json::{Value as J, json};
use std::sync::LazyLock;
static NATIVE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_client_reports.json"
    ))
    .unwrap()
});
fn key(n: u8) -> [u8; 32] {
    let mut a = [0; 32];
    a[31] = n;
    a
}
#[test]
fn original_client_report_filters_envelopes_and_token_notices_match() {
    for row in NATIVE["reports"].as_array().unwrap() {
        let token = cache::Token::from_bytes(key(9));
        let name = row["info"].as_str().unwrap();
        let info = if name == "fsm_up" {
            json!(["fsm_up",{"token":token.for_client()}])
        } else {
            json!(name)
        };
        let message = Report::decorate(
            row["tag"].as_str().unwrap().into(),
            info,
            None,
            row["channel"].as_bool().unwrap().then_some(key(3)),
            matches!(name, "funding_signed" | "funding_created"),
            Some(&token),
        );
        let prepared = prepare(
            row["enabled"].as_bool().unwrap(),
            row["connected"].as_bool().unwrap(),
            message,
        );
        let mut sent = vec![];
        let mut log = vec![];
        if let Some(report) = prepared.report {
            let mut message = json!({"type":"report","tag":report.tag,"info":report.info});
            if let Some(channel) = report.channel {
                message["channel_id"] = json!(hex::encode(channel));
            }
            if let Some(token) = report.fsm_id {
                message["fsm_id"] = json!({"token":token.for_client()});
            }
            if prepared.send {
                sent.push(message.clone());
            }
            log.push(json!({"operation":"rpt","tag":report.tag,"message":message}));
        }
        assert_eq!(json!(sent), row["sent"], "{row}");
        assert_eq!(json!(log), row["log"], "{row}");
    }
    assert_eq!(NATIVE["reports"].as_array().unwrap().len(), 320);
}
fn boolean(v: &J) -> Option<bool> {
    match v.as_str() {
        Some("true") => Some(true),
        Some("false") => Some(false),
        _ => None,
    }
}
#[test]
fn original_report_policy_normalization_and_typed_cache_round_trip_match() {
    for row in NATIVE["policies"].as_array().unwrap() {
        let input = &row["input"];
        let role = if input["role"] == "initiator" {
            Role::Initiator
        } else {
            Role::Responder
        };
        let overrides = match input.get("report") {
            None => Overrides::Absent,
            Some(J::Object(map)) => {
                Overrides::Map(map.iter().map(|(k, v)| (k.clone(), boolean(v))).collect())
            }
            _ => Overrides::Invalid,
        };
        let flags = Flags::normalize(overrides, boolean(&input["report_info"]));
        let keep = input["log_keep"].as_u64().map(|n| n as usize);
        let policy = Policy::normalize(role, flags, keep, boolean(&input["keep_running"])).unwrap();
        assert_eq!(json!(policy.flags.0), row["flags"]);
        assert_eq!(json!(policy.log_keep), row["keep"]);
        assert_eq!(json!(policy.keep_running), row["keep_running"]);
        let mut options = cache::Options::from([("connection".into(), vec![1, 2, 3])]);
        policy.write_cache(&mut options).unwrap();
        assert_eq!(Policy::from_cache(&options, role).unwrap(), policy);
        assert_eq!(options["connection"], vec![1, 2, 3]);
    }
    let mut options = cache::Options::new();
    Policy::default().write_cache(&mut options).unwrap();
    options.insert("report".into(), vec![0; 65]);
    assert_eq!(
        Policy::from_cache(&options, Role::Initiator),
        Err(Error::Malformed)
    );
    assert_eq!(
        Policy::normalize(
            Role::Initiator,
            Flags::default(),
            Some(MAXIMUM_KEEP + 1),
            None
        ),
        Err(Error::Capacity)
    );
}
#[test]
fn original_log_window_transitions_and_history_filters_match() {
    for trace in NATIVE["windows"].as_array().unwrap() {
        let mut window = window::Window::new(trace["keep"].as_u64().unwrap() as usize).unwrap();
        for row in trace["steps"].as_array().unwrap() {
            let value = row["value"].as_u64().unwrap();
            let result = match row["op"].as_str().unwrap() {
                "add" => {
                    window.add_new(value);
                    J::Null
                }
                "keep" => {
                    window.change_keep(value as usize).unwrap();
                    J::Null
                }
                "pop" => window.pop().map_or(json!("empty"), |v| json!(v)),
                _ => unreachable!(),
            };
            assert_eq!(result, row["result"]);
            assert_eq!(
                json!(window.iter().copied().collect::<Vec<_>>()),
                row["items"]
            );
            assert_eq!(json!(window.len()), row["size"]);
        }
    }
    let mut log = window::Window::new(10).unwrap();
    for (operation, tag, n) in [
        ("rpt", "info", 1),
        ("rcv", "update", 2),
        ("rpt", "update", 3),
        ("snd", "info", 4),
        ("rpt", "info", 5),
    ] {
        log.add(Entry {
            operation: operation.into(),
            tag: tag.into(),
            timestamp: (0, 0, n),
            value: n,
        });
    }
    for row in NATIVE["history"].as_array().unwrap() {
        let filter =
            |key: &str| (row[key] != "all").then(|| vec![row[key].as_str().unwrap().to_owned()]);
        let operations = filter("type");
        let tags = filter("tag");
        let got = history(
            &log,
            row["n"].as_i64().unwrap(),
            operations.as_deref(),
            tags.as_deref(),
        );
        assert_eq!(
            json!(got.iter().map(|e| e.value).collect::<Vec<_>>()),
            row["items"]
        );
    }
}
