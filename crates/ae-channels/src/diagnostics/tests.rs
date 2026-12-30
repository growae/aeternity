use super::*;
use serde_json::Value as Json;

fn term(value: &Json) -> Value {
    if let Some(atom) = value["atom"].as_str() {
        Value::atom(atom)
    } else if let Some(integer) = value["integer"].as_str() {
        Value::Integer(integer.parse().unwrap())
    } else if let Some(binary) = value["binary"].as_str() {
        Value::Binary(hex::decode(binary).unwrap())
    } else if let Some(list) = value["list"].as_array() {
        Value::List(list.iter().map(term).collect())
    } else if let Some(tuple) = value["tuple"].as_array() {
        Value::Tuple(tuple.iter().map(term).collect())
    } else if let Some(map) = value["map"].as_array() {
        Value::Map(
            map.iter()
                .map(|pair| (term(&pair[0]), term(&pair[1])))
                .collect(),
        )
    } else {
        panic!("unexpected native message term: {value}")
    }
}

#[test]
fn native_hash_shortening_preserves_tagged_messages_and_unrelated_fields() {
    let fixture: Json = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_message_formatting.json"
    ))
    .unwrap();
    let rows = fixture["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 169);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(
            message(term(&row["input"])),
            term(&row["output"]),
            "{index}"
        );
    }
}

#[test]
fn native_signing_errors_preserve_peer_suppression_and_recorded_fields() {
    use crate::{codec, signing::Tag, updates::flow::signing_error_respond};
    use recording::{Capture, Event, Limits};

    // OTP aesc_fsm:maybe_send_error_msg/4, with the session cast and
    // pp_msg result captured before encoding and checked after decoding.
    let fixture: Json = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_error_capture.json"
    ))
    .unwrap();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 32);
    let capture = Capture::new(Limits {
        records: 32,
        ..Default::default()
    })
    .unwrap();
    let output = capture.output(1);
    let mut sent = Vec::new();
    for row in rows {
        let tag = Tag::ALL
            .into_iter()
            .find(|tag| row["tag"] == tag.name())
            .unwrap();
        let code = u16::try_from(row["code"].as_u64().unwrap()).unwrap();
        let respond = signing_error_respond(tag, code);
        assert_eq!(respond, row["wire"].is_string(), "{row}");
        if respond {
            let wire = hex::decode(row["wire"].as_str().unwrap()).unwrap();
            let message = codec::decode(&wire, Default::default()).unwrap();
            output.record(Direction::Outgoing, &message);
            sent.push((row, code, wire));
        }
    }
    let recording = capture.finish();
    assert_eq!(sent.len(), 24);
    assert_eq!(recording.records.len(), sent.len());
    for (record, (row, code, wire)) in recording.records.iter().zip(sent) {
        let Event::Message {
            direction: Direction::Outgoing,
            message,
        } = &record.event
        else {
            panic!("expected a peer send for {row}");
        };
        let recorded = message.message();
        let expected = |id: &Json| {
            Value::Tuple(vec![
                Value::atom(row["kind"].as_str().unwrap()),
                Value::Map(BTreeMap::from([
                    (
                        Value::atom("channel_id"),
                        Value::Binary(hex::decode(id.as_str().unwrap()).unwrap()),
                    ),
                    (Value::atom("round"), Value::Integer(42.into())),
                    (Value::atom("error_code"), Value::Integer(code.into())),
                ])),
            ])
        };
        assert_eq!(peer_message(&recorded), expected(&fixture["display_id"]));
        assert_eq!(logical_message(&recorded), expected(&fixture["channel_id"]));
        assert_eq!(recorded.encode(Default::default()).unwrap(), wire);
    }
}
