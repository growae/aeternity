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
