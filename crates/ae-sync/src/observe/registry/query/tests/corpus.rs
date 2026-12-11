use super::*;
use serde_json::{Value as Json, json};

fn part(value: &Json) -> Part {
    if let Some(atom) = value["atom"].as_str() {
        Part::atom(atom)
    } else {
        Part::Integer(value["integer"].as_str().unwrap().parse().unwrap())
    }
}
fn decode_entry(value: &Json) -> Entry {
    Entry {
        name: value["name"].as_array().unwrap().iter().map(part).collect(),
        kind: value["type"].as_str().unwrap().into(),
        enabled: value["enabled"].as_bool().unwrap(),
    }
}
fn encode_part(value: &Part) -> Json {
    match value {
        Part::Atom(s) => json!({"atom":s}),
        Part::Integer(n) => json!({"integer":n.to_string()}),
        _ => panic!("retained routing fixture part"),
    }
}

#[test]
fn grouped_facade_preserves_all_retained_native_selection_rows() {
    let native: Json = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_metrics_routing.json"
    ))
    .unwrap();
    assert_eq!(
        native["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(native["rules"].as_array().unwrap().len(), 1056);
    let entries = native["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(decode_entry)
        .collect::<Vec<_>>();
    let rows = native["selections"].as_array().unwrap();
    assert_eq!(rows.len(), 272);
    for (index, row) in rows.iter().enumerate() {
        let atoms = row["known_atoms"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        let mut query = Queries::new(atoms, Default::default()).unwrap();
        let command = hex::decode(row["command"].as_str().unwrap()).unwrap();
        let script = Script::catalogs([entries.clone()]);
        *script.presence.borrow_mut() = entries
            .iter()
            .filter(|e| e.enabled)
            .map(|e| (e.name.clone(), Ok(true)))
            .collect();
        let actual = if row["filtered"].as_bool().unwrap() {
            query.filter(&script, &entries, &[&command])
        } else {
            query.find(
                &script,
                &[&command],
                Status::Enabled,
                &mut Budget::new(Default::default()),
            )
        };
        if row["result"]["ok"] == false {
            assert_eq!(
                actual,
                Err(Error::Parse {
                    command: 0,
                    source: routing::Error::InvalidRule
                }),
                "native selection {index}"
            );
            continue;
        }
        let actual = actual.unwrap();
        assert_eq!(actual.len(), 1);
        assert_eq!(json!(actual[0].entries.iter().map(|e| json!({
            "name":e.name.iter().map(encode_part).collect::<Vec<_>>(), "type":e.kind, "enabled":e.enabled,
        })).collect::<Vec<_>>()), row["result"]["entries"], "native selection {index}");
        let points = actual[0]
            .datapoints
            .as_ref()
            .map(|v| json!(v.iter().map(encode_part).collect::<Vec<_>>()))
            .unwrap_or(json!("default"));
        assert_eq!(
            points, row["result"]["datapoints"],
            "native selection {index}"
        );
    }
}
