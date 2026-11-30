use super::*;
use serde_json::{Value as J, json};
use std::sync::LazyLock;
mod actions;
static NATIVE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_interactive_syntax.json"
    ))
    .unwrap()
});
fn item(i: Item) -> J {
    let mut out = json!({"name":i.name});
    if let Some(value) = i.value {
        out["value"] = match value {
            Value::Text(s) => json!({"string":s}),
            Value::Integer(n) => json!({"integer":n.to_string()}),
            Value::Boolean(b) => json!({"atom":b}),
            Value::Binary(b) => json!({"binary":hex::encode(b)}),
        };
    }
    out
}
#[test]
fn original_tokenization_and_command_lookup_cover_every_operational_menu() {
    let mut failures = 0;
    for row in NATIVE["rows"].as_array().unwrap() {
        let line = row["line"].as_str().unwrap();
        let tokens = match token::tokens(line).unwrap() {
            None => J::Bool(false),
            Some(tokens) => J::Array(
                tokens
                    .into_iter()
                    .map(|t| match t {
                        token::Token::Word(s) => json!(["token", s]),
                        token::Token::Space => json!("space"),
                        token::Token::Quoted(s) => json!(["string", s]),
                        token::Token::Partial(s) => json!(["part_string", s]),
                    })
                    .collect(),
            ),
        };
        assert_eq!(tokens, row["tokens"], "tokenization {line:?}");
        let result = parse(line);
        if row["lookup"]["exception"].is_string() {
            assert_eq!(result, Err(Error::UnsupportedSyntax), "lookup {line:?}");
            failures += 1;
            continue;
        }
        let result = match result {
            Ok(p) => {
                json!({"commands":p.commands.into_iter().map(item).collect::<Vec<_>>(),"items":p.parameters.into_iter().map(item).collect::<Vec<_>>(),"action":p.action.is_some()})
            }
            Err(Error::Message(message)) => json!({"error":message}),
            other => panic!("lookup {line:?}: {other:?}"),
        };
        assert_eq!(result, row["lookup"], "lookup {line:?}");
    }
    assert_eq!(NATIVE["rows"].as_array().unwrap().len(), 487);
    assert_eq!(failures, 8);
}
#[test]
fn original_completion_preserves_prefixes_leaf_help_boolean_choices_and_spacing() {
    let mut failures = 0;
    for row in NATIVE["rows"].as_array().unwrap() {
        let line = row["line"].as_str().unwrap();
        let result = complete(line);
        if row["expand"]["exception"].is_string() {
            assert_eq!(result, Err(Error::UnsupportedSyntax), "complete {line:?}");
            failures += 1;
            continue;
        }
        let result = result.unwrap_or_else(|e| panic!("complete {line:?}: {e:?}"));
        assert_eq!(
            json!({"found":if result.found {"yes"} else {"no"},"extra":result.extra,"menu":result.menu}),
            row["expand"],
            "complete {line:?}"
        );
    }
    assert_eq!(failures, 21);
}
fn schema(nodes: &[Node]) -> J {
    J::Array(nodes.iter().map(|n| json!({
        "name":n.name,"desc":n.desc,"role":if n.command {"cmd"} else {"schema"},
        "node_type":if n.leaf {"leaf"} else {"container"},"action":n.action.is_some(),
        "type":match n.field { Field::None=>json!("none"),Field::String=>json!("string"),Field::Boolean=>json!("boolean"),Field::U32=>json!("uint32"),Field::Gas=>json!("uint64"),Field::Peer=>json!(["aecli","peer_pubkey"]),Field::Transaction=>json!(["aecli","tx_hash"]) },
        "children":schema(n.children),
    })).collect())
}
#[test]
fn command_schema_actions_and_input_limits_are_explicit() {
    assert_eq!(schema(menu::ROOT), NATIVE["schema"]);
    for (line, action) in [
        ("show", Action::Status),
        ("show status", Action::Status),
        (
            "show peers connected outbound",
            Action::Peers(Peers::Outbound),
        ),
        ("show forks", Action::Forks),
        ("show tx_pool", Action::PoolSummary),
        ("show tx_pool size", Action::PoolSize),
        ("show tx_pool miner_gas_price", Action::GasPrice),
        ("show tx_pool transaction", Action::PoolInspect),
        ("admin peers add", Action::PeerAdd),
        ("admin peers remove", Action::PeerRemove),
        ("admin peers block", Action::PeerBlock),
        ("admin peers unblock", Action::PeerUnblock),
        ("admin tx_pool set", Action::GasSet),
        ("admin tx_pool delete", Action::PoolDelete),
        ("exit", Action::Exit),
    ] {
        assert_eq!(parse(line).unwrap().action, Some(action));
    }
    assert_eq!(parse("admin").unwrap().action, None);
    for line in [
        "x".repeat(MAX_LINE_BYTES + 1),
        format!("show{}", " ".repeat(MAX_TOKENS + 1)),
    ] {
        assert_eq!(parse(&line), Err(Error::Limit));
        assert_eq!(complete(&line), Err(Error::Limit));
    }
    assert!(!Action::Status.mutates());
    assert!(!Action::Forks.mutates());
    assert!(Action::GasSet.mutates());
    assert_eq!(
        parse("show forks top -0").unwrap().parameters[0].value,
        Some(Value::Integer(0))
    );
    assert_eq!(
        parse("admin tx_pool set minimum_gas_price 18446744073709551615")
            .unwrap()
            .parameters[0]
            .value,
        Some(Value::Integer(u64::MAX))
    );
    assert_eq!(
        parse("show forks depth 1 depth 2"),
        Err(Error::Message("Unkown parameter"))
    );
}
