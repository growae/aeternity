use super::*;
use serde_json::{Value as Json, json};
use std::convert::Infallible;

fn term(value: &Json) -> Value {
    if let Some(s) = value.get("atom") {
        Value::atom(s.as_str().unwrap())
    } else if let Some(s) = value.get("int") {
        Value::Integer(s.as_str().unwrap().parse().unwrap())
    } else if let Some(s) = value.get("bin") {
        Value::Binary(hex::decode(s.as_str().unwrap()).unwrap())
    } else if let Some(values) = value.get("tuple") {
        Value::Tuple(values.as_array().unwrap().iter().map(term).collect())
    } else if let Some(values) = value.get("map") {
        Value::Map(
            values
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (Value::atom(k), term(v)))
                .collect(),
        )
    } else {
        Value::List(value.as_array().unwrap().iter().map(term).collect())
    }
}
fn options(value: &Json) -> Map {
    value["map"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), term(v)))
        .collect()
}
fn normalized(value: &Value) -> Json {
    match value {
        Value::Atom(s) => json!({"atom":s}),
        Value::Integer(n) => json!({"int":n.to_string()}),
        Value::Binary(b) => json!({"bin":hex::encode(b)}),
        Value::List(v) => json!(v.iter().map(normalized).collect::<Vec<_>>()),
        Value::Tuple(v) => json!({"tuple":v.iter().map(normalized).collect::<Vec<_>>()}),
        Value::Map(v) => {
            json!({"map":v.iter().map(|(k,v)| {let Value::Atom(k)=k else {panic!("atom key")}; (k.clone(),normalized(v))}).collect::<serde_json::Map<_,_>>()})
        }
    }
}
fn result(value: Result<Value, Error>) -> Json {
    match value {
        Ok(value) => json!({"kind":"return","value":normalized(&value)}),
        Err(Error::Rejected(s)) => {
            json!({"kind":"return","value":{"tuple":[{"atom":"error"},{"atom":s}]}})
        }
        Err(Error::Invalid { field, value }) => {
            json!({"kind":"throw","value":{"tuple":[{"atom":"invalid"},{"tuple":[{"atom":field},normalized(&value)]}]}})
        }
        other => panic!("unexpected reference result: {other:?}"),
    }
}
struct Lookup<'a> {
    row: &'a Json,
    calls: Vec<Json>,
}
impl Context for Lookup<'_> {
    type Fault = Infallible;
    async fn account(&mut self, key: [u8; 32]) -> Result<bool, Infallible> {
        let key = hex::encode(key);
        self.calls.push(json!({"account":key}));
        Ok(matches!(
            self.row["accounts"][&key].as_str(),
            Some("basic" | "generalized")
        ))
    }
    async fn port(&mut self, port: &BigInt) -> Result<bool, Infallible> {
        self.calls.push(json!({"port":port.to_string()}));
        Ok(Ports {
            ad_hoc: self.row["ad_hoc"].as_bool().unwrap(),
            listeners: self.row["listeners"].as_array().map(|a| {
                a.iter()
                    .map(|p| p.as_str().unwrap().parse().unwrap())
                    .collect()
            }),
        }
        .allows(port))
    }
}

#[tokio::test]
async fn original_initial_checks_and_option_normalization_match_with_lookup_order() {
    let rows: Json = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_init.json"
    ))
    .unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 1198);
    for row in rows {
        let mut context = Lookup {
            row,
            calls: Vec::new(),
        };
        let input = options(&row["options"]);
        let actual = match row["action"].as_str().unwrap() {
            "check" => match check(&input, &term(&row["port"]), &mut context).await {
                Ok(()) => result(Ok(Value::atom("ok"))),
                Err(CheckError::Native(e)) => result(Err(e)),
                Err(CheckError::Context(e)) => match e {},
            },
            "normalize" => result(normalize(&input).map(|v| options::term_map(&v))),
            _ => unreachable!(),
        };
        assert_eq!(actual, row["output"], "{}", row["name"]);
        assert_eq!(json!(context.calls), row["calls"], "{}: calls", row["name"]);
    }
}

#[tokio::test]
async fn operational_lookup_failures_are_not_native_account_or_port_rejections() {
    struct Broken {
        port: bool,
        calls: usize,
    }
    impl Context for Broken {
        type Fault = &'static str;
        async fn account(&mut self, _: [u8; 32]) -> Result<bool, Self::Fault> {
            self.calls += 1;
            if self.port {
                Ok(true)
            } else {
                Err("unavailable")
            }
        }
        async fn port(&mut self, _: &BigInt) -> Result<bool, Self::Fault> {
            self.calls += 1;
            Err("config unavailable")
        }
    }
    let rows: Json = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_init.json"
    ))
    .unwrap();
    let mut input = options(&rows[0]["options"]);
    for (k, n) in [
        ("initiator_amount", 20),
        ("responder_amount", -5),
        ("push_amount", 10),
        ("channel_reserve", 1),
    ] {
        input.insert(k.into(), Value::integer(n));
    }
    for port in [false, true] {
        let mut context = Broken { port, calls: 0 };
        assert!(matches!(
            check(&input, &Value::integer(3014), &mut context).await,
            Err(CheckError::Context(_))
        ));
        assert_eq!(context.calls, if port { 3 } else { 1 });
    }
}

#[test]
fn local_budgets_do_not_coerce_native_signed_or_unchecked_options() {
    let input: Map = [
        ("role".into(), Value::atom("responder")),
        ("log_keep".into(), Value::Integer(BigInt::from(1) << 160)),
        ("ttl".into(), Value::integer(-1)),
    ]
    .into();
    let normalized = normalize(&input).unwrap();
    assert_eq!(normalized["log_keep"], input["log_keep"]);
    assert_eq!(normalized["ttl"], Value::integer(-1));
    let mut huge = input;
    huge.insert("log_keep".into(), Value::Integer(BigInt::from(1) << 32768));
    assert_eq!(normalize(&huge), Err(Error::Capacity));
}
