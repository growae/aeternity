use super::*;
use serde_json::{Value as Json, json};
use std::convert::Infallible;

fn native<T>(value: std::result::Result<T, PrepareError<Infallible>>) -> Result<T> {
    match value {
        Ok(value) => Ok(value),
        Err(PrepareError::Native(error)) => Err(error),
        Err(PrepareError::Context(error)) => match error {},
    }
}

fn norm(value: &Value) -> Json {
    match value {
        Value::Atom(s) => json!({"atom":s}),
        Value::Integer(n) => json!({"int":n.to_string()}),
        Value::Binary(b) => json!({"bin":hex::encode(b)}),
        Value::List(values) => Json::Array(values.iter().map(norm).collect()),
        Value::Tuple(values) => json!({"tuple":values.iter().map(norm).collect::<Vec<_>>()}),
        Value::Map(values) => json!({"map":values.iter().map(|(k,v)| {
            let Value::Atom(k) = k else { panic!("non-atom option key") };
            (k.clone(), norm(v))
        }).collect::<serde_json::Map<_,_>>()}),
    }
}
fn error(error: &Error) -> Json {
    match error {
        Error::Atom(s) => json!({"atom":s}),
        Error::Field { name, reason } => json!({"tuple":[{"atom":name},{"atom":reason}]}),
        Error::Broken(_) => panic!("unused startup error"),
    }
}
fn result(value: Result<Prepared>) -> Json {
    match value {
        Ok(value) => {
            let mut options = norm(&options::term_map(&value.options));
            if let Some(token) = value.token {
                options["map"]["existing_fsm_id_wrapper"] = json!({"token":token.for_client()});
            }
            json!({"kind":"ok", "handler":{
                "role":norm(&role_value(value.handler.role)),
                "host":norm(&value.handler.host.unwrap_or_else(|| Value::atom("undefined"))),
                "port":norm(&value.handler.port)}, "options":options})
        }
        Err(Failure::Rejected(e)) => json!({"kind":"error","reason":error(&e)}),
        Err(Failure::InvalidProtocol) => {
            json!({"kind":"exception","reason":{"atom":"invalid_protocol"}})
        }
        Err(Failure::LookupRole(e)) => {
            json!({"kind":"exception","reason":{"tuple":[{"atom":"case_clause"},{"tuple":[{"atom":"error"},error(&e)]}]}})
        }
        Err(Failure::MalformedQuery) => json!({"kind":"query_error"}),
        Err(Failure::Capacity) => panic!("reference within resource budget"),
    }
}
struct Lookup<'a> {
    row: &'a Json,
    calls: Vec<Json>,
}
impl Context for Lookup<'_> {
    type Fault = Infallible;
    async fn admit(&mut self) -> std::result::Result<bool, Infallible> {
        self.calls.push(json!({"name":"admit"}));
        Ok(self.row["admit"].as_bool().unwrap())
    }
    async fn running(
        &mut self,
        channel: [u8; 32],
        role: Role,
    ) -> std::result::Result<bool, Infallible> {
        self.calls.push(json!({"name":"running","channel":hex::encode(channel),"role":match role { Role::Initiator=>"initiator",Role::Responder=>"responder" }}));
        Ok(self.row["live"].as_bool().unwrap())
    }
    async fn channel(
        &mut self,
        channel: [u8; 32],
    ) -> std::result::Result<std::result::Result<Channel, Error>, Infallible> {
        self.calls
            .push(json!({"name":"channel","channel":hex::encode(channel)}));
        if !self.row["chain"].as_bool().unwrap() {
            return Ok(Err(Error::atom("not_found")));
        }
        let mut initiator = [0; 32];
        initiator[31] = 1;
        let mut responder = [0; 32];
        responder[31] = 2;
        Ok(Ok(Channel {
            initiator,
            responder,
            lock_period: 17.into(),
            channel_reserve: 3.into(),
            initiator_amount: 120.into(),
            responder_amount: 80.into(),
        }))
    }
}

#[tokio::test]
async fn original_startup_values_errors_and_ordered_admission_lookups() {
    let rows: Json = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_startup.json"
    ))
    .unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 762);
    for row in rows {
        let mut context = Lookup {
            row,
            calls: Vec::new(),
        };
        let actual =
            match Params::parse(row["query"].as_str().unwrap().as_bytes(), Limits::default()) {
                Ok(params) => result(native(prepare(&params, &mut context).await)),
                Err(error) => result(Err(error)),
            };
        assert_eq!(actual, row["output"], "{}", row["name"]);
        assert_eq!(
            json!(context.calls),
            row["calls"],
            "{}: lookup order",
            row["name"]
        );
    }
}

#[test]
fn query_limits_count_duplicates_and_distinguish_native_malformed_input() {
    let limits = Limits {
        query_bytes: 5,
        pairs: 1,
    };
    assert!(Params::parse(b"a=123", limits).is_ok());
    assert!(matches!(
        Params::parse(b"a=1234", limits),
        Err(Failure::Capacity)
    ));
    assert!(matches!(
        Params::parse(b"a&a", limits),
        Err(Failure::Capacity)
    ));
    assert!(Params::parse(b"&&a&&", limits).is_ok());
    assert!(
        matches!(Params::parse(b"a=%ff", limits).unwrap().get("a"), Some(Value::Binary(b)) if b == &[255])
    );
    for invalid in [b"a=%0".as_slice(), b"a=%xx", b"=a"] {
        assert!(matches!(
            Params::parse(invalid, limits),
            Err(Failure::MalformedQuery)
        ));
    }
    assert!(
        Params::parse(
            b"",
            Limits {
                query_bytes: 0,
                pairs: 0
            }
        )
        .is_ok()
    );
}

struct Faulty {
    fail: &'static str,
    calls: Vec<&'static str>,
}
impl Faulty {
    fn step(&mut self, name: &'static str) -> std::result::Result<(), &'static str> {
        self.calls.push(name);
        if self.fail == name { Err(name) } else { Ok(()) }
    }
}
impl Context for Faulty {
    type Fault = &'static str;
    async fn admit(&mut self) -> std::result::Result<bool, Self::Fault> {
        self.step("admit")?;
        Ok(true)
    }
    async fn running(&mut self, _: [u8; 32], _: Role) -> std::result::Result<bool, Self::Fault> {
        self.step("running")?;
        Ok(false)
    }
    async fn channel(
        &mut self,
        _: [u8; 32],
    ) -> std::result::Result<std::result::Result<Channel, Error>, Self::Fault> {
        self.step("channel")?;
        Ok(Err(Error::atom("not_found")))
    }
}

#[tokio::test]
async fn backend_faults_abort_without_becoming_native_not_found_or_admission_rejections() {
    let stages = ["admit", "running", "channel"];
    for protocol in ["protocol=json-rpc&", ""] {
        let query = format!(
            "{protocol}role=responder&port=3014&existing_channel_id={}",
            api::encode(ApiType::Channel, &[3; 32])
        );
        let params = Params::parse(query.as_bytes(), Limits::default()).unwrap();
        for (i, stage) in stages.iter().enumerate() {
            if protocol.is_empty() && i == 0 {
                continue;
            }
            let mut context = Faulty {
                fail: stage,
                calls: vec![],
            };
            assert!(
                matches!(prepare(&params, &mut context).await, Err(PrepareError::Context(e)) if e == *stage)
            );
            assert_eq!(context.calls, stages[usize::from(protocol.is_empty())..=i]);
        }
    }
}

#[tokio::test]
async fn startup_tokens_and_query_strings_are_redacted_from_debug_output() {
    let token = Token::from_bytes([7; 32]);
    let query = format!(
        "protocol=json-rpc&role=responder&port=3014&existing_channel_id={}&existing_fsm_id={}",
        api::encode(ApiType::Channel, &[3; 32]),
        token.for_client().replace('+', "%2B").replace('=', "%3D")
    );
    let params = Params::parse(query.as_bytes(), Limits::default()).unwrap();
    let row = json!({"admit":true,"live":true,"chain":false});
    let value = prepare(
        &params,
        &mut Lookup {
            row: &row,
            calls: vec![],
        },
    )
    .await
    .unwrap();
    assert!(value.token.as_ref().unwrap().matches(&token));
    assert!(!value.options.contains_key("existing_fsm_id_wrapper"));
    assert!(!format!("{params:?} {value:?}").contains(&token.for_client()));
    assert!(!format!("{params:?}").contains("existing_fsm_id"));
}
