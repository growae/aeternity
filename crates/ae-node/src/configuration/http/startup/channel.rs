// aehttp_app:start_channel_websocket/get_channel_websockets_* at fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{Error, Resolved, Strategy, Value, address, json};
use std::net::IpAddr;

#[derive(Debug, Clone)]
pub struct Startup {
    pub address: IpAddr,
    pub port: Value,
    pub acceptors: Value,
    pub max_skip_body_length: Value,
}
impl Startup {
    // Preserve native getter values. Binding a socket and choosing Rust service
    // budgets are later steps, not reinterpretations of these settings.
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        let port = property(resolved, "port", "port", json!(8044))?;
        // The application fallback is named handlers, not acceptors.
        let acceptors = property(resolved, "acceptors", "handlers", json!(10))?;
        let ip = property(
            resolved,
            "listen_address",
            "listen_address",
            json!("127.0.0.1"),
        )?;
        let address = ip
            .as_str()
            .and_then(address::parse)
            .ok_or(Error::Field("listen_address"))?;
        let max_skip_body_length = super::property(
            resolved,
            &["protocol_options", "max_skip_body_length"],
            &["protocol_options", "max_skip_body_length"],
            json!(1_000_000),
        )?;
        Ok(Self {
            address,
            port,
            acceptors,
            max_skip_body_length,
        })
    }
}
fn property(
    resolved: &Resolved<'_>,
    field: &str,
    application: &str,
    fallback: Value,
) -> Result<Value, Error> {
    resolved
        .find(
            &["websocket", "channel", field],
            &[
                Strategy::User,
                Strategy::ApplicationPath {
                    app: "aehttp",
                    path: &["channel", "websocket", application],
                },
                Strategy::SchemaDefault,
                Strategy::Value(&fallback),
            ],
        )?
        .ok_or(Error::Lookup)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
    // The original reference normalizer renders the Erlang null atom as a
    // string while leaving true/false as JSON booleans. Keep that projection
    // in the comparison, not in the production configuration values.
    fn captured(value: Value) -> Value {
        match value {
            Value::Null => json!("null"),
            Value::Array(a) => Value::Array(a.into_iter().map(captured).collect()),
            Value::Object(m) => {
                Value::Object(m.into_iter().map(|(k, v)| (k, captured(v))).collect())
            }
            value => value,
        }
    }
    #[test]
    fn original_channel_listener_getters_preserve_precedence_and_raw_values() {
        let rows: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/erlang_channel_websocket_settings.json"
        ))
        .unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 42);
        for row in rows.as_array().unwrap() {
            let config = Configuration {
                value: row["user"].clone(),
            };
            let mut context = Context::new(Directories {
                home: "/release".into(),
                data: "data".into(),
                log: "log".into(),
            })
            .unwrap();
            for (key, value) in row["application"].as_object().unwrap() {
                context
                    .set("aehttp".into(), key.clone(), value.clone())
                    .unwrap();
            }
            let resolved = config.resolve(&context).unwrap();
            let result = Startup::resolve(&resolved);
            let expected = &row["output"];
            assert_eq!(
                result.is_ok(),
                expected["kind"] == "ok",
                "{}: {result:?}",
                row["name"]
            );
            if let Ok(actual) = result {
                let ip = match actual.address {
                    IpAddr::V4(a) => json!(a.octets()),
                    IpAddr::V6(a) => json!(a.segments()),
                };
                assert_eq!(
                    json!({"target":"channels_socket","address":ip,"port":captured(actual.port),"acceptors":captured(actual.acceptors),"max_skip_body_length":captured(actual.max_skip_body_length),"paths":["/channel"]}),
                    expected["value"],
                    "{}",
                    row["name"]
                );
            }
        }
    }
}
