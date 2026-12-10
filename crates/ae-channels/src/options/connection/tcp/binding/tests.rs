use super::*;
use crate::options::Connection;

fn property(name: &str, value: Value) -> Value {
    Value::Tuple(vec![Value::atom(name), value])
}
fn options(properties: Vec<Value>) -> Connection {
    Connection {
        noise: Some(Value::List(vec![property("tcp", Value::List(properties))])),
        ..Default::default()
    }
}
fn map(fields: &[(&str, Value)]) -> Value {
    Value::Map(
        fields
            .iter()
            .map(|(key, value)| (Value::atom(key), value.clone()))
            .collect(),
    )
}

#[test]
fn sockaddr_keys_are_checked_before_scalar_override_but_unused_values_are_retained() {
    for fields in [
        vec![],
        vec![
            ("family", Value::atom("inet")),
            ("scope_id", Value::integer(0)),
        ],
        vec![
            ("family", Value::atom("inet6")),
            ("other", Value::integer(0)),
        ],
    ] {
        let connection = options(vec![
            property("ifaddr", map(&fields)),
            property("ifaddr", Value::atom("loopback")),
        ]);
        assert!(matches!(connection.outgoing_tcp(), Err(Error::Malformed)));
    }
    for family in ["inet", "inet6"] {
        let connection = options(vec![
            property(
                "ifaddr",
                map(&[
                    ("family", Value::atom(family)),
                    ("addr", Value::atom("undefined")),
                    ("port", Value::integer(-1)),
                ]),
            ),
            property("port", Value::integer(-1)),
            property("ifaddr", Value::atom("loopback")),
        ]);
        let restored = Connection::normalize(&Default::default(), &connection.terms()).unwrap();
        assert_eq!(restored, connection);
        assert_eq!(
            restored
                .outgoing_tcp()
                .unwrap()
                .binding
                .local_address("127.0.0.1:1234".parse().unwrap())
                .unwrap(),
            Some("127.0.0.1:0".parse().unwrap())
        );
    }
}

#[test]
fn scalar_destination_requires_ifaddr_to_replace_a_final_map() {
    for first in ["ifaddr", "ip"] {
        let connection = options(vec![
            property(first, map(&[("family", Value::atom("inet"))])),
            property("ip", Value::atom("loopback")),
        ]);
        assert!(matches!(connection.outgoing_tcp(), Err(Error::Malformed)));
    }
}
