use ae_p2p::registry::limit::{Limit, Value};

pub fn native(input: &serde_json::Value) -> Limit {
    let text = input["value"].as_str().unwrap();
    let value = match input["kind"].as_str().unwrap() {
        "integer" => Value::Integer(text.parse().unwrap()),
        "float" => Value::Float(text.parse::<f64>().unwrap().to_bits()),
        "term" => match text {
            "infinity" | "false" | "true" => Value::Atom(text.into()),
            "<<\"5\">>" => Value::Binary(b"5".to_vec()),
            "[]" => Value::List(vec![]),
            "[0]" => Value::List(vec![Value::Integer(0.into())]),
            "#{}" => Value::Map(vec![]),
            "{limit,3}" => Value::Tuple(vec![Value::Atom("limit".into()), Value::Integer(3.into())]),
            _ => panic!("unknown native term {text}"),
        },
        _ => panic!("unknown native kind"),
    };
    Limit::new(value).unwrap()
}
