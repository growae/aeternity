use serde_json::Value;
use std::sync::LazyLock;

pub fn corpus() -> &'static Value {
    fn unpack(v: &Value, pool: &Value) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            Value::Object(m) => m
                .iter()
                .map(|(k, v)| (k.clone(), unpack(v, pool)))
                .collect(),
            Value::Array(a) => a.iter().map(|v| unpack(v, pool)).collect(),
            _ => v.clone(),
        }
    }
    static FIXTURE: LazyLock<Value> = LazyLock::new(|| {
        let packed: Value =
            serde_json::from_str(include_str!("../fixtures/erlang_http_commitment.json")).unwrap();
        unpack(&packed["root"], &packed["values"])
    });
    &FIXTURE
}
