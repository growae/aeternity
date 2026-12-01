use serde_json::Value;
pub fn corpus() -> Value {
    fn unpack(v: &Value, pool: &Value) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.get("$ref").and_then(Value::as_u64).is_some() => {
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
    let v: Value = serde_json::from_str(include_str!(
        "../fixtures/erlang_http_pending_transactions.json"
    ))
    .unwrap();
    unpack(&v["root"], &v["values"])
}
