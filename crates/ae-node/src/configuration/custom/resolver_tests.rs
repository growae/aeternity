use super::*;

#[test]
fn independently_captured_native_schema_resolution() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_schema_resolution.json"
    ))
    .unwrap();
    let mut differences = Vec::new();
    for case in cases["combine"].as_array().unwrap() {
        let mut remaining = 2_000_000;
        let text = patterns::native_text(&case["reference"], &mut remaining).unwrap();
        let result = uri::combine(case["base"].as_str(), &text, &mut remaining);
        if result.is_ok() != case["ok"].as_bool().unwrap()
            || result
                .as_ref()
                .is_ok_and(|r| Some(r.as_str()) != case["result"].as_str())
        {
            differences.push(format!(
                "combine {} + {}: {result:?}, expected {}",
                case["base"], case["reference"], case["result"]
            ));
        }
    }
    for case in cases["evaluate"].as_array().unwrap() {
        let mut resources = resources::Resources::new(false).unwrap();
        resources.fixed = Some(case["resources"].as_object().unwrap().clone());
        let mut evaluator = Evaluator::new(&case["schema"], &resources, 2_000_000).unwrap();
        let result = evaluator.check(&case["value"], &case["schema"], 0, false);
        let requests: Vec<_> = case["requests"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        if result.is_ok() != case["ok"].as_bool().unwrap() || evaluator.requests != requests {
            differences.push(format!(
                "{}: {result:?} requests {:?}, expected {} {:?}",
                case["name"], evaluator.requests, case["ok"], requests
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences\n{}",
        differences.len(),
        differences.join("\n")
    );
}
