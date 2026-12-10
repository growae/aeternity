use super::*;

#[test]
fn closing_ga_force_progress_extends_locks_and_settles_native_payouts() {
    let native: J = serde_json::from_str(include_str!(
        "../fixtures/erlang_channel_ga_closing_force.json"
    ))
    .unwrap();
    for case in native["cases"].as_array().unwrap() {
        assert_eq!(case["locked_amount"], 19);
        assert_eq!(case["payouts"], json!([982, 1999]));
        for (step, lock) in case["steps"].as_array().unwrap().iter().zip([7, 8, 9]) {
            assert_eq!(step["channel"]["locked_until"], lock);
        }
    }
    ga_unilateral::compare_sequences(&native);
}
