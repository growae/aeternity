use super::*;
use serde_json::Value;

fn integer(v: &Value) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
#[test]
fn original_watcher_depths_callbacks_and_fork_reassessment_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_watch.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 150);
    assert_eq!(fixture["fork_trace"].as_array().unwrap().len(), 5);
    for row in fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .chain(fixture["fork_trace"].as_array().unwrap())
    {
        let included = (!row["included"].is_null()).then(|| integer(&row["included"]));
        let actual = progress(
            &integer(&row["top"]),
            included.as_ref(),
            &integer(&row["minimum"]),
        );
        match actual {
            Progress::Confirmed { depth } => {
                assert_eq!(row["result"]["status"], "confirmed");
                assert_eq!(depth, integer(&row["result"]["depth"]));
            }
            Progress::Waiting { check_at } => {
                assert_eq!(row["result"]["status"], "waiting");
                assert_eq!(check_at, integer(&row["result"]["check_at"]));
            }
        }
    }
}
