use super::*;
use serde_json::Value;

fn integer(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
#[test]
fn original_close_and_unlock_checks_match_all_600_native_edges() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_closing.json"
    ))
    .unwrap();
    let cases = cases.as_array().unwrap();
    assert_eq!(cases.len(), 600);
    let mut failures = 0;
    for row in cases {
        let mode = match row["mode"].as_str().unwrap() {
            "close" => Mode::Close {
                minimum_depth: integer(&row["minimum"]),
            },
            "unlock" => Mode::Unlock,
            _ => panic!("mode"),
        };
        let status = if row["channel"].is_null() {
            Status::Absent
        } else if row["channel"]["is_active"] == true {
            Status::Active
        } else {
            Status::Locked {
                until: integer(&row["channel"]["locked_until"]),
            }
        };
        let mut request = Request::new(mode);
        request.locked_until = (!row["cached"].is_null()).then(|| integer(&row["cached"]));
        let original = request.clone();
        let actual = request.check(&integer(&row["top"]), &status);
        let result = &row["result"];
        match result["status"].as_str().unwrap() {
            "waiting" => {
                let height = integer(&result["check_at"]);
                assert_eq!(
                    actual,
                    Ok(Progress::Waiting {
                        check_at: height.clone()
                    }),
                    "{row}"
                );
                assert_eq!(request.check_at(), Some(&height), "{row}");
                let cached =
                    (!result["locked_until"].is_null()).then(|| integer(&result["locked_until"]));
                assert_eq!(request.locked_until(), cached.as_ref(), "{row}");
                assert!(!request.is_complete());
            }
            "unchanged" => {
                assert_eq!(actual, Ok(Progress::Unchanged), "{row}");
                assert_eq!(request, original);
            }
            "minimum_depth" => {
                assert_eq!(actual, Ok(Progress::MinimumDepth), "{row}");
                assert!(request.is_complete());
            }
            "unlocked" => {
                assert_eq!(actual, Ok(Progress::Unlocked), "{row}");
                assert!(request.is_complete());
            }
            "native:case_clause" => {
                assert_eq!(actual, Err(Error::InvalidUnlockStatus(status)), "{row}");
                assert_eq!(request, original);
                failures += 1;
            }
            other => panic!("{other}"),
        }
    }
    assert_eq!(failures, 120);
}

#[test]
fn latched_closes_survive_status_changes_until_selected_fork_reset() {
    let mut request = Request::new(Mode::Close {
        minimum_depth: 3.into(),
    });
    let locked = Status::Locked { until: 10.into() };
    assert_eq!(
        request.check(&20.into(), &locked),
        Ok(Progress::Waiting {
            check_at: 13.into()
        })
    );
    // Seeing an active channel does not undo a previously latched close.
    let mut unaffected = request.clone();
    request.reset_for_fork().unwrap();
    assert_eq!(request.check_at(), None);
    assert_eq!(request.locked_until(), None);
    assert_eq!(
        request.check(&20.into(), &Status::Active),
        Ok(Progress::Unchanged)
    );
    assert_eq!(
        unaffected.check(&20.into(), &Status::Active),
        Ok(Progress::MinimumDepth)
    );
    assert_eq!(unaffected.reset_for_fork(), Err(Error::Completed));
    assert_eq!(unaffected.check(&20.into(), &locked), Err(Error::Completed));
    // An absent channel latches the current top, even at zero minimum depth.
    let mut absent = Request::new(Mode::Close {
        minimum_depth: 0.into(),
    });
    assert_eq!(
        absent.check(&20.into(), &Status::Absent),
        Ok(Progress::Waiting {
            check_at: 20.into()
        })
    );
    assert_eq!(
        absent.check(&20.into(), &Status::Absent),
        Ok(Progress::MinimumDepth)
    );
    let mut unlock = Request::new(Mode::Unlock);
    assert_eq!(
        unlock.check(&10.into(), &locked),
        Ok(Progress::Waiting {
            check_at: 11.into()
        })
    );
    let before_error = unlock.clone();
    assert_eq!(
        unlock.check(&11.into(), &Status::Active),
        Err(Error::InvalidUnlockStatus(Status::Active))
    );
    assert_eq!(unlock, before_error);
    unlock.reset_for_fork().unwrap();
    assert_eq!(unlock.check_at(), None);
    assert_eq!(unlock.check(&11.into(), &locked), Ok(Progress::Unlocked));
    assert_eq!(unlock.check(&11.into(), &locked), Err(Error::Completed));
}
