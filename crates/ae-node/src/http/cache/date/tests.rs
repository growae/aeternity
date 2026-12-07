use super::*;

#[test]
fn gregorian_seconds_and_http_dates_preserve_signed_arithmetic() {
    for (seconds, expected) in [
        (0i64, "Thu, 01 Jan 1970 00:00:00 GMT"),
        (-1, "Wed, 31 Dec 1969 23:59:59 GMT"),
        (951_782_400, "Tue, 29 Feb 2000 00:00:00 GMT"),
        (1_700_000_004, "Tue, 14 Nov 2023 22:13:24 GMT"),
        (-62_167_219_200, "Sat, 01 Jan 0 00:00:00 GMT"),
    ] {
        assert_eq!(format(&seconds.into()).unwrap(), expected);
    }
    assert_eq!(
        format(&BigInt::from(-62_167_219_201i64)),
        Err(Error::BeforeCalendar)
    );
    assert_eq!(format(&(BigInt::from(1) << 4097)), Err(Error::Limit));
    assert_eq!(
        format(&BigInt::from(253_402_300_800i64)).unwrap(),
        "Sat, 01 Jan 10000 00:00:00 GMT"
    );
}

#[test]
fn original_calendar_domain_preserves_exact_dates_and_error_boundary() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_http_cache_callbacks.json"
    ))
    .unwrap();
    let calendar = fixture["calendar"]["tuple"].as_array().unwrap();
    let epoch: BigInt = calendar[1]["integer"].as_str().unwrap().parse().unwrap();
    let mut counts = (0, 0);
    for row in calendar[2].as_array().unwrap() {
        let row = row["tuple"].as_array().unwrap();
        let gregorian: BigInt = row[2]["integer"].as_str().unwrap().parse().unwrap();
        let unix = gregorian - &epoch;
        let outcome = row[3]["tuple"].as_array().unwrap();
        if outcome[0]["atom"] == "ok" {
            let payload = outcome[1]["tuple"].as_array().unwrap();
            assert_eq!(unix.to_string(), payload[2]["integer"].as_str().unwrap());
            let exact = hex::decode(payload[5]["binary_hex"].as_str().unwrap()).unwrap();
            assert_eq!(
                format(&unix).unwrap().as_bytes(),
                exact,
                "original row {}",
                row[0]
            );
            counts.0 += 1;
        } else {
            assert_eq!(outcome[0]["atom"], "error");
            assert_eq!(outcome[1]["atom"], "error");
            assert_eq!(outcome[2]["atom"], "function_clause");
            assert_eq!(format(&unix), Err(Error::BeforeCalendar));
            counts.1 += 1;
        }
    }
    assert_eq!(counts, (94, 7));
}
