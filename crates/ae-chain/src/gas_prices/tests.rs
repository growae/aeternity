use super::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_gas_observations.json"
    ))
    .unwrap()
}
pub(super) fn number(v: &Value) -> BigInt {
    v.as_number().unwrap().as_str().parse().unwrap()
}
fn stats(v: &Value) -> Stats {
    Stats {
        minimum: (!v["minimum"].is_null()).then(|| number(&v["minimum"])),
        used: number(&v["used"]),
        total: number(&v["total"]),
    }
}
fn output(row: &Summary) -> Value {
    json!({"minutes":row.minutes,"min_gas_price":serde_json::from_str::<Value>(&row.minimum.to_string()).unwrap(),
        "utilization":serde_json::from_str::<Value>(&row.utilization.to_string()).unwrap()})
}
fn hash(id: &Value) -> Hash256 {
    let mut h = [0; 32];
    h[24..].copy_from_slice(&id.as_i64().unwrap().to_be_bytes());
    Hash256(h)
}
struct Inputs {
    headers: BTreeMap<Hash256, Value>,
    reads: usize,
    stats: usize,
}
impl Source for Inputs {
    fn header(&mut self, h: Hash256) -> Result<Option<Header>, Error> {
        self.reads += 1;
        Ok(self.headers.get(&h).map(|r| Header {
            previous: hash(&r["previous"]),
            time: r["time"].as_u64().unwrap(),
            protocol: r["protocol"].as_u64().unwrap() as u32,
            micro: r["kind"] == "micro",
        }))
    }
    fn stats(&mut self, h: Hash256, _: u32) -> Result<Stats, Error> {
        self.stats += 1;
        Ok(stats(&self.headers[&h]))
    }
}
fn inputs(row: &Value) -> Inputs {
    Inputs {
        headers: row["headers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| (hash(&h["id"]), h.clone()))
            .collect(),
        reads: 0,
        stats: 0,
    }
}
#[test]
fn original_gas_utilization_float_rounding_and_overflow() {
    let f = fixture();
    assert_eq!(f["arithmetic"].as_array().unwrap().len(), 162);
    for r in f["arithmetic"].as_array().unwrap() {
        match stats(r).summary(1) {
            Ok(v) => {
                assert_eq!(r["result"]["kind"], "ok", "{r}");
                assert_eq!(output(&v), r["result"]["value"], "{r}");
            }
            Err(Error::Arithmetic) => assert_eq!(r["result"]["reason"], "badarith", "{r}"),
            e => panic!("{r}: {e:?}"),
        }
    }
}
#[test]
fn original_recent_windows_cutoffs_keys_empty_micros_and_end_of_history() {
    let f = fixture();
    assert_eq!(f["windows"].as_array().unwrap().len(), 111);
    for r in f["windows"].as_array().unwrap() {
        let result = recent(
            &mut inputs(r),
            hash(&r["top"]),
            r["now"].as_i64().unwrap().into(),
            Limits::default(),
            || Ok(()),
        );
        match result {
            Ok(rows) => assert_eq!(
                Value::Array(rows.iter().map(output).collect()),
                r["result"]["value"],
                "{r}"
            ),
            Err(Error::MissingHeader(_)) => {
                assert_eq!(r["result"]["value"]["error"], "block_not_found", "{r}")
            }
            e => panic!("{r}: {e:?}"),
        }
    }
}
#[test]
fn bounded_observations_reject_partial_results_and_allow_cooperative_cancellation() {
    let f = fixture();
    let r = &f["windows"][0];
    let top = hash(&r["top"]);
    let now = r["now"].as_i64().unwrap().into();
    let mut source = inputs(r);
    assert!(matches!(
        recent(
            &mut source,
            top,
            now,
            Limits {
                steps: 0,
                ..Default::default()
            },
            || Ok(())
        ),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(source.reads, 0);
    let mut checks = 0;
    assert!(matches!(
        recent(&mut source, top, now, Limits::default(), || {
            checks += 1;
            Err(Error::Backend(crate::repository::Error::PolicyClosed))
        }),
        Err(Error::Backend(crate::repository::Error::PolicyClosed))
    ));
    assert_eq!(checks, 1);
    assert_eq!(source.reads, 0);
    assert!(matches!(
        recent(
            &mut source,
            top,
            now,
            Limits {
                integer_bytes: 0,
                ..Default::default()
            },
            || Ok(())
        ),
        Err(Error::ResourceLimit)
    ));
    let mut source = inputs(r);
    let header = source.headers.get_mut(&top).unwrap();
    header["previous"] = r["top"].clone();
    assert!(matches!(
        recent(
            &mut source,
            top,
            now,
            Limits {
                steps: 5,
                ..Default::default()
            },
            || Ok(())
        ),
        Err(Error::ResourceLimit)
    ));
    assert_eq!(source.reads, 5);
}

#[test]
fn caller_windows_preserve_native_order_cutoffs_repeats_and_one_cursor() {
    let mut source = inputs(&json!({"headers":[
        {"id":3,"previous":2,"kind":"micro","protocol":1,"time":600000,"minimum":17,"used":10,"total":100},
        {"id":2,"previous":1,"kind":"key","protocol":1,"time":550000},
        {"id":1,"previous":0,"kind":"micro","protocol":1,"time":480000,"minimum":5,"used":70,"total":100},
        {"id":0,"previous":-1,"kind":"key","protocol":1,"time":1}
    ]}));
    let top = hash(&json!(3));
    let mut run = |windows: &[u32], steps| {
        summarize_windows(
            &mut source,
            top,
            600_000,
            windows,
            Limits {
                steps,
                ..Default::default()
            },
            || Ok(()),
        )
    };
    assert!(run(&[], 0).unwrap().is_empty());
    let rows = run(&[0, 1, 2, 2, 0, 7], 9).unwrap();
    let expected = [
        (0, 17, 10),
        (1, 17, 10),
        (2, 5, 40),
        (2, 5, 40),
        (0, 5, 40),
        (7, 5, 40),
    ];
    for (row, (minutes, minimum, utilization)) in rows.iter().zip(expected) {
        assert_eq!(row.minutes, minutes);
        assert_eq!(row.minimum, BigInt::from(minimum));
        assert_eq!(row.utilization, BigInt::from(utilization));
    }
    assert_eq!(rows.len(), 6);
    assert_eq!((source.reads, source.stats), (9, 2));
}

#[test]
fn custom_windows_keep_the_shared_budget_and_never_publish_a_partial_result() {
    let f = fixture();
    let r = &f["windows"][0];
    let mut source = inputs(r);
    let top = hash(&r["top"]);
    let now = r["now"].as_i64().unwrap().into();
    let limits = Limits {
        steps: 2,
        ..Default::default()
    };
    assert!(matches!(
        summarize_windows(&mut source, top, now, &[2, 2], limits, || Ok(())),
        Err(Error::ResourceLimit)
    ));
    assert_eq!((source.reads, source.stats), (2, 1));
    assert!(matches!(
        summarize_windows(
            &mut source,
            top,
            now,
            &[1, u32::MAX],
            Default::default(),
            || Ok(())
        ),
        Err(Error::MissingHeader(_))
    ));
    assert!(matches!(
        summarize_windows(
            &mut source,
            top,
            i128::MIN,
            &[1],
            Default::default(),
            || Ok(())
        ),
        Err(Error::Arithmetic)
    ));
}
