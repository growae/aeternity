use super::*;
use crate::configuration::{
    Configuration,
    application_input::Environment,
    resolution::{Context, Directories},
};
use crate::dry_run_worker::pipeline::configuration::Settings;
use serde_json::json;
use std::cell::Cell;

#[derive(Default)]
struct Top {
    reads: Vec<&'static str>,
}
impl Source for Top {
    type Error = ();
    fn top_height(&mut self) -> Result<Option<u64>, ()> {
        self.reads.push("height");
        Ok(Some(0))
    }
    fn protocol(&mut self, _: u64) -> Result<Protocol, ()> {
        self.reads.push("protocol");
        Ok(Protocol::Roma)
    }
    fn top_hash(&mut self) -> Result<Option<Hash256>, ()> {
        panic!("preflight does not select state")
    }
    fn transaction(&mut self, _: Hash256) -> Result<Location, LookupError<()>> {
        panic!("no pool lookup")
    }
}
fn settings(value: &str) -> Settings {
    let environment = Environment::default()
        .with_arguments(
            "aehttp",
            &[vec!["external".into(), format!("[{{gas_limit,{value}}}]")]],
        )
        .unwrap();
    let mut context = Context::new(Directories {
        home: "/captured-gas-fixture".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    context.set_operator_environment(Arc::new(environment));
    Settings::capture(&Configuration::empty(), Arc::new(context), 8).unwrap()
}

#[test]
fn captured_public_gas_preflight_compares_raw_terms_after_aggregation() {
    let keys = BTreeSet::new();
    let zero = BigInt::ZERO;
    let config = Config {
        profile: Profile::Public,
        gas_limit: &zero,
        existing_keys: &keys,
        order: &(),
        state: Default::default(),
        limits: Default::default(),
    };
    for (raw, over) in [
        ("5", false),
        ("4", true),
        ("4.5", true),
        ("5.5", false),
        ("-1", true),
        ("undefined", false),
        ("<<255>>", false),
        ("[]", false),
        ("{limit,0}", false),
        ("#{limit => 0}", false),
    ] {
        let settings = settings(raw);
        let mut source = Top::default();
        let reads = Cell::new(0);
        let mut budget = Budget {
            remaining: config.limits.work_bytes,
            limits: config.limits,
        };
        let result = preflight(
            &json!([{"call_req":{"gas":2}},{"call_req":{"gas":3}}]),
            &mut source,
            &config,
            &mut budget,
            || {
                reads.set(reads.get() + 1);
                Ok(match settings.selected_gas_limit().unwrap() {
                    crate::configuration::http::input::Selected::Native(term) => {
                        GasLimit::Captured(term)
                    }
                    _ => panic!("captured origin required"),
                })
            },
        );
        assert_eq!(source.reads, ["height", "protocol"]);
        assert_eq!(reads.get(), 1);
        if over {
            assert!(
                matches!(result, Err(Error::Rejected { code: 403, .. })),
                "{raw}"
            );
        } else {
            assert!(result.is_ok(), "{raw}: {result:?}");
        }
        if matches!(
            raw,
            "undefined" | "<<255>>" | "[]" | "{limit,0}" | "#{limit => 0}"
        ) {
            assert!(
                settings.gas_limit().is_err(),
                "JSON projection remains separate: {raw}"
            );
        }
    }
    // Keep integer precision when the selected limit is a float. Converting
    // the sum to f64 would incorrectly accept the integer above 2^53.
    for (raw, sum, over) in [
        ("-2.5", -3i64, false),
        ("-2.5", -2, true),
        ("0.0", 0, false),
        ("-0.0", 0, false),
        ("0.0", 1, true),
        ("9007199254740992.0", 9007199254740992, false),
        ("9007199254740992.0", 9007199254740993, true),
    ] {
        let settings = settings(raw);
        let mut source = Top::default();
        let mut budget = Budget {
            remaining: config.limits.work_bytes,
            limits: config.limits,
        };
        let result = preflight(
            &json!([{"call_req":{"gas":sum}}]),
            &mut source,
            &config,
            &mut budget,
            || {
                let crate::configuration::http::input::Selected::Native(term) =
                    settings.selected_gas_limit().unwrap()
                else {
                    panic!("captured origin required")
                };
                Ok(GasLimit::Captured(term))
            },
        );
        assert_eq!(source.reads, ["height", "protocol"]);
        if over {
            assert!(
                matches!(result, Err(Error::Rejected { code: 403, .. })),
                "{sum} > {raw}"
            );
        } else {
            assert!(result.is_ok(), "{sum} <= {raw}");
        }
    }
}

#[test]
fn captured_public_gas_getter_stays_unread_after_earlier_preflight_failure() {
    let keys = BTreeSet::new();
    let zero = BigInt::ZERO;
    let config = Config {
        profile: Profile::Public,
        gas_limit: &zero,
        existing_keys: &keys,
        order: &(),
        state: Default::default(),
        limits: Default::default(),
    };
    let mut source = Top::default();
    let mut budget = Budget {
        remaining: config.limits.work_bytes,
        limits: config.limits,
    };
    let result = preflight(
        &json!([{"call_req":{"gas":"invalid"}}]),
        &mut source,
        &config,
        &mut budget,
        || panic!("limit getter must remain lazy"),
    );
    assert!(matches!(result, Err(Error::Rejected { code: 500, .. })));
    assert_eq!(source.reads, ["height", "protocol"]);
}
