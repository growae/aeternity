use super::*;
use crate::{
    sampler::{
        cpu::{Cpu, Levels, Number, Settings, Value},
        engine::Callback,
    },
    scalar::Bounds,
};

#[test]
fn unavailable_service_returns_native_nonlist_and_initialization_discards_it() {
    for reason in [Reason::NotStarted, Reason::Disabled] {
        let mut source = Unavailable::new(reason);
        assert_eq!(source.reason(), reason);
        assert!(matches!(source.read(), Ok(Reading::NonList)));
        let mut cpu = Cpu::initialize(
            source,
            Settings::native_fallback(Bounds::default(), 8).unwrap(),
        )
        .unwrap();
        assert_eq!(cpu.history_len(), 0);
        assert_eq!(cpu.latest(), None);
        assert_eq!(cpu.report(), 0.into());
        for sample in 1..=12 {
            cpu.sample().unwrap();
            assert_eq!(cpu.latest(), Some(&Value::Undefined));
            assert_eq!(cpu.history_len(), sample.min(10));
            assert_eq!(cpu.report(), 3.into());
        }
        for (levels, expected) in [
            (
                vec![
                    (Number::Integer(90.into()), 2.into()),
                    (Number::Integer(80.into()), 7.into()),
                ],
                7,
            ),
            (vec![], 0),
        ] {
            let settings = Settings {
                levels: Levels::new(levels, Bounds::default()).unwrap(),
                ..Settings::native_fallback(Bounds::default(), 8).unwrap()
            };
            let mut cpu = Cpu::initialize(Unavailable::new(reason), settings).unwrap();
            cpu.sample().unwrap();
            assert_eq!(cpu.report(), expected.into());
            assert_eq!(cpu.latest(), Some(&Value::Undefined));
        }
    }

    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/cpu_service_availability.json"
    )))
    .unwrap();
    assert_eq!(fixture["schema"], 1);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    fn history(cpu: &Cpu<Unavailable>) -> Vec<&'static str> {
        cpu.history
            .iter()
            .map(|value| match value {
                Value::Undefined => "undefined",
                Value::Number(_) => panic!("unavailable service returned a numeric sample"),
            })
            .collect()
    }
    for row in rows {
        let reason = match row["mode"].as_str().unwrap() {
            "absent" => Reason::NotStarted,
            "disabled" => Reason::Disabled,
            _ => panic!("unknown service availability"),
        };
        let mut settings = Settings::native_fallback(Bounds::default(), 8).unwrap();
        if let Some(levels) = row["input"].get("levels") {
            settings.levels = Levels::new(
                levels
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|pair| {
                        (
                            Number::Integer(pair[0].as_i64().unwrap().into()),
                            pair[1].as_i64().unwrap().into(),
                        )
                    })
                    .collect(),
                Bounds::default(),
            )
            .unwrap();
        }
        let mut direct = Unavailable::new(reason);
        let direct =
            crate::sampler::cpu::reduce(direct.read().unwrap(), Bounds::default()).unwrap();
        assert_eq!(direct, Value::Undefined);
        assert_eq!(row["direct_sample"], "undefined");
        let mut cpu = Cpu::initialize(Unavailable::new(reason), settings).unwrap();
        assert_eq!(cpu.latest(), None);
        assert_eq!(
            cpu.report().to_string(),
            row["initial"]["level"].as_str().unwrap()
        );
        assert_eq!(serde_json::json!(history(&cpu)), row["initial"]["history"]);
        let steps = row["steps"].as_array().unwrap();
        assert_eq!(
            steps.len(),
            row["input"]["samples"].as_u64().unwrap() as usize
        );
        for step in steps {
            cpu.sample().unwrap();
            assert_eq!(cpu.latest(), Some(&Value::Undefined));
            assert_eq!(cpu.report().to_string(), step["level"].as_str().unwrap());
            assert_eq!(serde_json::json!(history(&cpu)), step["history"]);
            assert!(cpu.history_len() <= 10);
        }
        assert_eq!(serde_json::json!(history(&cpu)), row["final_history"]);
    }
}

#[test]
fn unavailable_reason_is_explicit_and_does_not_classify_generic_results() {
    for reason in [Reason::NotStarted, Reason::Disabled] {
        let mut source = Unavailable::new(reason);
        assert_eq!(source.unavailable_reason(), Some(reason));
        assert!(matches!(source.read(), Ok(Reading::NonList)));
    }
    let mut nonlist = || Ok(Reading::NonList);
    assert_eq!(nonlist.unavailable_reason(), None);
    assert!(matches!(nonlist.read(), Ok(Reading::NonList)));
    let mut failed = || -> Result<Reading, ReadError> { Err(ReadError::Read) };
    assert_eq!(failed.unavailable_reason(), None);
    assert!(matches!(failed.read(), Err(ReadError::Read)));
}
