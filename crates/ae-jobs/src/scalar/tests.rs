use super::*;
use serde_json::Value;

fn number(value: &Value) -> BigInt {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
        .parse()
        .unwrap()
}
fn pairs(value: Option<&Value>) -> Vec<(Vec<u8>, BigInt)> {
    value
        .and_then(Value::as_array)
        .map_or_else(Vec::new, |rows| {
            rows.iter()
                .map(|row| {
                    (
                        row[0].as_str().unwrap().as_bytes().to_vec(),
                        number(&row[1]),
                    )
                })
                .collect()
        })
}
fn field<'a>(term: &'a Value, key: &str) -> &'a Value {
    &term["map"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p[0]["atom"] == key)
        .unwrap()[1]
}
fn bytes(term: &Value) -> Vec<u8> {
    let hex = term["binary_hex"].as_str().unwrap();
    assert_eq!(hex.len() % 2, 0);
    hex.as_bytes()
        .chunks_exact(2)
        .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
        .collect()
}
fn assert_pairs(actual: &[(Vec<u8>, BigInt)], expected: &Value) {
    let expected = expected["list"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for ((key, n), row) in actual.iter().zip(expected) {
        assert_eq!(*key, bytes(&row["tuple"][0]));
        assert_eq!(*n, number(&row["tuple"][1]["integer"]));
    }
}
fn assert_rate(actual: &Modifiers, expected: &Value) -> EffectiveRate {
    let fields = expected["tuple"].as_array().unwrap();
    assert_eq!(fields.len(), 6);
    assert_eq!(fields[0]["atom"], "rate");
    let effective = actual.effective().unwrap();
    assert_eq!(*effective.limit(), number(&fields[1]["integer"]));
    assert_eq!(*actual.preset(), number(&fields[2]["integer"]));
    match effective.interval_ms() {
        None => assert_eq!(fields[3]["atom"], "undefined"),
        Some(value) => assert_eq!(
            value.to_bits(),
            fields[3]["float"]
                .as_str()
                .unwrap()
                .parse::<f64>()
                .unwrap()
                .to_bits()
        ),
    }
    assert_pairs(actual.configured(), &fields[4]);
    assert_pairs(actual.active(), &fields[5]);
    effective
}
fn state(input: &Value, configured: Vec<(Vec<u8>, BigInt)>) -> Modifiers {
    Modifiers::new(
        number(&input["preset"]),
        configured,
        pairs(input.get("active")),
        Bounds::default(),
    )
    .unwrap()
}
fn sampled_level(input: &Value) -> BigInt {
    let levels = Thresholds::parse_ascii(
        input["levels"].as_str().unwrap().as_bytes(),
        Bounds::default(),
    )
    .unwrap();
    let mut history = History::new(6, Bounds::default()).unwrap();
    for row in input["history"].as_array().unwrap() {
        history.record(Some(&number(&row[1]))).unwrap();
    }
    levels.level(history.latest())
}

#[test]
fn sixteen_original_scalar_rows_preserve_exact_local_outcomes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_tx_pool_push_scalars.json"
    ))
    .unwrap();
    assert_eq!(fixture["schema"], 1);
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 16);
    let mut ids = std::collections::BTreeSet::new();
    for row in rows {
        assert!(ids.insert(row["id"].as_str().unwrap()));
        let input = &row["input"];
        assert_eq!(row["id"], input["id"]);
        let outcome = &row["outcome"];
        if input["operation"] == "parse" {
            let actual = Thresholds::parse_ascii(
                input["levels"].as_str().unwrap().as_bytes(),
                Bounds::default(),
            );
            if outcome["kind"] == "exception" {
                assert_eq!(
                    actual.unwrap_err(),
                    Error::Native(NativeFault::BadmatchFalse)
                );
                assert_eq!(outcome["class"], "error");
                assert_eq!(
                    outcome["reason"],
                    serde_json::json!({"tuple":[{"atom":"badmatch"},{"atom":"false"}]})
                );
            } else {
                assert_eq!(outcome["kind"], "return");
                let expected: Vec<_> = outcome["value"]["list"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| {
                        (
                            number(&v["tuple"][0]["integer"]),
                            number(&v["tuple"][1]["integer"]),
                        )
                    })
                    .collect();
                assert_eq!(actual.unwrap().pairs(), expected);
            }
            continue;
        }
        assert_eq!(outcome["kind"], "return");
        let expected = &outcome["value"];
        match input["operation"].as_str().unwrap() {
            "calc" => assert_eq!(sampled_level(input), number(&expected["integer"])),
            "sampler_counter" => {
                let level = sampled_level(input);
                let mut weights = pairs(input.get("weights"));
                if input.get("weights").is_none() {
                    weights.push((b"mempool.size".to_vec(), number(&input["weight"])));
                }
                let mut actual = state(input, weights);
                actual.apply_local(b"mempool.size", &level).unwrap();
                assert_pairs(
                    &[(b"mempool.size".to_vec(), level)],
                    field(expected, "sample_modifiers"),
                );
                let counter = &field(expected, "counter")["tuple"];
                assert_eq!(counter[0]["atom"], "cr");
                assert_eq!(counter[1]["atom"], "tx_pool_push");
                assert_rate(&actual, &counter[4]);
            }
            "updates" => {
                // The captured initial_limit is deliberately ignored: native
                // apply_active_modifiers recomputes from preset, not current.
                let mut actual = state(input, Vec::new());
                for (key, correction) in pairs(input.get("updates")) {
                    actual.apply_correction(&key, &correction).unwrap();
                }
                assert_rate(&actual, expected);
            }
            "remove" => {
                let mut actual = state(input, pairs(input.get("weights")));
                actual
                    .apply_local(b"mempool.size", &number(&input["local"]))
                    .unwrap();
                assert_rate(&actual, &expected["tuple"][4]);
            }
            "active" => {
                assert_rate(&state(input, Vec::new()), expected);
            }
            "rate_check" => {
                let rate = assert_rate(&state(input, Vec::new()), field(expected, "rate"));
                let actual = dispatch(
                    Some(&rate),
                    &number(&input["timestamp"]),
                    &number(&input["latest_dispatch"]),
                    Bounds::default(),
                );
                let expected = field(expected, "dispatch");
                match bytes(field(expected, "kind")).as_slice() {
                    b"return" => {
                        let value: BigInt =
                            std::str::from_utf8(&bytes(field(field(expected, "value"), "integer")))
                                .unwrap()
                                .parse()
                                .unwrap();
                        assert_eq!(actual, Ok(Dispatch::Count(value)));
                    }
                    b"exception" => {
                        assert_eq!(bytes(field(expected, "class")), b"error");
                        assert_eq!(
                            bytes(field(field(expected, "reason"), "atom")),
                            b"function_clause"
                        );
                        assert_eq!(actual, Err(Error::Native(NativeFault::FunctionClause)));
                    }
                    _ => panic!("unexpected captured dispatch outcome"),
                }
            }
            _ => panic!("unexpected captured operation"),
        }
    }
}

#[test]
fn successful_history_and_modifier_updates_preserve_order_and_local_bounds() {
    let bounds = Bounds {
        entries: 3,
        text_bytes: 32,
        integer_bits: 32,
    };
    let levels = Thresholds::parse_ascii(b"1000:1,1000:2,3000:3", bounds).unwrap();
    let mut history = History::new(2, bounds).unwrap();
    assert!(history.is_empty());
    assert_eq!(levels.level(history.latest()), BigInt::zero());
    history.record(Some(&4000.into())).unwrap();
    history.record(None).unwrap();
    assert_eq!(levels.level(history.latest()), 3.into());
    history.record(Some(&999.into())).unwrap();
    assert_eq!(levels.level(history.latest()), 0.into());
    history.record(Some(&2500.into())).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(levels.level(history.latest()), 2.into());
    assert_eq!(
        history.record(Some(&(BigInt::from(1u8) << 40))),
        Err(Error::Limit)
    );
    assert_eq!(history.latest(), Some(&BigInt::from(2500)));
    assert_eq!(
        Thresholds::parse_ascii(b"1_0:1", bounds).unwrap_err(),
        Error::Native(NativeFault::Badarg)
    );
    assert_eq!(
        Thresholds::parse_ascii(b" 1:1", bounds).unwrap_err(),
        Error::Native(NativeFault::Badarg)
    );
    assert_eq!(
        Thresholds::parse_ascii(b"1\t: 1, 2:2:skip", bounds)
            .unwrap()
            .pairs(),
        &[(1.into(), 1.into())]
    );
    assert_eq!(
        Thresholds::parse_ascii(&[0xa0], bounds).unwrap_err(),
        Error::UnsupportedText
    );

    let mut state = Modifiers::new(
        5.into(),
        vec![(b"a".to_vec(), 15.into()), (b"a".to_vec(), 99.into())],
        vec![
            (b"a".to_vec(), 10.into()),
            (b"a".to_vec(), 20.into()),
            (b"b".to_vec(), 10.into()),
        ],
        bounds,
    )
    .unwrap();
    state.apply_local(b"unknown", &100.into()).unwrap();
    state.apply_local(b"a", &1.into()).unwrap();
    assert_eq!(
        state.active(),
        &[
            (b"a".to_vec(), 15.into()),
            (b"a".to_vec(), 20.into()),
            (b"b".to_vec(), 10.into())
        ]
    );
    let before = state.active().to_vec();
    assert_eq!(state.apply_correction(b"c", &1.into()), Err(Error::Limit));
    assert_eq!(state.active(), before);
    state.apply_local(b"a", &0.into()).unwrap();
    assert_eq!(
        state.active(),
        &[(b"a".to_vec(), 20.into()), (b"b".to_vec(), 10.into())]
    );
    state.apply_correction(b"c", &10.into()).unwrap();
    assert_eq!(state.active()[2], (b"c".to_vec(), 10.into()));
    let tight = Bounds {
        text_bytes: 1,
        ..bounds
    };
    let mut limited =
        Modifiers::new(5.into(), vec![], vec![(b"a".to_vec(), 1.into())], tight).unwrap();
    assert_eq!(limited.apply_correction(b"b", &1.into()), Err(Error::Limit));
    assert_eq!(limited.active(), &[(b"a".to_vec(), 1.into())]);
}

#[test]
fn absent_zero_and_guard_faults_stay_distinct_without_queue_mutation() {
    let b = Bounds::default();
    assert_eq!(
        dispatch(None, &10.into(), &1.into(), b),
        Ok(Dispatch::Unrestricted)
    );
    let rate = |limit| {
        Modifiers::new(limit, vec![], vec![], b)
            .unwrap()
            .effective()
            .unwrap()
    };
    let zero = rate(0.into());
    assert_eq!(zero.interval_ms(), None);
    assert_eq!(
        dispatch(Some(&zero), &10.into(), &1.into(), b),
        Ok(Dispatch::Count(0.into()))
    );
    let negative = rate((-3).into());
    assert_eq!(
        dispatch(Some(&negative), &10.into(), &0.into(), b),
        Ok(Dispatch::Count(0.into()))
    );
    assert_eq!(
        dispatch(Some(&negative), &10.into(), &1.into(), b),
        Err(Error::Native(NativeFault::FunctionClause))
    );
    let positive = rate(5.into());
    assert_eq!(
        dispatch(Some(&positive), &10.into(), &0.into(), b),
        Ok(Dispatch::Count(1.into()))
    );
    assert_eq!(
        dispatch(Some(&positive), &1.into(), &1.into(), b),
        Err(Error::Native(NativeFault::FunctionClause))
    );
    assert_eq!(
        dispatch(Some(&positive), &0.into(), &1.into(), b),
        Err(Error::Native(NativeFault::FunctionClause))
    );
    assert_eq!(
        dispatch(Some(&positive), &400001.into(), &1.into(), b),
        Ok(Dispatch::Count(2.into()))
    );
}

#[test]
fn cpu_atom_and_binary_indicators_keep_identity_order_and_bounds() {
    let cpu = Indicator::Cpu;
    let binary_cpu = Indicator::Binary(b"cpu".to_vec());
    let binary_alias = Indicator::Binary(b"cpu.level".to_vec());
    let mut modifiers = IndicatorModifiers::new(
        100.into(),
        vec![
            (cpu.clone(), 10.into()),
            (binary_cpu.clone(), 20.into()),
            (binary_alias.clone(), 30.into()),
            (cpu.clone(), 99.into()),
        ],
        Vec::new(),
        Bounds::default(),
    )
    .unwrap();
    for (key, expected) in [(&cpu, 90), (&binary_cpu, 70), (&binary_alias, 40)] {
        modifiers.apply_indicator(key, &1.into()).unwrap();
        assert_eq!(
            modifiers.effective().unwrap().limit(),
            &BigInt::from(expected)
        );
    }
    assert_eq!(
        modifiers.active(),
        &[
            (cpu.clone(), 10.into()),
            (binary_cpu.clone(), 20.into()),
            (binary_alias.clone(), 30.into())
        ]
    );
    modifiers.apply_indicator(&cpu, &0.into()).unwrap();
    assert_eq!(modifiers.effective().unwrap().limit(), &BigInt::from(50));
    assert_eq!(
        modifiers.active(),
        &[(binary_cpu.clone(), 20.into()), (binary_alias, 30.into())]
    );
    assert!(
        cpu < binary_cpu,
        "native atoms precede binaries in record comparison"
    );
    let exact = Bounds {
        entries: 1,
        text_bytes: 3,
        integer_bits: 8,
    };
    let mut tight =
        IndicatorModifiers::new(5.into(), vec![(cpu.clone(), 15.into())], vec![], exact).unwrap();
    tight.apply_indicator(&cpu, &2.into()).unwrap();
    assert_eq!(tight.effective().unwrap().limit(), &BigInt::from(3));
    let before = tight.active().to_vec();
    assert_eq!(
        tight.apply_indicator_correction(&Indicator::Binary(b"four".to_vec()), &1.into()),
        Err(Error::Limit)
    );
    assert_eq!(tight.active(), before);
    assert!(matches!(
        IndicatorModifiers::new(
            5.into(),
            vec![(cpu, 15.into())],
            vec![],
            Bounds {
                text_bytes: 2,
                ..exact
            }
        ),
        Err(Error::Limit)
    ));
    let mut binary: Modifiers = Modifiers::new(5.into(), vec![], vec![], exact).unwrap();
    binary.apply_local(b"unknown-long-key", &1.into()).unwrap();
    assert!(
        binary.active().is_empty(),
        "old unknown binary update remains a no-op"
    );
}
