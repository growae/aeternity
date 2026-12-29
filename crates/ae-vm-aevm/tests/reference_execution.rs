use ae_vm_aevm::{
    execution::{self, Failure, Limits, Outcome, State, Stop},
    gas,
    memory::Memory,
    opcode::{self, GasTable, Version},
    word::Word,
};
use num_bigint::BigUint;
use num_traits::{One, Zero};
use serde_json::{Value as J, json};
use std::sync::LazyLock;

fn expand(v: &J, pool: &[J], ceiling: usize) -> J {
    match v {
        J::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
            let i = m["$ref"].as_u64().unwrap() as usize;
            assert!(i < ceiling);
            expand(&pool[i], pool, i)
        }
        J::Object(m) => J::Object(
            m.iter()
                .map(|(k, v)| (k.clone(), expand(v, pool, ceiling)))
                .collect(),
        ),
        J::Array(a) => J::Array(a.iter().map(|v| expand(v, pool, ceiling)).collect()),
        _ => v.clone(),
    }
}
static DATA: LazyLock<J> = LazyLock::new(|| {
    let p: J = serde_json::from_str(include_str!("fixtures/erlang_execution.json")).unwrap();
    let pool = p["values"].as_array().unwrap();
    expand(&p["root"], pool, pool.len())
});
static EXPANDED: LazyLock<J> = LazyLock::new(|| {
    let p: J =
        serde_json::from_str(include_str!("fixtures/erlang_execution_expanded.json")).unwrap();
    let pool = p["values"].as_array().unwrap();
    expand(&p["root"], pool, pool.len())
});
fn logical(mut v: J) -> J {
    if let Some(m) = v.as_object_mut() {
        for v in m.values_mut() {
            *v = logical(v.take());
        }
    }
    if let Some(a) = v.as_array_mut() {
        for v in a.iter_mut() {
            *v = logical(v.take());
        }
        if a.first().and_then(J::as_str) == Some("map") {
            a[1].as_array_mut().unwrap().sort_by_key(J::to_string);
        }
    }
    v
}
fn integer(n: impl ToString) -> J {
    json!(["integer", n.to_string()])
}
fn atom(s: &str) -> J {
    json!(["atom", s])
}
fn map(v: Vec<(J, J)>) -> J {
    json!([
        "map",
        v.into_iter()
            .map(|(k, v)| json!([k, v]))
            .collect::<Vec<_>>()
    ])
}
fn memory(m: &Memory) -> J {
    let mut pairs = m
        .words()
        .iter()
        .map(|(k, v)| (integer(k), integer(v.unsigned())))
        .collect::<Vec<_>>();
    pairs.push((atom("mem_size"), integer(m.size_in_words())));
    map(pairs)
}
fn memory_state(m: &Memory) -> J {
    map(vec![(atom("memory"), memory(m))])
}
fn state(s: &State) -> J {
    map(vec![
        (atom("memory"), memory(&s.memory)),
        (atom("cp"), integer(s.cp)),
        (atom("gas"), integer(&s.gas)),
        (
            atom("stack"),
            json!([
                "list",
                s.stack
                    .iter()
                    .map(|v| integer(v.unsigned()))
                    .collect::<Vec<_>>()
            ]),
        ),
        (
            atom("jumpdests"),
            map(s
                .jump_destinations
                .iter()
                .map(|i| (integer(i), atom("true")))
                .collect()),
        ),
        (atom("out"), json!(["binary", ""])),
        (
            atom("return_data"),
            json!(["binary", hex::encode(&s.return_data)]),
        ),
        (atom("logs"), json!(["list", []])),
    ])
}
fn failure(f: Failure) -> J {
    atom(match f {
        Failure::Call(name) => return atom(&name),
        Failure::Arithmetic => "arithmetic_error",
        Failure::OutOfGas => "out_of_gas",
        Failure::OutOfStack => "out_of_stack",
        Failure::PopEmpty => "error_pop_empty_stack",
        Failure::DupEmpty => "error_dup_empty_stack",
        Failure::DupTooSmall => "error_dup_too_small_stack",
        Failure::SwapEmpty => "error_swap_empty_stack",
        Failure::SwapTooSmall => "error_swap_too_small_stack",
        Failure::IllegalInstruction(op) => {
            return json!(["tuple", [atom("illegal_instruction"), integer(op)]]);
        }
        Failure::InvalidJumpDestination(w) => {
            return json!([
                "tuple",
                [["tuple", [atom("invalid_jumpdest"), integer(w.unsigned())]]]
            ]);
        }
    })
}
fn outcome(o: Outcome) -> J {
    match o {
        Outcome::Complete(s) => json!({"kind":"ok","state":state(&s)}),
        Outcome::Error { reason, gas } => {
            json!({"kind":"error","reason":failure(reason),"gas":gas.to_string()})
        }
        Outcome::Revert { output, gas } => {
            json!({"kind":"revert","message":hex::encode(output),"gas":gas.to_string()})
        }
        Outcome::Native(execution::Native::Gas(gas::Error::BadArithmetic)) => {
            json!({"kind":"native","class":"error","reason":atom("badarith")})
        }
        Outcome::Native(execution::Native::BadMatchBinary(b)) => {
            json!({"kind":"native","class":"error","reason":["tuple",[["atom","badmatch"],["binary",hex::encode(b)]]]})
        }
    }
}
fn number(v: &J) -> BigUint {
    v.as_str().unwrap().parse().unwrap()
}
fn input(row: &J) -> State {
    let mut s = State::new(
        Version::from_id(row["vm"].as_u64().unwrap() as u32).unwrap(),
        hex::decode(row["code"].as_str().unwrap()).unwrap(),
        number(&row["gas"]),
        gas::FloatProfile::Otp26Word64,
    );
    s.stack = row["stack"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| Word::from_unsigned(&number(v)))
        .collect();
    if let Some(data) = row["data"].as_str() {
        s.data = hex::decode(data).unwrap();
    }
    if let Some(data) = row["return_data"].as_str() {
        s.return_data = hex::decode(data).unwrap();
    }
    s
}

#[test]
fn historical_arithmetic_stack_memory_and_control_flow_match_original_interpreter() {
    let mut counts = [0usize; 2];
    for section in ["arithmetic", "boundaries", "programs"] {
        for (i, row) in DATA[section].as_array().unwrap().iter().enumerate() {
            let s = input(row);
            let before = s.clone();
            let result = execution::evaluate(&s, Limits::default()).unwrap();
            counts[usize::from(!matches!(&result, Outcome::Complete(_)))] += 1;
            assert_eq!(
                logical(outcome(result)),
                logical(row["result"].clone()),
                "{section}/{i}: {row}"
            );
            assert_eq!(s, before);
        }
    }
    assert_eq!(counts, [21665, 7200]);
}
#[test]
fn opcode_admission_and_original_metadata_match_all_historical_profiles() {
    for row in DATA["gates"].as_array().unwrap() {
        let vm = Version::from_id(row["vm"].as_u64().unwrap() as u32).unwrap();
        assert_eq!(
            vm.permits(row["opcode"].as_u64().unwrap() as u8),
            row["valid"].as_bool().unwrap(),
            "{row}"
        );
    }
    for row in DATA["metadata"].as_array().unwrap() {
        let actual =
            match opcode::metadata(row["opcode"].as_u64().unwrap() as u8, &GasTable::default()) {
                Some((a, b, c)) => {
                    json!({"kind":"ok","value":["tuple",[integer(a),integer(b),integer(c)]]})
                }
                None => json!({"kind":"native","class":"error","reason":atom("function_clause")}),
            };
        assert_eq!(actual, row["result"], "{row}");
    }
}

#[test]
fn trace_opcode_names_match_original_for_every_byte_independently_of_vm_admission() {
    let names: Vec<Option<&str>> =
        serde_json::from_str(include_str!("fixtures/erlang_opcode_names.json")).unwrap();
    assert_eq!(names.len(), 256);
    assert_eq!(names.iter().flatten().count(), 138);
    for (op, expected) in (u8::MIN..=u8::MAX).zip(names) {
        assert_eq!(opcode::name(op), expected, "opcode {op:#04x}");
    }

    // The original trace formatter requests a name before checking VM gates.
    assert_eq!(opcode::name(0x2f), Some("CREATOR"));
    assert!(!Version::Sophia1.permits(0x2f));
    assert!(Version::Sophia3.permits(0x2f));
    assert_eq!(opcode::name(0xfa), Some("STATICCALL"));
    for id in [1, 2, 3, 4, 6] {
        assert!(!Version::from_id(id).unwrap().permits(0xfa));
    }
    assert_eq!(opcode::name(0xfe), None);
    assert_eq!(opcode::name(0xff), Some("SUICIDE"));
}

fn gas_result(r: Result<BigUint, gas::Error>) -> J {
    match r {
        Ok(n) => json!({"kind":"ok","value":integer(n)}),
        Err(gas::Error::BadArithmetic) => {
            json!({"kind":"native","class":"error","reason":atom("badarith")})
        }
    }
}
#[test]
fn native_float_gas_rounding_and_sparse_memory_traces_match_original_helpers() {
    for row in DATA["gas_helpers"].as_array().unwrap() {
        let size = number(&row["size"]);
        let table = GasTable::default();
        assert_eq!(
            gas_result(gas::memory(&size, &table, gas::FloatProfile::Otp26Word64)),
            row["memory"],
            "memory {size}"
        );
        assert_eq!(
            gas_result(gas::memory_limit(
                &size,
                &table,
                gas::FloatProfile::Otp26Word64
            )),
            row["limit"],
            "limit {size}"
        );
        assert_eq!(
            gas_result(gas::all_but_one_64th(&size, gas::FloatProfile::Otp26Word64)),
            row["cap"],
            "cap {size}"
        );
    }
    for row in DATA["memory_traces"].as_array().unwrap() {
        let a = number(&row["address"]);
        let mut m = Memory::default();
        let mut states = Vec::new();
        m.store(&a, Word(std::array::from_fn(|i| i as u8)));
        states.push(memory_state(&m));
        m.store8(&(&a + 31u8), 255);
        states.push(memory_state(&m));
        let loaded = m.load(&(&a + 1u8));
        states.push(memory_state(&m));
        let from = if a.is_zero() { a.clone() } else { &a - 1u8 };
        let area = m.area(&from, 34, 34).unwrap();
        states.push(memory_state(&m));
        m.store(&a, Word::ZERO);
        states.push(memory_state(&m));
        let zero = m.area(&(BigUint::one() << 300usize), 0, 0).unwrap();
        states.push(memory_state(&m));
        assert_eq!(
            logical(json!(states)),
            logical(row["states"].clone()),
            "memory {a}"
        );
        assert_eq!(loaded.unsigned(), number(&row["loaded"]));
        assert_eq!(hex::encode(area), row["area"]);
        assert_eq!(hex::encode(zero), row["zero"]);
    }
}

#[test]
fn sparse_area_clips_both_ends_across_word_and_address_boundaries() {
    let base = (BigUint::one() << 256usize) - 64u8;
    let mut bytes = [0; 320];
    let mut memory = Memory::default();
    for offset in [0usize, 64, 128, 160, 288] {
        let value = Word(std::array::from_fn(|i| (offset + i + 1) as u8));
        memory.store(&(&base + offset), value);
        bytes[offset..offset + 32].copy_from_slice(&value.0);
    }
    let before = memory.clone();
    for offset in 0..32usize {
        for len in [0, 1, 32, 127, 128, 129, 159, 160, 161, 256] {
            let actual = memory.area(&(&base + offset), len, len).unwrap();
            assert_eq!(actual, bytes[offset..offset + len]);
        }
    }
    assert_eq!(memory, before);
    assert_eq!(memory.area(&base, 4097, 4096), Err(Stop::ResourceLimit));
    assert_eq!(memory, before);
}

#[test]
fn sparse_log_charges_the_last_zero_word_at_the_native_gas_boundary() {
    // MSTORE at 0, MSTORE8 at 1281, LOG0 of 4097 bytes from 31, MSIZE, STOP.
    let code = hex::decode("611a2b600052604461050153611001601fa05900").unwrap();
    let mut data = vec![0; 4097];
    data[0] = 0x2b;
    data[1250] = 0x44;
    for version in [
        Version::Sophia1,
        Version::Solidity1,
        Version::Sophia2,
        Version::Sophia3,
        Version::Sophia4,
    ] {
        let mut state = State::new(
            version,
            code.clone(),
            33_596u32.into(),
            gas::FloatProfile::Otp26Word64,
        );
        state.context.address = 101.into();
        let Outcome::Complete(done) = execution::evaluate(&state, Limits::default()).unwrap()
        else {
            panic!("expected LOG0 to succeed on {version:?}")
        };
        assert!(done.gas.is_zero());
        assert_eq!(done.stack, [Word::from(4128)]);
        assert_eq!(done.memory.words().len(), 2);
        assert_eq!(done.logs.len(), 1);
        assert_eq!(done.logs[0].data, data);
        state.gas -= 1u8;
        assert_eq!(
            execution::evaluate(&state, Limits::default()).unwrap(),
            Outcome::Error {
                reason: Failure::OutOfGas,
                gas: BigUint::zero()
            }
        );
    }
}

#[test]
fn native_limb_rounding_matches_expanded_gas_helpers() {
    assert_eq!(EXPANDED["gas_helpers"].as_array().unwrap().len(), 1254);
    let profile = gas::FloatProfile::Otp26Word64;
    let table = GasTable::default();
    for row in EXPANDED["gas_helpers"].as_array().unwrap() {
        let size = number(&row["size"]);
        assert_eq!(
            gas_result(gas::memory(&size, &table, profile)),
            row["memory"],
            "memory {size}"
        );
        assert_eq!(
            gas_result(gas::memory_limit(&size, &table, profile)),
            row["limit"],
            "limit {size}"
        );
        assert_eq!(
            gas_result(gas::all_but_one_64th(&size, profile)),
            row["cap"],
            "cap {size}"
        );
        assert_eq!(
            gas_result(gas::copy_words(&size, profile).map(|n| n * table.copy + table.very_low)),
            row["copy"],
            "copy {size}"
        );
    }
}
#[test]
fn expanded_native_data_padding_push_widths_and_random_words_match_original() {
    let mut count = 0;
    for section in ["data_programs", "pushes", "random"] {
        for (i, row) in EXPANDED[section].as_array().unwrap().iter().enumerate() {
            let s = input(row);
            let actual = execution::evaluate(&s, Limits::default()).unwrap();
            assert_eq!(
                logical(outcome(actual)),
                logical(row["result"].clone()),
                "{section}/{i}: {row}"
            );
            count += 1;
        }
    }
    assert_eq!(count, 7755);
}
#[test]
fn operational_limits_preserve_inputs_and_retry_to_native_outcomes() {
    let programs = [
        vec![0x60, 7, 0x60, 2, 10, 0],
        vec![0x60, 42, 0x60, 1, 0x52, 0x60, 1, 0x51, 0],
        vec![0x5b, 0x60, 0, 0x56],
        vec![0x60, 0x60, 0x60, 0, 0x60, 31, 0x39, 0],
    ];
    for code in programs {
        let s = State::new(
            Version::Sophia4,
            code,
            100u32.into(),
            gas::FloatProfile::Otp26Word64,
        );
        let before = s.clone();
        let expected = execution::evaluate(&s, Limits::default()).unwrap();
        for field in 0..3 {
            let mut stopped = 0;
            let mut reached = false;
            for allowance in 0..2000 {
                let mut limits = Limits::default();
                match field {
                    0 => limits.max_work = allowance,
                    1 => limits.max_bytes = allowance,
                    _ => limits.max_memory_words = allowance,
                };
                match execution::evaluate(&s, limits) {
                    Err(Stop::ResourceLimit) => stopped += 1,
                    Ok(result) => {
                        assert_eq!(result, expected);
                        reached = true;
                        break;
                    }
                    other => panic!("{other:?}"),
                }
                assert_eq!(s, before);
            }
            assert!(reached);
            if field < 2 {
                assert!(stopped > 0);
            }
            assert_eq!(
                execution::evaluate(&s, Limits::default()).unwrap(),
                expected
            );
        }
    }
    let s = State::new(
        Version::Sophia4,
        vec![0x31],
        0u8.into(),
        gas::FloatProfile::Otp26Word64,
    );
    assert_eq!(
        execution::evaluate(&s, Limits::default()),
        Err(Stop::UnimplementedInstruction(0x31))
    );
    let mut memory = Memory::default();
    memory.store(&1u8.into(), Word::from(42));
    let before = memory.clone();
    assert_eq!(
        memory.area(&1000u32.into(), 33, 32),
        Err(Stop::ResourceLimit)
    );
    assert_eq!(memory, before);
}

#[test]
fn default_work_cap_still_stops_hostile_loops_independently_of_consensus_gas() {
    for version in [
        Version::Sophia1,
        Version::Solidity1,
        Version::Sophia2,
        Version::Sophia3,
        Version::Sophia4,
    ] {
        let mut s = State::new(
            version,
            vec![0x5b, 0x60, 0, 0x56],
            100_000_000u32.into(),
            gas::FloatProfile::Otp26Word64,
        );
        let before = s.clone();
        assert_eq!(
            execution::evaluate(&s, Limits::default()),
            Err(Stop::ResourceLimit)
        );
        assert_eq!(s, before);
        assert_eq!(
            execution::evaluate(
                &s,
                Limits {
                    max_work: 0,
                    ..Default::default()
                }
            ),
            Err(Stop::ResourceLimit)
        );
        assert_eq!(s, before);
        s.gas = 100u8.into();
        assert!(matches!(
            execution::evaluate(&s, Limits::default()),
            Ok(Outcome::Error {
                reason: Failure::OutOfGas,
                ..
            })
        ));
    }
}

#[test]
fn step_trace_observes_original_opcode_names_before_admission_and_gas() {
    let names: Vec<Option<&str>> =
        serde_json::from_str(include_str!("fixtures/erlang_opcode_names.json")).unwrap();
    assert_eq!(names.len(), 256);
    for version in [
        Version::Sophia1,
        Version::Solidity1,
        Version::Sophia2,
        Version::Sophia3,
        Version::Sophia4,
    ] {
        for (op, expected) in (u8::MIN..=u8::MAX).zip(names.iter().copied()) {
            // Same inputs as the original trace_format/3 capture for every byte.
            let mut s = State::new(
                version,
                vec![0, 0, op],
                42u8.into(),
                gas::FloatProfile::Otp26Word64,
            );
            s.cp = 2;
            s.context.address = 0x1abcd.into();
            let mut seen = 0;
            let result = execution::evaluate_traced(&s, Limits::default(), 2, &mut |step| {
                seen += 1;
                assert_eq!(
                    (step.account, step.pc, step.opcode, step.name),
                    (0xabcd, 2, op, expected)
                );
                assert_eq!(step.gas, &BigUint::from(42u8));
                assert!(step.stack.is_empty());
                assert!(step.memory.words().is_empty());
                assert!(step.memory.size_in_words().is_zero());
            });
            assert_eq!(seen, 1);
            assert_eq!(result, execution::evaluate(&s, Limits::default()));
        }
    }
}

#[test]
fn step_trace_keeps_original_program_outcomes_across_historical_profiles() {
    let rows = DATA["programs"].as_array().unwrap();
    assert_eq!(rows.len(), 1560);
    let mut versions = std::collections::BTreeSet::new();
    for row in rows {
        let s = input(row);
        let before = s.clone();
        versions.insert(s.version.id());
        let mut seen = 0;
        let result = execution::evaluate_traced(&s, Limits::default(), 4, &mut |step| {
            seen += 1;
            assert_eq!(step.opcode, s.code[step.pc]);
        })
        .unwrap();
        assert!(seen <= 4);
        assert_eq!(
            logical(outcome(result)),
            logical(row["result"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
    }
    assert_eq!(versions.into_iter().collect::<Vec<_>>(), [1, 2, 3, 4, 6]);
}

#[test]
fn step_trace_is_bounded_and_borrows_the_pre_instruction_stack_and_memory() {
    let row = DATA["programs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["vm"] == 1
                && r["gas"] == "20"
                && r["code"] == "526000515900"
                && r["stack"] == json!(["0", "42"])
        })
        .unwrap();
    let s = input(row);
    let expected = [
        (0, 20u8, &[0u64, 42][..]),
        (1, 14, &[][..]),
        (3, 11, &[0][..]),
        (4, 8, &[42][..]),
        (5, 6, &[32, 42][..]),
    ];
    for limit in [0, 1, 2, 4, 5, 6, usize::MAX] {
        let mut seen = 0;
        let result = execution::evaluate_traced(&s, Limits::default(), limit, &mut |step| {
            let (pc, gas, stack) = expected[seen];
            assert_eq!(step.pc, pc);
            assert_eq!(step.gas, &BigUint::from(gas));
            assert!(
                step.stack
                    .iter()
                    .copied()
                    .eq(stack.iter().copied().map(Word::from))
            );
            if seen == 0 {
                assert!(step.memory.words().is_empty());
            } else {
                assert_eq!(
                    step.memory.words().get(&BigUint::zero()),
                    Some(&Word::from(42))
                );
            }
            seen += 1;
        })
        .unwrap();
        assert_eq!(seen, limit.min(expected.len()));
        assert_eq!(logical(outcome(result)), logical(row["result"].clone()));
    }
}

#[test]
fn step_trace_distinguishes_vm_errors_from_preparation_stops_and_primitive_entry() {
    let mut s = State::new(
        Version::Sophia1,
        vec![0x60, 1, 0],
        BigUint::zero(),
        gas::FloatProfile::Otp26Word64,
    );
    s.context.address = (-2).into();
    let mut seen = 0;
    let result = execution::evaluate_traced(&s, Limits::default(), 1, &mut |step| {
        seen += 1;
        assert_eq!(
            (step.account, step.pc, step.name),
            (65534, 0, Some("PUSH1"))
        );
        assert!(step.gas.is_zero());
    });
    assert_eq!(seen, 1);
    assert!(matches!(
        result,
        Ok(Outcome::Error {
            reason: Failure::OutOfGas,
            ..
        })
    ));
    let limits = Limits {
        max_work: 0,
        ..Limits::default()
    };
    let mut unexpected = |_: execution::TraceStep<'_>| seen += 1;
    assert_eq!(
        execution::evaluate_traced(&s, limits, 1, &mut unexpected),
        Err(Stop::ResourceLimit)
    );
    s.context.address = 0.into();
    for len in [0, 32] {
        s.data = vec![0; len];
        assert_eq!(
            execution::evaluate_traced(&s, Limits::default(), 1, &mut unexpected),
            execution::evaluate(&s, Limits::default())
        );
    }
    assert_eq!(seen, 1);
}

#[test]
fn step_trace_limit_does_not_change_work_stops_on_repeated_jumps() {
    let s = State::new(
        Version::Sophia4,
        vec![0x5b, 0x60, 0, 0x56],
        1000u16.into(),
        gas::FloatProfile::Otp26Word64,
    );
    let limits = Limits {
        max_work: 16,
        ..Limits::default()
    };
    let mut positions = Vec::new();
    let result = execution::evaluate_traced(&s, limits, 4, &mut |step| positions.push(step.pc));
    assert_eq!(positions, [0, 1, 3, 0]);
    assert_eq!(result, Err(Stop::ResourceLimit));
    assert_eq!(result, execution::evaluate(&s, limits));
}

#[test]
fn padded_codecopy_overwrites_sparse_words_at_the_native_gas_boundary() {
    // In the original VM these 31 copies each read the last 13 code bytes
    // and pad to 65,533 bytes. Sentinels straddle both ends of the range.
    let mut code =
        hex::decode("60a16101005360b16101015360c16180ff5360d1620100fd5360e1620100fe53").unwrap();
    let copy = hex::decode("61fffd6200017e61010139").unwrap();
    code.extend(copy.repeat(31));
    code.extend(hex::decode("6040610100a06020620100dfa059620100df516000f3").unwrap());
    let mut first = vec![0; 64];
    first[0] = 0xa1;
    first[1..14].copy_from_slice(&code[382..]);
    for version in [
        Version::Sophia1,
        Version::Sophia2,
        Version::Sophia3,
        Version::Sophia4,
    ] {
        let mut s = State::new(
            version,
            code.clone(),
            206_840u32.into(),
            gas::FloatProfile::Otp26Word64,
        );
        s.context.address = 11.into();
        s.out_type = Some(std::sync::Arc::new(ae_vm_aevm::runtime_heap::Type::Word));
        s.stack.push(Word::from(32));
        s.memory.store(&32u8.into(), Word::from(501));
        s.memory.store(&64u8.into(), Word::from(211));
        let before = s.clone();
        let Outcome::Complete(done) = execution::evaluate(&s, Limits::default()).unwrap() else {
            panic!("expected CODECOPY to finish")
        };
        assert!(done.gas.is_zero());
        assert_eq!(done.stack, [Word::from(65_792), Word::from(32)]);
        assert_eq!(done.memory.words().len(), 4);
        assert_eq!(done.logs.len(), 2);
        assert_eq!(done.logs[0].data, first);
        assert_eq!(done.logs[1].data, Word::from(0xe1).0);
        assert_eq!(done.output, Word::from(0xe1).0);
        assert_eq!(s, before);
        s.gas -= 1u8;
        assert_eq!(
            execution::evaluate(&s, Limits::default()).unwrap(),
            Outcome::Error {
                reason: Failure::OutOfGas,
                gas: BigUint::zero()
            }
        );
    }
}

#[test]
fn zero_padding_expands_memory_without_allocating_empty_words() {
    // PUSH2 65533, PUSH32 max, PUSH2 257, COPY, MSIZE, STOP.
    for (op, gas) in [(0x37, 20_582u64), (0x3e, 14_438)] {
        let mut code = vec![0x61, 0xff, 0xfd, 0x7f];
        code.extend([255; 32]);
        code.extend([0x61, 1, 1, op, 0x59, 0]);
        let mut s = State::new(
            Version::Solidity1,
            code,
            gas.into(),
            gas::FloatProfile::Otp26Word64,
        );
        let limits = Limits {
            max_memory_words: 0,
            ..Limits::default()
        };
        let Outcome::Complete(done) = execution::evaluate(&s, limits).unwrap() else {
            panic!("expected sparse copy to finish")
        };
        assert!(done.gas.is_zero());
        assert!(done.memory.words().is_empty());
        assert_eq!(done.stack, [Word::from(65_792)]);
        s.gas -= 1u8;
        assert_eq!(
            execution::evaluate(&s, limits).unwrap(),
            Outcome::Error {
                reason: Failure::OutOfGas,
                gas: BigUint::zero()
            }
        );
    }
}

#[test]
fn padded_extcodecopy_clips_partial_words_and_honors_work_limits() {
    let mut s = State::new(
        Version::Sophia4,
        vec![0x3c, 0],
        50_000u32.into(),
        gas::FloatProfile::Otp26Word64,
    );
    let original = vec![0xab; 192];
    s.memory.write_area(&0u8.into(), &original);
    s.external_code_blocks.insert(7u8.into(), vec![0xcc, 0xdd]);
    for offset in 0..32usize {
        for n in [0, 1, 2, 13, 31, 32, 33, 63, 64, 65, 128] {
            s.stack = vec![
                Word::from(7),
                Word::from(offset as u64),
                Word::from(1),
                Word::from(n as u64),
            ];
            let mut expected = original.clone();
            if n > 0 {
                expected[offset] = 0xdd;
                expected[offset + 1..offset + n].fill(0);
            }
            let Outcome::Complete(mut done) = execution::evaluate(&s, Limits::default()).unwrap()
            else {
                panic!("expected EXTCODECOPY to finish")
            };
            assert_eq!(done.memory.area(&0u8.into(), 192, 192).unwrap(), expected);
        }
    }
    let before = s.clone();
    // The final case copies one byte and clears four occupied words.
    // Interrupt in the middle of clearing, then retry the same state.
    let limited = |max_work| {
        execution::evaluate(
            &s,
            Limits {
                max_work,
                ..Limits::default()
            },
        )
    };
    assert_eq!(limited(17), Err(Stop::ResourceLimit));
    assert!(matches!(limited(20), Ok(Outcome::Complete(_))));
    assert_eq!(s, before);
}

#[test]
fn zero_stores_expand_msize_and_charge_gas_without_retaining_words() {
    // Unaligned MSTORE 0 at byte 1 and MSTORE8 256 at byte 64.
    let code = vec![0x60, 0, 0x60, 1, 0x52, 0x61, 1, 0, 0x60, 64, 0x53, 0x59, 0];
    let limits = Limits {
        max_memory_words: 0,
        ..Limits::default()
    };
    for version in [
        Version::Sophia1,
        Version::Solidity1,
        Version::Sophia2,
        Version::Sophia3,
        Version::Sophia4,
    ] {
        let mut s = State::new(
            version,
            code.clone(),
            29u8.into(),
            gas::FloatProfile::Otp26Word64,
        );
        let Outcome::Complete(done) = execution::evaluate(&s, limits).unwrap() else {
            panic!("zero stores should finish")
        };
        assert_eq!(done.stack, [Word::from(96)]);
        assert!(done.gas.is_zero());
        assert!(done.memory.words().is_empty());
        s.gas -= 1u8;
        assert_eq!(
            execution::evaluate(&s, limits).unwrap(),
            Outcome::Error {
                reason: Failure::OutOfGas,
                gas: BigUint::zero()
            }
        );
        s.code[7] = 1;
        s.gas += 1u8;
        assert_eq!(execution::evaluate(&s, limits), Err(Stop::ResourceLimit));
    }
}

#[test]
fn unaligned_stores_reuse_the_last_live_word_in_either_direction() {
    let limits = Limits {
        max_memory_words: 1,
        ..Limits::default()
    };
    let mut high_byte = [0; 32];
    high_byte[0] = 1;
    for offset in 1..32u8 {
        let right = vec![0x60, 1, 0x60, 0, 0x52, 0x60, 7, 0x60, offset, 0x52, 0x59, 0];
        let mut left = vec![0x60, 7, 0x60, offset, 0x52, 0x7f];
        left.extend(high_byte);
        left.extend([0x60, offset, 0x52, 0x59, 0]);
        for (code, address, byte) in [(right, 31 + offset, 7), (left, offset, 1)] {
            let s = State::new(
                Version::Sophia1,
                code,
                26u8.into(),
                gas::FloatProfile::Otp26Word64,
            );
            let before = s.clone();
            let Outcome::Complete(done) = execution::evaluate(&s, limits).unwrap() else {
                panic!("one live word should fit")
            };
            let mut expected = Memory::default();
            expected.store8(&63u8.into(), 0);
            expected.store8(&address.into(), byte);
            assert_eq!(done.memory, expected);
            assert_eq!(done.stack, [Word::from(64)]);
            assert!(done.gas.is_zero());
            assert_eq!(s, before);
        }
    }
    // A write that leaves nonzero data on both sides still requires two slots.
    high_byte[31] = 7;
    let mut s = State::new(
        Version::Sophia1,
        vec![0x52, 0],
        9u8.into(),
        gas::FloatProfile::Otp26Word64,
    );
    s.stack = vec![Word::from(1), Word(high_byte)];
    let before = s.clone();
    assert_eq!(execution::evaluate(&s, limits), Err(Stop::ResourceLimit));
    assert_eq!(s, before);
    let Outcome::Complete(done) = execution::evaluate(&s, Limits::default()).unwrap() else {
        panic!("retry with room for both words")
    };
    assert_eq!(done.memory.words().len(), 2);
    assert!(done.gas.is_zero());
}

#[test]
fn repeated_unaligned_zero_stores_finish_at_the_original_gas_boundary() {
    let mut code = vec![0x61, 0x10, 0, 0x5b];
    for _ in 0..128 {
        code.extend([0x60, 0, 0x60, 1, 0x52]);
    }
    code.extend([0x60, 1, 0x90, 3, 0x80, 0x60, 3, 0x57, 0x59, 0]);
    let s = State::new(
        Version::Sophia1,
        code,
        4_825_099u32.into(),
        gas::FloatProfile::Otp26Word64,
    );
    let Outcome::Complete(done) = execution::evaluate(&s, Limits::default()).unwrap() else {
        panic!("4,096 batches should fit")
    };
    assert_eq!(done.stack, [Word::from(64), Word::ZERO]);
    assert!(done.gas.is_zero());
    assert!(done.memory.words().is_empty());
}
