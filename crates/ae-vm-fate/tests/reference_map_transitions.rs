use ae_vm_fate::{
    Limits,
    code::{
        Instruction,
        Operand::{self, Immediate as Imm, Stack},
    },
    encoding,
    gas::Meter,
    machine::{Context, Control, Executor, Outcome, Reason, State},
    maps::{listing::Overrides, order::WordSize},
    opcodes::Opcode::{self, *},
    store::{
        Backend, Stores, Version,
        read::CachedSubtreeBackend,
        write::{RawMap, SubtreeBackend},
    },
    types::Version as Vm,
    value::Value,
};
use serde_json::Value as Json;
use std::collections::BTreeMap;
#[path = "support/otp_order.rs"]
mod otp_order;

// Comparing or listing these plain maps must never open a contract store.
#[derive(Clone, Debug)]
struct NoStore;
impl Backend for NoStore {
    type Error = std::convert::Infallible;
    fn get(&self, _: &[u8]) -> Result<Vec<u8>, Self::Error> {
        unreachable!()
    }
    fn get_cached(&mut self, _: &[u8]) -> Result<Vec<u8>, Self::Error> {
        unreachable!()
    }
    fn put(&mut self, _: Vec<u8>, _: Vec<u8>) {
        unreachable!()
    }
}
impl SubtreeBackend for NoStore {
    fn subtree(&self, _: &[u8], _: usize) -> Result<Option<(RawMap, usize)>, Self::Error> {
        unreachable!()
    }
}
impl CachedSubtreeBackend for NoStore {
    fn subtree_cached(
        &mut self,
        _: &[u8],
        _: usize,
    ) -> Result<Option<(RawMap, usize)>, Self::Error> {
        unreachable!()
    }
}

fn integer(n: u64) -> Value {
    Value::Integer(n.into())
}
fn key(i: u8) -> Value {
    Value::String(if i.is_multiple_of(2) {
        vec![64 + i]
    } else {
        vec![32, 64 + i]
    })
}
fn pair(i: u8, value: u64) -> Value {
    Value::Tuple(vec![key(i), integer(value)])
}
fn record(map: Value) -> Value {
    Value::Tuple(vec![
        integer(42),
        Value::List(vec![Value::Variant {
            arities: vec![0.into(), 1.into()],
            tag: 1,
            values: vec![map],
        }]),
    ])
}
fn meter(state: &State<NoStore>, expected: &Json) {
    assert_eq!(
        state.meter.gas,
        (1_000_000 - expected[0].as_u64().unwrap()).into()
    );
    assert_eq!(
        state.meter.created_cells,
        expected[1].as_u64().unwrap().into()
    );
    assert!(state.accumulator.rest.is_empty());
}

fn each_profile(
    mut check: impl FnMut(&Executor<'_, NoStore, ae_vm_fate::maps::order::Otp26>, State<NoStore>),
) {
    // The HAMT keys here are binaries and independent of dynamic atom indices.
    let order = otp_order::profile(
        &serde_json::from_str(include_str!("fixtures/erlang_fate_order_0.json")).unwrap(),
    );
    let overrides = Overrides::default();
    for (protocol, vm_version) in [
        (4, Vm::One),
        (5, Vm::One),
        (5, Vm::Two),
        (6, Vm::One),
        (6, Vm::Two),
        (6, Vm::Three),
        (7, Vm::One),
        (7, Vm::Two),
        (7, Vm::Three),
    ] {
        let context = Context {
            current_contract: [1; 32],
            vm_version,
            in_auth: false,
            on_chain: true,
            reserved_gas: 0.into(),
            arithmetic_word_size: WordSize::Bits64,
            unicode_profile: ae_vm_fate::unicode::Profile::Otp26Unicode15,
            bls_profile: ae_crypto::bls::Profile::Mcl11976beLlvm64VintArm64,
        };
        let contracts = BTreeMap::new();
        let executor = Executor {
            context: &context,
            order: &order,
            overrides: &overrides,
            contracts: &contracts,
        };
        let initial = State::<NoStore> {
            accumulator: Default::default(),
            memory: Default::default(),
            stores: Stores::new(Version::for_protocol(protocol)),
            meter: Meter {
                protocol,
                gas: 1_000_000.into(),
                created_cells: 980.into(),
                metering_floor: None,
            },
        };
        check(&executor, initial);
    }
}

#[test]
fn map_growth_replacement_and_record_comparisons_follow_the_active_fork() {
    let traces: Json =
        serde_json::from_str(include_str!("fixtures/erlang_fate_map_transitions.json")).unwrap();
    each_profile(|executor, initial| {
        let protocol = initial.meter.protocol;
        let vm_version = executor.context.vm_version;
        let trace = &traces[if protocol == 4 {
            "lima"
        } else {
            "iris_and_later"
        }];
        let step = |state: &State<NoStore>, opcode: Opcode, operands: Vec<Operand>| {
            let instruction = Instruction { opcode, operands };
            match executor
                .step(state, &instruction, Limits::default())
                .unwrap()
            {
                Outcome::Continue {
                    state,
                    control: Control::Next,
                    ..
                } => state,
                other => panic!("protocol {protocol} {vm_version:?} {opcode:?}: {other:?}"),
            }
        };
        let mut pairs: Vec<_> = (1..=32).rev().map(|i| pair(i, i.into())).collect();
        pairs.push(pair(31, 311));
        let grow = (
            MapUpdate,
            vec![Stack, Stack, Imm(key(33)), Imm(integer(33))],
        );
        let program = [
            (MapFromList, vec![Stack, Imm(Value::List(pairs))]),
            grow.clone(),
            (
                MapUpdate,
                vec![Stack, Stack, Imm(key(32)), Imm(integer(321))],
            ),
            (MapDelete, vec![Stack, Stack, Imm(key(33))]),
        ];
        let mut state = initial.clone();
        for (index, (opcode, args)) in program.into_iter().enumerate() {
            let row = &trace["steps"][index];
            state = step(&state, opcode, args);
            meter(&state, &row["meter"]);
            let listed = step(&state, MapToList, vec![Stack, Stack]);
            meter(&listed, &row["list_meter"]);
            let expected = hex::decode(row["list"].as_str().unwrap()).unwrap();
            assert_eq!(
                encoding::encode(&listed.accumulator.top, Limits::default()).unwrap(),
                expected,
                "{protocol} {vm_version:?} step {index}"
            );

            // OTP writes the list before charging for its cells. One gas
            // short still exposes the written list and the updated count.
            let mut boundary = state.clone();
            boundary.meter.gas -= &listed.meter.gas;
            let exact = step(&boundary, MapToList, vec![Stack, Stack]);
            assert_eq!(exact.meter.gas, 0.into());
            assert_eq!(exact.accumulator, listed.accumulator);
            assert_eq!(exact.meter.created_cells, listed.meter.created_cells);
            boundary.meter.gas -= 1;
            let list = Instruction {
                opcode: MapToList,
                operands: vec![Stack, Stack],
            };
            let Outcome::Abort {
                state: failed,
                reason: Reason::OutOfGas,
                ..
            } = executor.step(&boundary, &list, Limits::default()).unwrap()
            else {
                panic!(
                    "expected listing to exhaust gas in protocol {protocol}, {vm_version:?} step {index}"
                )
            };
            assert_eq!(failed.meter.gas, 0.into());
            assert_eq!(failed.accumulator, listed.accumulator);
            assert_eq!(failed.meter.created_cells, listed.meter.created_cells);
            assert_eq!(boundary.accumulator, state.accumulator);
        }
        assert_eq!(
            encoding::encode(&state.accumulator.top, Limits::default()).unwrap(),
            hex::decode(trace["final"].as_str().unwrap()).unwrap()
        );
        let regrown = step(&state, grow.0, grow.1);
        meter(&regrown, &trace["regrown"][0]);
        let big = regrown.accumulator.top;
        assert_eq!(
            encoding::encode(&big, Limits::default()).unwrap(),
            hex::decode(trace["regrown"][1].as_str().unwrap()).unwrap()
        );
        // Lima orders all keys before values. Iris compares corresponding
        // key/value pairs in order, and places negative bitsets last.
        let a = record(Value::Map(BTreeMap::from([
            (integer(1), integer(9)),
            (integer(2), integer(0)),
        ])));
        let b = record(Value::Map(BTreeMap::from([
            (integer(1), integer(0)),
            (integer(3), integer(0)),
        ])));
        let bits = |n: i32| {
            record(Value::Map(BTreeMap::from([(
                integer(1),
                Value::Bits(n.into()),
            )])))
        };
        let (c, d) = (bits(-1), bits(4));
        for (index, (lhs, rhs)) in [
            (&a, &b),
            (&b, &a),
            (&a, &a),
            (&c, &d),
            (&d, &c),
            (&big, &big),
        ]
        .into_iter()
        .enumerate()
        {
            for (i, opcode) in [Lt, Gt, Elt, Egt, Eq, Neq].into_iter().enumerate() {
                let row = &trace["compares"][index][i];
                let result = step(
                    &initial,
                    opcode,
                    vec![Stack, Imm(lhs.clone()), Imm(rhs.clone())],
                );
                meter(&result, &row[1]);
                assert_eq!(
                    result.accumulator.top,
                    Value::Boolean(row[0].as_bool().unwrap()),
                    "{protocol} {vm_version:?} {index} {opcode:?}"
                );
            }
        }
    });
}

#[test]
fn walking_map_pairs_in_place_matches_separate_registers_at_each_limit() {
    use ae_vm_fate::machine::{Error, Register};
    each_profile(|executor, initial| {
        let pairs: Vec<_> = (1..=12).map(|i| pair(i, i.into())).collect();
        for (input, key) in [
            (
                Operand::Argument(integer(1)),
                Register::Argument(integer(1)),
            ),
            (
                Operand::Variable(integer(1)),
                Register::Variable(integer(1)),
            ),
        ] {
            // Both indices have the same walk cost. A separate destination
            // produces the old, fully materialized TL result on every step.
            let separate = Register::Argument(integer(2));
            let tl = |dst| Instruction {
                opcode: Tl,
                operands: vec![dst, input.clone()],
            };
            let inplace = tl(input.clone());
            let copy = tl(Operand::Argument(integer(2)));
            let mut state = initial.clone();
            state.memory.insert(key.clone(), Value::List(pairs.clone()));
            let snapshot = state.clone();
            for (i, first) in pairs.iter().enumerate() {
                for (opcode, expected) in [(Hd, first.clone()), (IsNil, Value::Boolean(false))] {
                    let ins = Instruction {
                        opcode,
                        operands: vec![Stack, input.clone()],
                    };
                    let Outcome::Continue { state: probe, .. } =
                        executor.step(&state, &ins, Limits::default()).unwrap()
                    else {
                        panic!()
                    };
                    assert_eq!(&probe.accumulator.top, &expected);
                }
                let limits = Limits::default();
                let Outcome::Continue {
                    state: plain,
                    remaining_limits: rest,
                    ..
                } = executor.step(&state, &copy, limits).unwrap()
                else {
                    panic!()
                };
                let exact = Limits {
                    max_nodes: limits.max_nodes - rest.max_nodes,
                    max_bytes: limits.max_bytes - rest.max_bytes,
                    max_depth: 2,
                };
                for low in [
                    Limits {
                        max_bytes: exact.max_bytes - 1,
                        ..exact
                    },
                    Limits {
                        max_nodes: exact.max_nodes - 1,
                        ..exact
                    },
                    Limits {
                        max_depth: 1,
                        ..exact
                    },
                ] {
                    for ins in [&inplace, &copy] {
                        assert!(matches!(
                            executor.step(&state, ins, low),
                            Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
                        ));
                    }
                }
                let Outcome::Continue {
                    state: next,
                    remaining_limits,
                    ..
                } = executor.step(&state, &inplace, exact).unwrap()
                else {
                    panic!()
                };
                assert_eq!(
                    (remaining_limits.max_nodes, remaining_limits.max_bytes),
                    (0, 0)
                );
                assert_eq!(next.meter, plain.meter);
                assert_eq!(next.memory.get(&key), plain.memory.get(&separate));
                assert_eq!(
                    next.memory.get(&key),
                    Some(&Value::List(pairs[i + 1..].to_vec()))
                );
                assert_eq!(
                    state.memory.get(&key),
                    Some(&Value::List(pairs[i..].to_vec()))
                );
                state = next;
            }
            assert!(matches!(
                executor.step(&state, &inplace, Limits::default()),
                Ok(Outcome::Abort {
                    reason: Reason::TailEmpty,
                    ..
                })
            ));
            assert_eq!(snapshot.memory.get(&key), Some(&Value::List(pairs.clone())));
        }
    });
}
