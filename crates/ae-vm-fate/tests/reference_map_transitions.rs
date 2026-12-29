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
        (8, Vm::One),
        (8, Vm::Two),
        (8, Vm::Three),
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
            // Both indices have the same walk cost. Compute the expected
            // budget separately over the fully materialized values.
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
                let list = Value::List(pairs[i..].to_vec());
                let tail = Value::List(pairs[i + 1..].to_vec());
                let expected = [
                    &Value::Void,
                    &integer(1),
                    &list,
                    &integer(2),
                    &integer(1),
                    &list,
                    &tail,
                ]
                .into_iter()
                .try_fold(limits, |remaining, value| {
                    ae_vm_fate::value::check_limits(value, remaining)
                })
                .unwrap();
                assert_eq!(
                    (rest.max_nodes, rest.max_bytes),
                    (expected.max_nodes, expected.max_bytes)
                );
                assert_eq!(plain.memory.get(&key), Some(&list));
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

// aefa_fate_eval with 980 existing cells. Cross the gas step at 1,024
// and both sides of the bounded CONS prefix twice, alternating registers.
#[test]
fn list_registers_keep_the_native_meter_and_prior_versions() {
    use ae_vm_fate::machine::Register;
    each_profile(|executor, mut state| {
        let key = |i: usize| {
            if i % 2 == 0 {
                Register::Variable(integer(1))
            } else {
                Register::Argument(integer(2))
            }
        };
        let reg = |i: usize| {
            if i % 2 == 0 {
                Operand::Variable(integer(1))
            } else {
                Operand::Argument(integer(2))
            }
        };
        let item = |i: u8| Value::Tuple(vec![integer(i.into()), Value::String(vec![i; 64])]);
        let step = |s: &State<NoStore>, opcode, operands| {
            let ins = Instruction { opcode, operands };
            let Outcome::Continue {
                state,
                control: Control::Next,
                ..
            } = executor.step(s, &ins, Limits::default()).unwrap()
            else {
                panic!("{ins:?}")
            };
            state
        };
        state.memory.insert(key(0), Value::List(vec![]));
        let mut saved = vec![state.clone()];
        let has_length = executor.context.vm_version == Vm::One;
        for i in 0..65 {
            let head = item(65 - i as u8);
            state = step(&state, Cons, vec![reg(i + 1), Imm(head.clone()), reg(i)]);
            for (op, dst, expected) in [
                (Hd, 3, head),
                (IsNil, 4, Value::Boolean(false)),
                (Length, 5, integer(i as u64 + 1)),
            ] {
                if op == Length && !has_length {
                    continue;
                }
                state = step(
                    &state,
                    op,
                    vec![Operand::Variable(integer(dst)), reg(i + 1)],
                );
                assert_eq!(
                    state.memory.get(&Register::Variable(integer(dst))),
                    Some(&expected)
                );
            }
            saved.push(state.clone());
        }
        let full_gas = if has_length { 997_184 } else { 997_834 };
        assert_eq!(state.meter.gas, full_gas.into());
        assert_eq!(state.meter.created_cells, 1110.into());
        for i in (1..=65).rev() {
            state = step(&state, Tl, vec![reg(i - 1), reg(i)]);
            assert_eq!(state.memory.get(&key(i)), saved[i].memory.get(&key(i)));
            assert_eq!(
                state.memory.get(&key(i - 1)),
                saved[i - 1].memory.get(&key(i - 1))
            );
        }
        assert_eq!(state.meter.gas, (full_gas - 650).into());
        assert_eq!(state.meter.created_cells, 1110.into());
        for (i, snapshot) in saved.iter().enumerate() {
            let expected = Value::List((66 - i as u8..=65).map(item).collect());
            assert_eq!(snapshot.memory.get(&key(i)), Some(&expected));
        }
    });
}

#[test]
fn cons_aliasing_the_tail_charges_both_lists_and_preserves_entry_on_failure() {
    use ae_vm_fate::machine::{Error, Register};
    each_profile(|executor, mut state| {
        let dst = Operand::Argument(integer(1));
        let key = Register::Argument(integer(1));
        let head = pair(1, 2);
        let tail = Value::List(vec![pair(3, 4)]);
        let full = Value::List(vec![head.clone(), pair(3, 4)]);
        state.memory.insert(key.clone(), tail.clone());
        let ins = Instruction {
            opcode: Cons,
            operands: vec![dst.clone(), Imm(head.clone()), dst],
        };
        let limits = Limits::default();
        let one = integer(1);
        let left = [
            &Value::Void,
            &one,
            &tail,
            &one,
            &head,
            &one,
            &head,
            &tail,
            &full,
        ]
        .into_iter()
        .try_fold(limits, |l, v| ae_vm_fate::value::check_limits(v, l))
        .unwrap();
        let exact = Limits {
            max_nodes: limits.max_nodes - left.max_nodes,
            max_bytes: limits.max_bytes - left.max_bytes,
            max_depth: 2,
        };
        for low in [
            Limits {
                max_nodes: exact.max_nodes - 1,
                ..exact
            },
            Limits {
                max_bytes: exact.max_bytes - 1,
                ..exact
            },
            Limits {
                max_depth: 1,
                ..exact
            },
        ] {
            assert!(matches!(
                executor.step(&state, &ins, low),
                Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
            ));
        }
        state.meter.gas = 11.into();
        assert!(matches!(
            executor.step(&state, &ins, exact),
            Ok(Outcome::Abort {
                reason: Reason::OutOfGas,
                ..
            })
        ));
        assert_eq!(state.memory.get(&key), Some(&tail));
        state.meter.gas = 12.into();
        let Outcome::Continue {
            state: next,
            remaining_limits: rest,
            ..
        } = executor.step(&state, &ins, exact).unwrap()
        else {
            panic!()
        };
        assert_eq!((rest.max_nodes, rest.max_bytes), (0, 0));
        assert_eq!(next.memory.get(&key), Some(&full));
        assert_eq!(state.memory.get(&key), Some(&tail));
        assert_eq!(next.meter.gas, 0.into());
    });
}

#[test]
fn map_queries_preserve_aliases_and_charge_every_operand_before_the_write() {
    use ae_vm_fate::machine::{Error, Register};
    each_profile(|executor, mut state| {
        let slot = Register::Argument(integer(2));
        let src = Operand::Argument(integer(2));
        let map = Value::Map((1..=33).map(|n| (integer(n), pair(1, n))).collect());
        state.memory.insert(slot.clone(), map.clone());
        let fallback = Value::String(vec![42; 256]);
        let lookup = Instruction {
            opcode: MapLookupd,
            operands: vec![src.clone(), src.clone(), Stack, Imm(fallback.clone())],
        };
        state.accumulator.top = integer(33);
        let result = pair(1, 33);
        let limits = Limits::default();
        let two = integer(2);
        // The default is evaluated even on a hit. The map and default
        // each count at instruction entry and again when read.
        let left = [
            &state.accumulator.top,
            &two,
            &map,
            &two,
            &two,
            &fallback,
            &map,
            &fallback,
            &result,
        ]
        .into_iter()
        .try_fold(limits, |l, v| ae_vm_fate::value::check_limits(v, l))
        .unwrap();
        let exact = Limits {
            max_nodes: limits.max_nodes - left.max_nodes,
            max_bytes: limits.max_bytes - left.max_bytes,
            ..limits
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
        ] {
            assert!(matches!(
                executor.step(&state, &lookup, low),
                Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
            ));
        }
        state.meter.gas = 10.into();
        let Outcome::Continue {
            state: next,
            remaining_limits,
            ..
        } = executor.step(&state, &lookup, exact).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            (remaining_limits.max_nodes, remaining_limits.max_bytes),
            (0, 0)
        );
        assert_eq!(next.memory.get(&slot), Some(&result));
        assert_eq!(next.meter.gas, 0.into());
        assert_eq!(next.meter.created_cells, 979.into());
        assert_eq!(next.accumulator.top, Value::Void);
        assert_eq!(state.memory.get(&slot), Some(&map));
        assert_eq!(state.accumulator.top, integer(33));

        let mut missing = state.clone();
        missing.accumulator.top = integer(0);
        let Outcome::Continue { state: next, .. } =
            executor.step(&missing, &lookup, limits).unwrap()
        else {
            panic!()
        };
        assert_eq!(next.memory.get(&slot), Some(&fallback));

        // Successful cached reads and deletions never access the backend.
        let cached = Value::StoreMap {
            id: 7.into(),
            cache: BTreeMap::from([
                (integer(33), result.clone()),
                (integer(0), Value::Tombstone),
            ]),
        };
        state.memory.insert(slot.clone(), cached.clone());
        for (opcode, key, expected) in [
            (MapLookup, 33, result),
            (MapMember, 33, Value::Boolean(true)),
            (MapMember, 0, Value::Boolean(false)),
        ] {
            let instruction = Instruction {
                opcode,
                operands: vec![src.clone(), src.clone(), Imm(integer(key))],
            };
            let Outcome::Continue { state: next, .. } =
                executor.step(&state, &instruction, limits).unwrap()
            else {
                panic!()
            };
            assert_eq!(next.memory.get(&slot), Some(&expected));
            assert_eq!(next.meter.gas, 0.into());
            assert_eq!(state.memory.get(&slot), Some(&cached));
        }
    });
}

#[test]
fn record_projections_keep_aliases_and_the_full_operand_budget() {
    use ae_vm_fate::machine::{Error, Register};
    each_profile(|executor, mut state| {
        let key = Register::Variable(integer(1));
        let src = Operand::Variable(integer(1));
        let map = Value::Map((1..=33).map(|i| (integer(i), pair(1, i))).collect());
        let items = vec![integer(42), map, integer(84)];
        let tuple = Value::Tuple(items.clone());
        let variant = Value::Variant {
            arities: vec![0.into(), 3.into()],
            tag: 1,
            values: items,
        };
        for (opcode, input, index, expected) in [
            (Element, &tuple, 2, integer(84)),
            (
                Setelement,
                &tuple,
                1,
                Value::Tuple(vec![integer(42), integer(7), integer(84)]),
            ),
            (VariantTest, &variant, 1, Value::Boolean(true)),
            (VariantElement, &variant, 0, integer(42)),
        ] {
            let index = integer(index);
            state.accumulator.top = index.clone();
            state.memory.insert(key.clone(), input.clone());
            let mut operands = if matches!(opcode, Element | Setelement) {
                vec![src.clone(), Stack, src.clone()]
            } else {
                vec![src.clone(), src.clone(), Stack]
            };
            let one = integer(1);
            let replacement = integer(7);
            // Entry includes the accumulator, a register and two operand
            // names. The whole record is read even if the field is small.
            let mut charged = vec![&index, &one, input, &one, &one, input, &expected];
            let (gas, cells) = if opcode == Setelement {
                operands.push(Imm(replacement.clone()));
                charged.extend([&replacement, &replacement]);
                (15, 984)
            } else {
                (10, 979)
            };
            let instruction = Instruction { opcode, operands };
            let limits = Limits::default();
            let left = charged
                .into_iter()
                .try_fold(limits, |limits, v| {
                    ae_vm_fate::value::check_limits(v, limits)
                })
                .unwrap();
            let exact = Limits {
                max_nodes: limits.max_nodes - left.max_nodes,
                max_bytes: limits.max_bytes - left.max_bytes,
                ..limits
            };
            state.meter.gas = gas.into();
            for low in [
                Limits {
                    max_nodes: exact.max_nodes - 1,
                    ..exact
                },
                Limits {
                    max_bytes: exact.max_bytes - 1,
                    ..exact
                },
            ] {
                assert!(matches!(
                    executor.step(&state, &instruction, low),
                    Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
                ));
            }
            let Outcome::Continue {
                state: next,
                remaining_limits,
                ..
            } = executor.step(&state, &instruction, exact).unwrap()
            else {
                panic!()
            };
            assert_eq!(
                (remaining_limits.max_nodes, remaining_limits.max_bytes),
                (0, 0)
            );
            assert_eq!(next.memory.get(&key), Some(&expected));
            assert_eq!(next.meter.gas, 0.into());
            assert_eq!(next.meter.created_cells, cells.into());
            assert_eq!(next.accumulator.top, Value::Void);
            assert_eq!(state.memory.get(&key), Some(input));
            assert_eq!(state.accumulator.top, index);
        }
    });
}

#[test]
fn switch_and_projection_failures_preserve_the_native_checkpoint_across_iris() {
    use ae_vm_fate::machine::Exception;
    each_profile(|executor, mut state| {
        let step = |state: &State<NoStore>, opcode, operands| {
            executor
                .step(state, &Instruction { opcode, operands }, Limits::default())
                .unwrap()
        };
        let dst = Operand::Variable(integer(1));
        let tuple = Imm(Value::Tuple(vec![integer(42)]));
        state.accumulator.top = integer(1);
        // ELEMENT reports the original stack. SETELEMENT reports the
        // state after reading both the index and the replacement.
        for op in [Element, Setelement] {
            let mut operands = vec![dst.clone(), Stack, tuple.clone()];
            if op == Setelement {
                operands.push(Stack);
            }
            state.accumulator.rest = [integer(7)].into();
            let Outcome::Abort {
                reason: Reason::ElementBounds(index),
                state: failed,
                ..
            } = step(&state, op, operands)
            else {
                panic!()
            };
            assert_eq!(index, integer(1));
            if op == Element {
                assert_eq!(failed.accumulator, state.accumulator);
                assert_eq!(failed.meter.created_cells, 980.into());
            } else {
                assert_eq!(failed.accumulator, Default::default());
                assert_eq!(failed.meter.created_cells, 978.into());
            }
        }
        state.accumulator = Default::default();
        let bad = Imm(Value::Variant {
            arities: vec![0.into(), 0.into()],
            tag: 2,
            values: vec![],
        });
        let result = step(
            &state,
            SwitchV2,
            vec![bad.clone(), Imm(integer(7)), Imm(integer(9))],
        );
        if state.meter.protocol == 4 {
            assert!(matches!(
                result,
                Outcome::Exception(Exception::Native("case_clause"))
            ));
        } else {
            assert!(matches!(
                result,
                Outcome::Abort {
                    reason: Reason::BadVariantTag(2),
                    ..
                }
            ));
        }
        let labels = Imm(Value::List(vec![integer(7), integer(9)]));
        assert!(matches!(
            step(&state, SwitchVn, vec![bad, labels.clone()]),
            Outcome::Exception(Exception::Native("function_clause"))
        ));
        let good = Imm(Value::Variant {
            arities: vec![0.into(), 1.into()],
            tag: 1,
            values: vec![integer(42)],
        });
        assert!(
            matches!(step(&state,SwitchVn,vec![good,labels]),Outcome::Continue{control:Control::Jump(v),..} if v==integer(9))
        );
    });
}

#[test]
fn int_to_bytes_reports_native_width_overflow_after_opcode_gas_and_vm_checks() {
    use ae_vm_fate::machine::{Error, Exception};
    use num_bigint::BigInt;

    each_profile(|executor, mut state| {
        let limits = Limits::default();
        let instruction = Instruction {
            opcode: IntToBytes,
            operands: vec![Operand::Variable(integer(0)), Stack, Stack],
        };
        state.accumulator.top = Value::Integer((-257).into());
        for width in [61, 64, 127] {
            let size: BigInt = BigInt::from(1) << width;
            for (size, expected) in [(size.clone(), "system_limit"), (-size, "badarg")] {
                state.accumulator.rest = [Value::Integer(size)].into();
                state.meter.gas = 9.into();
                assert!(matches!(
                    executor.step(&state, &instruction, limits).unwrap(),
                    Outcome::Abort {
                        reason: Reason::OutOfGas,
                        ..
                    }
                ));
                state.meter.gas = 10.into();
                let before = state.accumulator.clone();
                let result = executor.step(&state, &instruction, limits).unwrap();
                if executor.context.vm_version == Vm::Three {
                    assert!(matches!(
                        result,
                        Outcome::Exception(Exception::Native(reason)) if reason == expected
                    ));
                } else {
                    assert!(matches!(
                        result,
                        Outcome::Abort { reason: Reason::Unavailable("int_to_bytes"), state: aborted, .. }
                            if aborted.accumulator == before
                    ));
                }
                assert_eq!(state.accumulator, before);
            }
        }
        if executor.context.vm_version == Vm::Three {
            state.meter.gas = 100.into();
            state.accumulator.rest = [integer(64)].into();
            let before = state.accumulator.clone();
            let small = Limits {
                max_bytes: 48,
                ..limits
            };
            assert!(matches!(
                executor.step(&state, &instruction, small),
                Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
            ));
            assert_eq!(state.accumulator, before);
            let Outcome::Continue { state: out, .. } =
                executor.step(&state, &instruction, limits).unwrap()
            else {
                panic!()
            };
            assert_eq!(out.meter.gas, 81.into());
            assert_eq!(out.meter.created_cells, 987.into());
            let mut bytes = vec![255; 64];
            bytes[62] = 254;
            assert_eq!(
                out.memory
                    .get(&ae_vm_fate::machine::Register::Variable(integer(0))),
                Some(&Value::Bytes(bytes))
            );
        }
    });
}

#[test]
fn call_argument_budget_tracks_the_prefix_available_before_and_after_iris() {
    use ae_vm_fate::{
        code::{Code, Function},
        machine::program::{Entry, Outcome as Program},
        types::Type,
    };

    each_profile(|executor, mut machine| {
        machine.meter.gas = 10_000.into();
        for opcode in [Call, CallT] {
            let mut code = Code::default();
            let entry = Entry {
                function: Value::String(vec![1, 2, 3, 4]),
                arguments: vec![],
                call_value: 0.into(),
                allow_init: false,
            };
            let callee = vec![1, 2, 3, 5];
            let mut blocks = BTreeMap::from([(
                0,
                vec![Instruction {
                    opcode,
                    operands: vec![Imm(Value::String(callee.clone()))],
                }],
            )]);
            if opcode == Call {
                blocks.insert(
                    1,
                    vec![Instruction {
                        opcode: Return,
                        operands: vec![],
                    }],
                );
            }
            code.functions.insert(
                vec![1, 2, 3, 4],
                Function {
                    attributes: vec![],
                    arguments: vec![],
                    returns: Type::Any,
                    blocks,
                },
            );
            code.functions.insert(
                callee,
                Function {
                    attributes: vec![],
                    arguments: vec![Type::Integer; 64],
                    returns: Type::Any,
                    blocks: BTreeMap::from([(
                        0,
                        vec![Instruction {
                            opcode: Returnr,
                            operands: vec![Imm(integer(42))],
                        }],
                    )]),
                },
            );
            let Program::Continue { state, .. } = executor
                .start_program(&code, &machine, &entry, Limits::default())
                .unwrap()
            else {
                panic!()
            };
            let run = |max_nodes| {
                executor.run_program(
                    &code,
                    &state,
                    Limits {
                        max_nodes,
                        ..Limits::default()
                    },
                    3,
                )
            };
            assert!(matches!(
                run(1),
                Err(ae_vm_fate::machine::Error::Data(
                    ae_vm_fate::Error::ResourceLimit
                ))
            ));
            for budget in [64, 1024] {
                let result = run(budget).unwrap();
                if machine.meter.protocol < 5 {
                    let Program::Returned { state: out, .. } = result else {
                        panic!()
                    };
                    assert_eq!(out.machine.accumulator.top, integer(42));
                    assert_eq!(out.machine.meter.created_cells, 917.into());
                    assert_eq!(
                        out.machine.meter.gas,
                        if opcode == Call { 9969 } else { 9979 }.into()
                    );
                } else {
                    let Program::Abort {
                        reason: Reason::EmptyStack(64),
                        state: out,
                        ..
                    } = result
                    else {
                        panic!()
                    };
                    assert_eq!(out.machine.meter.gas, 0.into());
                    assert_eq!(out.machine.meter.created_cells, 980.into());
                    assert_eq!(out.machine.accumulator, state.machine.accumulator);
                }
            }
            assert_eq!(state.machine.meter, machine.meter);
        }
    });
}

#[test]
fn string_reversal_fits_the_native_gas_boundary_and_preserves_both_nfc_passes() {
    use ae_vm_fate::machine::{Error, Register};

    let instruction = Instruction {
        opcode: StrReverse,
        operands: vec![Operand::Variable(integer(1)); 2],
    };
    let key = Register::Variable(integer(1));
    each_profile(|executor, mut state| {
        let raw = executor.context.vm_version == Vm::One;
        for (input, expected, gas, cells) in [
            (
                b"Arbitrary text\r\n".repeat(8192),
                b"\n\rtxet yrartibrA".repeat(8192),
                278_645,
                17_365,
            ),
            (vec![], vec![], 101, 981),
            (
                b"e\xcc\x81B".to_vec(),
                if raw {
                    b"B\x81\xcce".to_vec()
                } else {
                    "Bé".as_bytes().to_vec()
                },
                101,
                981,
            ),
            (
                b"\xcc\x81e".to_vec(),
                if raw {
                    b"e\x81\xcc".to_vec()
                } else {
                    "é".as_bytes().to_vec()
                },
                101,
                981,
            ),
        ] {
            let input = Value::String(input);
            state.memory.insert(key.clone(), input.clone());
            state.meter.gas = gas.into();
            if !raw && gas > 101 {
                for low in [
                    Limits {
                        max_nodes: 131_072,
                        ..Limits::default()
                    },
                    Limits {
                        max_bytes: 131_071,
                        ..Limits::default()
                    },
                ] {
                    assert!(matches!(
                        executor.step(&state, &instruction, low),
                        Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
                    ));
                }
            }
            let Outcome::Continue { state: done, .. } = executor
                .step(&state, &instruction, Limits::default())
                .unwrap()
            else {
                panic!("expected string reversal")
            };
            assert_eq!(done.meter.gas, 0.into());
            assert_eq!(done.meter.created_cells, cells.into());
            assert_eq!(done.memory.get(&key), Some(&Value::String(expected)));
            state.meter.gas -= 1;
            assert!(matches!(
                executor.step(&state, &instruction, Limits::default()),
                Ok(Outcome::Abort {
                    reason: Reason::OutOfGas,
                    ..
                })
            ));
            assert_eq!(state.memory.get(&key), Some(&input));
        }
    });
}

#[test]
fn string_length_keeps_the_native_byte_and_normalized_cell_charges() {
    use ae_vm_fate::machine::{Error, Register};
    let instruction = Instruction {
        opcode: StrLength,
        operands: vec![Operand::Variable(integer(1)); 2],
    };
    let key = Register::Variable(integer(1));
    each_profile(|executor, mut state| {
        let raw = executor.context.vm_version == Vm::One;
        for (input, count, cost) in [
            (
                (0..=127u8).cycle().take(262_144).collect::<Vec<_>>(),
                262_144,
                67_371_018,
            ),
            (vec![], 0, 10),
            ((0..44).collect(), 44, 54),
            ((0..45).collect(), 45, 100),
            (b"e\xcc\x81B".to_vec(), 2, 12),
        ] {
            let (length, cells, gas) = if raw {
                (input.len() as u64, 980, 10)
            } else {
                (count, 980 + count, cost)
            };
            let input = Value::String(input);
            state.memory.insert(key.clone(), input.clone());
            state.meter.gas = gas.into();
            if !raw && count == 262_144 {
                let low = Limits {
                    max_nodes: 262_143,
                    ..Limits::default()
                };
                assert!(matches!(
                    executor.step(&state, &instruction, low),
                    Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
                ));
            }
            let Outcome::Continue { state: done, .. } = executor
                .step(&state, &instruction, Limits::default())
                .unwrap()
            else {
                panic!("expected string length")
            };
            assert_eq!(done.meter.gas, 0.into());
            assert_eq!(done.meter.created_cells, cells.into());
            assert_eq!(done.memory.get(&key), Some(&integer(length)));
            for budget in [gas - 1, 1_000_000]
                .into_iter()
                .filter(|budget| *budget < gas)
            {
                state.meter.gas = budget.into();
                let Outcome::Abort {
                    reason: Reason::OutOfGas,
                    state: stopped,
                    ..
                } = executor
                    .step(&state, &instruction, Limits::default())
                    .unwrap()
                else {
                    panic!("expected out of gas")
                };
                assert_eq!(stopped.meter.gas, 0.into());
                assert_eq!(stopped.memory.get(&key), Some(&input));
            }
            assert_eq!(state.memory.get(&key), Some(&input));
        }
    });
}

#[test]
fn integer_strings_follow_the_native_gas_boundary_for_large_decimal_inputs() {
    use ae_vm_fate::machine::{Error, Register};
    use num_bigint::BigInt;

    let ins = Instruction {
        opcode: IntToStr,
        operands: vec![Operand::Variable(integer(1)); 2],
    };
    let key = Register::Variable(integer(1));
    let power = BigInt::from(10).pow(10_000);
    let full: BigInt = (BigInt::from(1) << 32_768) - 1;
    let cases = [full, power]
        .into_iter()
        .chain([6143usize, 6144, 6145].map(|len| (BigInt::from(1) << (len * 8usize)) - 1))
        .flat_map(|n| [-&n, n])
        .collect::<Vec<_>>();
    each_profile(|executor, mut state| {
        for number in &cases {
            let input = Value::Integer(number.clone());
            let text = number.to_str_radix(10).into_bytes();
            let cells = text.len() / 8 + 1;
            let gas = 100 + cells * 3;
            state.memory.insert(key.clone(), input.clone());
            state.meter.gas = gas.into();
            for low in [
                Limits {
                    max_nodes: 100_000,
                    ..Limits::default()
                },
                Limits {
                    max_bytes: 12_000,
                    ..Limits::default()
                },
            ] {
                assert!(matches!(
                    executor.step(&state, &ins, low),
                    Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
                ));
            }
            let Outcome::Continue { state: done, .. } =
                executor.step(&state, &ins, Limits::default()).unwrap()
            else {
                panic!("expected decimal conversion")
            };
            assert_eq!(done.memory.get(&key), Some(&Value::String(text)));
            assert_eq!(done.meter.gas, 0.into());
            assert_eq!(done.meter.created_cells, (980 + cells).into());
            state.meter.gas -= 1;
            let Outcome::Abort {
                reason: Reason::OutOfGas,
                state: short,
                ..
            } = executor.step(&state, &ins, Limits::default()).unwrap()
            else {
                panic!("expected out of gas")
            };
            assert_eq!(short.meter.gas, 0.into());
            assert_eq!(short.memory.get(&key), Some(&input));
            assert_eq!(state.memory.get(&key), Some(&input));
        }
    });
}

#[test]
fn tuple_and_variant_underflow_consume_available_cells_before_reporting_the_failed_pop() {
    use ae_vm_fate::machine::Error;
    use ae_vm_fate::value::Value::Void;

    each_profile(|executor, mut state| {
        for (top, rest, popped) in [
            (Void, vec![], 0),
            (integer(7), vec![], 1),
            (integer(13), vec![integer(11), integer(7)], 3),
            (integer(13), vec![Void, integer(7)], 3),
            (integer(13), vec![integer(7), Void], 2),
            (Void, vec![integer(7), Void], 2),
        ] {
            state.accumulator.top = top;
            state.accumulator.rest = rest.into_iter().collect();
            let before = state.accumulator.clone();
            for (opcode, operands, extra) in [
                (Tuple, vec![Stack, Imm(integer(128))], 2),
                (
                    Variant,
                    vec![
                        Stack,
                        Imm(Value::List(vec![integer(128)])),
                        Imm(integer(0)),
                        Imm(integer(128)),
                    ],
                    6,
                ),
            ] {
                let instruction = Instruction { opcode, operands };
                for max_nodes in [32, 1024] {
                    let result = executor.step(
                        &state,
                        &instruction,
                        Limits {
                            max_nodes,
                            ..Limits::default()
                        },
                    );
                    if state.meter.protocol >= 5 {
                        let Outcome::Abort {
                            state: out,
                            reason: Reason::EmptyStack(1),
                            ..
                        } = result.unwrap()
                        else {
                            panic!()
                        };
                        assert_eq!(out.accumulator, Default::default());
                        assert_eq!(out.meter.created_cells, (980 - popped).into());
                        assert_eq!(out.meter.gas, 0.into());
                    } else if max_nodes < 128 {
                        assert!(matches!(
                            result,
                            Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
                        ));
                    } else {
                        let Outcome::Continue { state: out, .. } = result.unwrap() else {
                            panic!()
                        };
                        let mut items: Vec<_> = std::iter::once(&before.top)
                            .chain(before.rest.iter())
                            .cloned()
                            .collect();
                        items.resize(128, Void);
                        items.reverse();
                        let expected = if opcode == Tuple {
                            Value::Tuple(items)
                        } else {
                            Value::Variant {
                                arities: vec![128.into()],
                                tag: 0,
                                values: items,
                            }
                        };
                        assert_eq!(out.accumulator.top, expected);
                        assert!(out.accumulator.rest.is_empty());
                        assert_eq!(out.meter.created_cells, (981 + extra).into());
                        assert_eq!(out.meter.gas, (1_000_000 - 10 - 128 - extra - 1).into());
                    }
                    assert_eq!(state.accumulator, before);
                    assert_eq!(state.meter.created_cells, 980.into());
                }
            }
        }
    });
}

#[test]
fn string_reversal_observes_the_little_endian_match_limit_only_in_vm1() {
    use ae_vm_fate::machine::{Exception, Register};

    let key = Register::Variable(integer(1));
    let instruction = Instruction {
        opcode: StrReverse,
        operands: vec![Operand::Variable(integer(1)); 2],
    };
    each_profile(|executor, mut state| {
        // OTP 26 on a 64-bit target can match at most 65,535 significant words.
        let mut exact = vec![b'a'; 65_535 * 8];
        *exact.last_mut().unwrap() = b'b';
        for (suffix, overflow, gas, cells) in [
            (&b""[..], false, 4_259_940, 66_516),
            (&b"c"[..], true, 4_259_940, 66_516),
            (&b"\0"[..], false, 4_259_940, 66_516),
            (&b"\0\x01\0"[..], true, 4_259_940, 66_516),
            (&[0; 8][..], false, 4_260_005, 66_517),
        ] {
            let mut bytes = exact.clone();
            bytes.extend_from_slice(suffix);
            let input = Value::String(bytes.clone());
            state.memory.insert(key.clone(), input.clone());
            let mut run = |gas: u64| {
                state.meter.gas = gas.into();
                executor
                    .step(&state, &instruction, Limits::default())
                    .unwrap()
            };
            assert!(matches!(
                run(99),
                Outcome::Abort {
                    reason: Reason::OutOfGas,
                    ..
                }
            ));
            if overflow && executor.context.vm_version == Vm::One {
                for budget in [100, gas] {
                    assert!(matches!(
                        run(budget),
                        Outcome::Exception(Exception::Native("badmatch"))
                    ));
                }
            } else {
                assert!(matches!(
                    run(gas - 1),
                    Outcome::Abort {
                        reason: Reason::OutOfGas,
                        ..
                    }
                ));
                let Outcome::Continue { state: done, .. } = run(gas) else {
                    panic!("expected reversal")
                };
                bytes.reverse();
                assert_eq!(done.memory.get(&key), Some(&Value::String(bytes)));
                assert_eq!(done.meter.gas, 0.into());
                assert_eq!(done.meter.created_cells, cells.into());
            }
            assert_eq!(state.memory.get(&key), Some(&input));
        }
    });
}

#[test]
fn multilingual_reversal_preserves_both_nfc_passes_in_the_default_budget() {
    use ae_vm_fate::machine::{Error, Register};

    let instruction = Instruction {
        opcode: StrReverse,
        operands: vec![Operand::Variable(integer(1)); 2],
    };
    let key = Register::Variable(integer(1));
    let middle = "x".repeat(131_072);
    // The final e + acute composes before reversal. The leading acute +
    // e can only compose after reversal, when the e becomes its base.
    let input = format!("\u{301}e{middle}e\u{301}東京가").into_bytes();
    let expected = format!("가京東é{middle}é").into_bytes();
    each_profile(|executor, mut state| {
        let raw = executor.context.vm_version == Vm::One;
        state
            .memory
            .insert(key.clone(), Value::String(input.clone()));
        state.meter.gas = 278_662.into();
        if !raw {
            let low = Limits {
                max_nodes: 500_000,
                ..Limits::default()
            };
            assert!(matches!(
                executor.step(&state, &instruction, low),
                Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
            ));
        }
        let Outcome::Continue { state: done, .. } = executor
            .step(&state, &instruction, Limits::default())
            .unwrap()
        else {
            panic!("expected reversal")
        };
        let output = if raw {
            input.iter().rev().copied().collect()
        } else {
            expected.clone()
        };
        assert_eq!(done.memory.get(&key), Some(&Value::String(output)));
        assert_eq!(done.meter.gas, 0.into());
        assert_eq!(done.meter.created_cells, 17_366.into());
        state.meter.gas -= 1;
        assert!(matches!(
            executor
                .step(&state, &instruction, Limits::default())
                .unwrap(),
            Outcome::Abort {
                reason: Reason::OutOfGas,
                ..
            }
        ));
        assert_eq!(state.memory.get(&key), Some(&Value::String(input.clone())));
    });
}

#[test]
fn nested_record_comparisons_count_each_field_depth_once() {
    use ae_vm_fate::machine::{Error, Register};

    // OTP 26 compares the two strings lexically in Lima and by size from
    // Iris on. Each record adds a tuple, a list and a variant on this path.
    let nested = |s: &[u8]| (0..43).fold(Value::String(s.to_vec()), |v, _| record(v));
    let left = nested(b"z");
    let right = nested(b"aa");
    each_profile(|executor, mut initial| {
        let iris = initial.meter.protocol >= 5;
        let gas = if iris { 700 } else { 10 };
        let dst = Register::Variable(integer(1));
        for (opcode, expected) in [
            (Lt, iris),
            (Gt, !iris),
            (Elt, iris),
            (Egt, !iris),
            (Eq, false),
            (Neq, true),
        ] {
            let ins = Instruction {
                opcode,
                operands: vec![
                    Operand::Variable(integer(1)),
                    Imm(left.clone()),
                    Imm(right.clone()),
                ],
            };
            let limits = Limits {
                max_depth: if iris { 129 } else { 256 },
                ..Limits::default()
            };
            initial.meter.gas = gas.into();
            assert!(matches!(
                executor.step(
                    &initial,
                    &ins,
                    Limits {
                        max_depth: 128,
                        ..limits
                    }
                ),
                Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
            ));
            let Outcome::Continue {
                state,
                control: Control::Next,
                remaining_limits,
            } = executor.step(&initial, &ins, limits).unwrap()
            else {
                panic!("expected comparison")
            };
            assert_eq!(state.memory.get(&dst), Some(&Value::Boolean(expected)));
            assert_eq!(state.meter.gas, 0.into());
            assert_eq!(state.meter.created_cells, 980.into());
            let low = Limits {
                max_nodes: limits.max_nodes - remaining_limits.max_nodes - 1,
                ..limits
            };
            assert!(matches!(
                executor.step(&initial, &ins, low),
                Err(Error::Data(ae_vm_fate::Error::ResourceLimit))
            ));
            initial.meter.gas = (gas - 1).into();
            assert!(matches!(
                executor.step(&initial, &ins, limits),
                Ok(Outcome::Abort {
                    reason: Reason::OutOfGas,
                    state,
                    ..
                }) if state.memory.get(&dst).is_none()
            ));
        }
    });
}
