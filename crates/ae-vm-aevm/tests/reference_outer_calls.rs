use ae_vm_aevm::{
    execution::{Budget, CallCreate, Failure, Limits, State, Stop},
    gas::FloatProfile,
    maps::Store,
    opcode::Version,
    outer_call::{self, Fault, Host, Request, Response},
    runtime::{self, Outcome, StoreHost},
    runtime_heap::TypeRef,
    store::OrderProfile,
    word::Word,
};
use num_bigint::BigInt;
use serde_json::Value as J;
use std::{
    cell::{Cell, RefCell},
    sync::LazyLock,
};
mod outer_chain;
mod outer_oracle;
mod support;
use support::*;
static DATA: LazyLock<J> =
    LazyLock::new(|| fixture(include_str!("fixtures/erlang_outer_calls.json")));
static EXECUTION: LazyLock<J> =
    LazyLock::new(|| fixture(include_str!("fixtures/erlang_outer_call_execution.json")));
static INVOCATIONS: LazyLock<J> =
    LazyLock::new(|| fixture(include_str!("fixtures/erlang_outer_call_invocations.json")));
static CRYPTO: LazyLock<J> =
    LazyLock::new(|| fixture(include_str!("fixtures/erlang_crypto_auth.json")));
#[test]
fn original_outer_crypto_auth_calls_preserve_gas_imports_and_native_cases() {
    let rows = CRYPTO["outer"].as_array().unwrap();
    assert_eq!(rows.len(), 2800);
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let host = Source {
            mode: "crypto_auth",
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        check(
            row,
            outer_call::evaluate(&s, &chain, &host, Limits::default()),
        );
        assert_eq!(
            logical(list(host.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
    }
}
#[test]
fn outer_crypto_auth_budget_and_balance_failures_leave_inputs_retryable() {
    let mut count = 0;
    for row in CRYPTO["outer"].as_array().unwrap().iter().filter(|r| {
        r["vm"] == 6
            && field(&r["before"], "gas") == &int(5000)
            && field(&r["before"], "stack")[1][0] == int(1300)
            && field(&r["before"], "auth_tx_hash") == &binary(word(7))
            && r["result"]["kind"] == "ok"
            && r["result"]["value"][1][0] == atom("ok")
    }) {
        count += 1;
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let host = Source {
            mode: "crypto_auth",
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let expected = outer_call::evaluate(&s, &chain, &host, Limits::default());
        check(row, expected.clone());
        for dim in 0..4 {
            let mut stopped = false;
            let mut reached = false;
            for n in [0, 1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 1_000_000] {
                let mut limits = Limits::default();
                match dim {
                    0 => limits.max_work = n,
                    1 => limits.max_bytes = n,
                    2 => limits.max_depth = n,
                    _ => limits.max_memory_words = n,
                }
                match outer_call::evaluate(&s, &chain, &host, limits) {
                    Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit))) => {
                        stopped = true
                    }
                    actual => {
                        assert_eq!(actual, expected);
                        reached = true;
                        break;
                    }
                }
            }
            assert!(stopped && reached);
        }
        host.fail.set(Some("balance"));
        assert_eq!(
            outer_call::evaluate(&s, &chain, &host, Limits::default()),
            Err(Fault::Runtime(runtime::Fault::Host("balance")))
        );
        host.fail.set(None);
        assert_eq!(
            outer_call::evaluate(&s, &chain, &host, Limits::default()),
            expected
        );
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert_eq!(count, 10);
}
fn optional<'a>(v: &'a J, key: &str) -> Option<&'a J> {
    v[1].as_array()
        .unwrap()
        .iter()
        .find(|p| p[0] == atom(key))
        .map(|p| &p[1])
}
fn vm_id(v: Version) -> u32 {
    match v {
        Version::Sophia1 => 1,
        Version::Solidity1 => 2,
        Version::Sophia2 => 3,
        Version::Sophia3 => 4,
        Version::Sophia4 => 6,
    }
}
fn state(row: &J, snap: &J) -> State {
    let mode = row["mode"].as_str().unwrap_or("normal");
    let mut s = State::new(
        Version::from_id(row["vm"].as_u64().unwrap() as u32).unwrap(),
        vec![row["opcode"].as_u64().unwrap_or(0) as u8, 0],
        uint(field(snap, "gas")),
        FloatProfile::Otp26Word64,
    );
    s.context.caller = 2.into();
    s.context.origin = 3.into();
    s.context.value = if mode.starts_with("local_") {
        0.into()
    } else {
        1.into()
    };
    s.no_recursion = mode == "no_recursion";
    s.call_stack = vec![
        9.into();
        match mode {
            "depth1023" => 1023,
            "depth1024" => 1024,
            _ => 0,
        }
    ];
    if mode == "auth" {
        s.auth_tx_hash = Some(Word::from(7).0.to_vec());
    }
    if let Some(code) = optional(snap, "code") {
        s.code = bytes(code);
    }
    if let Some(protocol) = optional(snap, "protocol_version") {
        s.protocol = uint(protocol).try_into().unwrap();
    }
    if let Some(data) = optional(snap, "data") {
        s.data = bytes(data);
    }
    if let Some(t) = optional(snap, "out_type") {
        s.out_type = Some(ty(t));
    }
    for (key, value) in [
        ("address", &mut s.context.address),
        ("caller", &mut s.context.caller),
        ("origin", &mut s.context.origin),
        ("value", &mut s.context.value),
    ] {
        if let Some(n) = optional(snap, key) {
            *value = number(n);
        }
    }
    if let Some(stack) = optional(snap, "call_stack") {
        s.call_stack = stack[1].as_array().unwrap().iter().map(number).collect();
    }
    if let Some(flag) = optional(snap, "no_recursion") {
        s.no_recursion = *flag == atom("true");
    }
    if let Some(hash) = optional(snap, "auth_tx_hash") {
        s.auth_tx_hash = (*hash != atom("undefined")).then(|| bytes(hash));
    }
    if let Some(storage) = optional(snap, "storage").filter(|v| v[0] == "map") {
        s.map_store = store(storage);
    }
    let mem = field(snap, "memory");
    for p in mem[1].as_array().unwrap() {
        if p[0][0] == "integer" {
            s.memory
                .store(&uint(&p[0]), Word::from_unsigned(&uint(&p[1])));
        }
    }
    let size = uint(field(mem, "mem_size"));
    if size != 0u8.into() {
        s.memory.load(&(size * 32u8 - 32u8));
    }
    if let Some(abi) = optional(snap, "abi_version") {
        s.abi_version = uint(abi).try_into().unwrap();
    }
    s.cp = uint(field(snap, "cp")).try_into().unwrap();
    s.stack = field(snap, "stack")[1]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| Word::from_unsigned(&uint(n)))
        .collect();
    s.maps = maps(field(snap, "maps"));
    s.output = bytes(field(snap, "out"));
    s.return_data = bytes(field(snap, "return_data"));
    if let Some(j) = optional(snap, "jumpdests") {
        s.jump_destinations = j[1]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| uint(&p[0]).try_into().unwrap())
            .collect();
    }
    s.call_creates = field(snap, "callcreates")[1]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| CallCreate {
            data: bytes(field(c, "data")),
            destination: number(field(c, "destination")),
            gas_limit: uint(field(c, "gasLimit")),
            value: number(field(c, "value")),
        })
        .collect();
    s
}
struct Source<'a> {
    mode: &'a str,
    events: RefCell<Vec<J>>,
    fail: Cell<Option<&'static str>>,
}
impl Source<'_> {
    fn event(&self, j: J) {
        self.events.borrow_mut().push(j);
    }
    fn check(&self, name: &'static str) -> Result<(), &'static str> {
        if self.fail.get() == Some(name) {
            Err(name)
        } else {
            Ok(())
        }
    }
}
impl StoreHost for Source<'_> {
    type Chain = J;
    type Error = &'static str;
    fn set_store(&self, store: Store, chain: &J) -> Result<J, runtime::Fault<Self::Error>> {
        self.check("set_store").map_err(runtime::Fault::Host)?;
        let contents = map(store
            .into_iter()
            .map(|(k, v)| (binary(k), binary(v)))
            .collect());
        self.event(tuple(vec![atom("set_store"), contents.clone()]));
        Ok(put(chain, "store", contents))
    }
}
impl Host for Source<'_> {
    fn function_types(
        &self,
        target: Word,
        version: ae_vm_aevm::calls::ContractVersion,
        function: Word,
        _: &J,
        _budget: &mut ae_vm_aevm::execution::Budget,
    ) -> ae_vm_aevm::calls::FunctionTypes<Self::Error> {
        self.event(tuple(vec![
            atom("types"),
            binary(target.0),
            map(vec![
                (atom("vm"), int(vm_id(version.vm))),
                (atom("abi"), int(version.abi)),
            ]),
            binary(function.0),
        ]));
        self.check("types").map_err(runtime::Fault::Host)?;
        Ok((self.mode != "missing_function")
            .then(|| (ty(&atom("word")), ty(&atom("word"))))
            .ok_or(ae_vm_aevm::calls::TypeError::UnknownFunction))
    }
    fn balance(&self, address: Word, chain: &J) -> Result<BigInt, Self::Error> {
        self.event(tuple(vec![atom("balance"), binary(address.0)]));
        self.check("balance")?;
        Ok(number(field(chain, "balance")))
    }
    fn call(
        &self,
        request: Request<'_>,
        chain: &J,
        budget: &mut Budget,
    ) -> Result<(Response, J), Fault<Self::Error, J>> {
        self.event(tuple(vec![
            atom("call"),
            binary(request.target.0),
            int(request.gas),
            int(request.value),
            binary(request.data),
            list(request.call_stack.iter().map(int).collect()),
            binary(request.origin.0),
        ]));
        self.check("call")
            .map_err(|e| Fault::Runtime(runtime::Fault::Host(e)))?;
        if let Some(count) = optional(chain, "calls") {
            let count = uint(count);
            let next = put(chain, "calls", int(&count + 1u8));
            if self.mode == "nested" {
                return self.child(request, &next, budget);
            }
            let gas = BigInt::from(request.gas.clone());
            let response = match (self.mode, count == 1u8.into()) {
                ("sequence_fail", true) => Response::Exception {
                    reason: "out_of_gas".into(),
                    gas_spent: gas,
                },
                ("sequence_revert", true) => Response::Revert {
                    data: b"later".to_vec(),
                    gas_spent: gas.min(5.into()),
                },
                ("sequence_overspent", true) => Response::Complete {
                    data: word(42).to_vec(),
                    gas_spent: gas + 1,
                },
                _ => Response::Complete {
                    data: if self.mode == "sequence" {
                        Word::from_unsigned(&(count + 1u8)).0.to_vec()
                    } else {
                        word(42).to_vec()
                    },
                    gas_spent: 0.into(),
                },
            };
            return Ok((response, next));
        }
        let gas = BigInt::from(request.gas.clone());
        let spent = match self.mode {
            "spent_all" | "exception_all" => gas.clone(),
            "overspent" => &gas + 1,
            "spent_partial" | "exception_partial" | "unlimited_exception_partial" | "revert" => {
                gas.min(5.into())
            }
            _ => 0.into(),
        };
        let response = match self.mode {
            "exception_all" | "exception_partial" | "unlimited_exception_partial" => {
                Response::Exception {
                    reason: "out_of_gas".into(),
                    gas_spent: spent,
                }
            }
            "revert" => Response::Revert {
                data: b"reverted".to_vec(),
                gas_spent: spent,
            },
            _ => Response::Complete {
                data: word(42).to_vec(),
                gas_spent: spent,
            },
        };
        Ok((response, put(chain, "called", atom("true"))))
    }
}
fn put(chain: &J, key: &str, value: J) -> J {
    let mut next = chain.clone();
    let pairs = next[1].as_array_mut().unwrap();
    pairs.retain(|p| p[0] != atom(key));
    pairs.push(serde_json::json!([atom(key), value]));
    logical(next)
}
fn failure_name(reason: Failure) -> String {
    match reason {
        Failure::OutOfGas => "out_of_gas".into(),
        Failure::PopEmpty => "error_pop_empty_stack".into(),
        Failure::Call(name) => name,
        other => panic!("unexpected child failure {other:?}"),
    }
}
impl Source<'_> {
    fn child(
        &self,
        request: Request<'_>,
        chain: &J,
        budget: &mut Budget,
    ) -> Result<(Response, J), Fault<&'static str, J>> {
        let depth: usize = uint(field(chain, "depth")).try_into().unwrap();
        let version = Version::from_id(uint(field(chain, "vm")).try_into().unwrap()).unwrap();
        let address = request.target.unsigned();
        let code = if request.call_stack.len() < depth {
            let next: u8 = (&address + 1u8).try_into().unwrap();
            vec![
                80, 96, 0, 96, 0, 96, 0, 96, 32, 96, 0, 96, next, 90, 241, 96, 0, 243,
            ]
        } else {
            match field(chain, "leaf")[1].as_str().unwrap() {
                "return" => vec![80, 96, 42, 96, 0, 243],
                "revert" => vec![80, 96, 128, 96, 0, 253],
                "error" => vec![80, 80],
                other => panic!("{other}"),
            }
        };
        let mut s = State::new(
            version,
            code,
            request.gas.clone(),
            FloatProfile::Otp26Word64,
        );
        s.context.address = address.into();
        s.context.caller = request.call_stack[0].clone();
        s.context.origin = request.origin.unsigned().into();
        s.context.value = request.value.clone();
        s.data = request.data.to_vec();
        s.call_stack = request.call_stack.to_vec();
        s.out_type = Some(ty(&atom("word")));
        let input_type = ty(&tuple(vec![
            atom("tuple"),
            list(vec![atom("word"), atom("word")]),
        ]));
        let gas = BigInt::from(request.gas.clone());
        Ok(
            match outer_call::invoke_budgeted(
                &s,
                Some(&input_type),
                chain,
                self,
                OrderProfile::Otp26Word64Crc32c,
                budget,
            )? {
                Outcome::Complete { state, chain } => (
                    Response::Complete {
                        data: state.output,
                        gas_spent: gas - BigInt::from(state.gas),
                    },
                    chain,
                ),
                Outcome::Error { reason, gas: left } => (
                    Response::Exception {
                        reason: failure_name(reason),
                        gas_spent: gas - BigInt::from(left),
                    },
                    chain.clone(),
                ),
                Outcome::Revert { output, gas: left } => (
                    Response::Revert {
                        data: output,
                        gas_spent: gas - BigInt::from(left),
                    },
                    chain.clone(),
                ),
            },
        )
    }
}
fn check(row: &J, actual: Result<Outcome<J>, Fault<&'static str, J>>) {
    let r = &row["result"];
    if r["kind"] == "native" {
        if r["reason"] == atom("out_of_gas") {
            assert_eq!(
                actual,
                Err(Fault::Runtime(runtime::Fault::Native(
                    runtime::Native::OutOfGas
                )))
            );
            return;
        }
        let reason = &r["reason"][1];
        if reason[0] == atom("badarg") {
            assert_eq!(
                actual,
                Err(Fault::Runtime(runtime::Fault::Native(
                    runtime::Native::BadStackPeek {
                        index: uint(&reason[1]).try_into().unwrap(),
                        stack: reason[2][1]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|n| Word::from_unsigned(&uint(n)))
                            .collect(),
                    }
                )))
            );
            return;
        }
        assert_eq!(reason[0], atom("case_clause"));
        if reason[1][0] == "integer" {
            assert_eq!(
                actual,
                Err(Fault::VersionCase(
                    Version::from_id(uint(&reason[1]).try_into().unwrap()).unwrap()
                ))
            );
            return;
        }
        let v = &reason[1][1];
        assert_eq!(v[0], atom("ok"));
        assert_eq!(
            actual,
            Err(Fault::ResponseCase {
                response: Response::Complete {
                    data: bytes(&v[1]),
                    gas_spent: number(&v[2])
                },
                state: Box::new(state(row, &v[3])),
                chain: Box::new(logical(field(&v[3], "chain_state").clone()))
            }),
            "{row}"
        );
        return;
    }
    let v = &r["value"][1];
    let expected = match v[0][1].as_str().unwrap() {
        "ok" => Outcome::Complete {
            state: Box::new(state(row, &v[1])),
            chain: logical(field(&v[1], "chain_state").clone()),
        },
        "error" => {
            let Ok(Outcome::Error { reason, gas }) = actual else {
                panic!("{actual:?}: {row}")
            };
            let reason = match reason {
                Failure::IllegalInstruction(op) => {
                    tuple(vec![atom("illegal_instruction"), int(op)])
                }
                other => atom(&failure_name(other)),
            };
            assert_eq!(reason, v[1], "{row}");
            assert_eq!(gas, uint(&v[2]), "{row}");
            return;
        }
        "revert" => Outcome::Revert {
            output: bytes(&v[1]),
            gas: uint(&v[2]),
        },
        x => panic!("{x}"),
    };
    assert_eq!(actual, Ok(expected), "{row}");
}
#[test]
fn original_outer_invocations_finalize_only_after_successful_execution() {
    let rows = INVOCATIONS["runs"].as_array().unwrap();
    assert_eq!(rows.len(), 225);
    let mut staged_then_failed = 0;
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let host = Source {
            mode: row["mode"].as_str().unwrap(),
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let input = ty(&row["type"]);
        assert_eq!(
            runtime::initialize(&s, Some(&input), Limits::default()).unwrap(),
            state(row, &row["ready"])
        );
        let actual = outer_call::invoke(
            &s,
            Some(&input),
            &chain,
            &host,
            OrderProfile::Otp26Word64Crc32c,
            Limits::default(),
        );
        if !matches!(actual, Ok(Outcome::Complete { .. }))
            && host
                .events
                .borrow()
                .iter()
                .any(|e| e[0] == "tuple" && e[1][0] == atom("set_store"))
        {
            staged_then_failed += 1;
        }
        check(row, actual);
        assert_eq!(
            logical(list(host.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert_eq!(staged_then_failed, 24);
}
#[test]
fn nested_calls_share_operational_budgets_and_unwind_on_failure() {
    let row = EXECUTION["nested"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            let chain = field(&r["before"], "chain_state");
            r["vm"] == 6
                && field(chain, "depth") == &int(3)
                && field(chain, "leaf") == &atom("return")
                && field(&r["before"], "gas") == &int(20000)
        })
        .unwrap();
    let s = state(row, &row["before"]);
    let before = s.clone();
    let chain = logical(field(&row["before"], "chain_state").clone());
    let original = chain.clone();
    let host = Source {
        mode: "nested",
        events: RefCell::new(vec![]),
        fail: Cell::new(None),
    };
    let expected = outer_call::evaluate(&s, &chain, &host, Limits::default());
    check(row, expected.clone());
    let mut stopped_after_child_entry = false;
    for dim in 0..4 {
        let mut stopped = false;
        let mut reached = false;
        for n in [
            0, 1, 2, 3, 4, 8, 16, 64, 256, 1024, 4096, 16384, 65536, 1_000_000,
        ] {
            let mut limits = Limits::default();
            match dim {
                0 => limits.max_work = n,
                1 => limits.max_bytes = n,
                2 => limits.max_depth = n,
                _ => limits.max_memory_words = n,
            }
            host.events.borrow_mut().clear();
            match outer_call::evaluate(&s, &chain, &host, limits) {
                Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit))) => {
                    stopped = true;
                    stopped_after_child_entry |= host
                        .events
                        .borrow()
                        .iter()
                        .filter(|e| e[0] == "tuple" && e[1][0] == atom("call"))
                        .count()
                        >= 2;
                }
                actual => {
                    assert_eq!(actual, expected);
                    reached = true;
                    break;
                }
            }
        }
        assert!(stopped && reached);
    }
    assert!(stopped_after_child_entry);
    assert_eq!(s, before);
    assert_eq!(chain, original);
    let limits = Limits {
        max_depth: 3,
        ..Limits::default()
    };
    let mut budget = Budget::new(limits);
    let invocation = INVOCATIONS["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["vm"] == 6 && r["mode"] == "normal" && field(&r["before"], "gas") == &int(20000)
        })
        .unwrap();
    let s = state(invocation, &invocation["before"]);
    let input = ty(&invocation["type"]);
    host.fail.set(Some("call"));
    assert_eq!(
        outer_call::invoke_budgeted(
            &s,
            Some(&input),
            &chain,
            &host,
            OrderProfile::Otp26Word64Crc32c,
            &mut budget
        ),
        Err(Fault::Runtime(runtime::Fault::Host("call")))
    );
    host.fail.set(None);
    let shallow = State::new(s.version, vec![0], 100u8.into(), s.float_profile);
    let shallow_type = ty(&tuple(vec![atom("tuple"), list(vec![])]));
    let mut shallow = shallow;
    shallow.out_type = Some(ty(&atom("word")));
    shallow.data = word(0).to_vec();
    assert!(matches!(
        outer_call::invoke_budgeted(
            &shallow,
            Some(&shallow_type),
            &chain,
            &host,
            OrderProfile::Otp26Word64Crc32c,
            &mut budget
        ),
        Ok(Outcome::Complete { .. })
    ));
}
#[test]
fn full_call_invocations_preserve_inputs_through_host_and_budget_failures() {
    let mut checked = 0;
    for row in INVOCATIONS["runs"].as_array().unwrap().iter().filter(|r| {
        r["vm"] == 6
            && ["normal", "nested"].iter().any(|m| r["mode"] == *m)
            && field(&r["before"], "gas") == &int(20000)
            && field(&r["before"], "protocol_version") == &int(4)
    }) {
        checked += 1;
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let input = ty(&row["type"]);
        let host = Source {
            mode: row["mode"].as_str().unwrap(),
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let run = |limits| {
            outer_call::invoke(
                &s,
                Some(&input),
                &chain,
                &host,
                OrderProfile::Otp26Word64Crc32c,
                limits,
            )
        };
        let expected = run(Limits::default());
        check(row, expected.clone());
        for stage in ["types", "balance", "call", "set_store"] {
            host.fail.set(Some(stage));
            assert_eq!(
                run(Limits::default()),
                Err(Fault::Runtime(runtime::Fault::Host(stage)))
            );
            host.fail.set(None);
            assert_eq!(run(Limits::default()), expected);
        }
        for dim in 0..4 {
            let mut stopped = false;
            let mut reached = false;
            for n in [0, 1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 1_000_000] {
                let mut limits = Limits::default();
                match dim {
                    0 => limits.max_work = n,
                    1 => limits.max_bytes = n,
                    2 => limits.max_depth = n,
                    _ => limits.max_memory_words = n,
                }
                match run(limits) {
                    Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit))) => {
                        stopped = true
                    }
                    actual => {
                        assert_eq!(actual, expected);
                        reached = true;
                        break;
                    }
                }
            }
            assert!(stopped && reached);
        }
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert_eq!(checked, 2);
}
#[test]
fn original_call_edges_sequences_contexts_and_nested_vms_match() {
    for (group, count, expected_events) in [
        ("edges", 810, 102),
        ("sequences", 100, 432),
        ("contexts", 45, 47),
        ("nested", 216, 768),
    ] {
        let rows = EXECUTION[group].as_array().unwrap();
        assert_eq!(rows.len(), count);
        let mut events = 0;
        for row in rows {
            let s = state(row, &row["before"]);
            let before = s.clone();
            let chain = logical(field(&row["before"], "chain_state").clone());
            let original = chain.clone();
            let host = Source {
                mode: row["mode"].as_str().unwrap(),
                events: RefCell::new(vec![]),
                fail: Cell::new(None),
            };
            check(
                row,
                outer_call::evaluate(&s, &chain, &host, Limits::default()),
            );
            assert_eq!(
                logical(list(host.events.borrow().clone())),
                logical(row["host_calls"].clone()),
                "{group}: {row}"
            );
            events += host.events.borrow().len();
            assert_eq!(s, before);
            assert_eq!(chain, original);
        }
        assert_eq!(events, expected_events);
    }
}
#[test]
fn original_outer_call_control_gas_state_and_host_order_match() {
    let rows = DATA["runs"].as_array().unwrap();
    assert_eq!(rows.len(), 1696);
    let mut events = 0;
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let host = Source {
            mode: row["mode"].as_str().unwrap(),
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        check(
            row,
            outer_call::evaluate(&s, &chain, &host, Limits::default()),
        );
        assert_eq!(
            logical(list(host.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        events += host.events.borrow().len();
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert_eq!(events, 1950);
}
#[test]
fn repeated_balance_reads_charge_the_input_frame_once() {
    let mut s = State::new(
        Version::Solidity1,
        vec![0x31; 12],
        10_000u32.into(),
        FloatProfile::Otp26Word64,
    );
    s.code.push(0);
    s.stack.push(Word::from(1));
    s.data = vec![0xab; 128 * 1024];
    let before = s.clone();
    let chain = map(vec![(atom("balance"), int(7))]);
    let host = Source {
        mode: "normal",
        events: RefCell::new(vec![]),
        fail: Cell::new(None),
    };
    let run = |max_bytes| {
        outer_call::evaluate(
            &s,
            &chain,
            &host,
            Limits {
                max_bytes,
                ..Limits::default()
            },
        )
    };
    assert_eq!(
        run(127 * 1024),
        Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit)))
    );
    assert!(host.events.borrow().is_empty());
    assert_eq!(s, before);

    // The input fits once. Each BALANCE replaces the previous stack word.
    let Outcome::Complete {
        state,
        chain: after,
    } = run(160 * 1024).unwrap()
    else {
        panic!("expected a completed BALANCE sequence");
    };
    assert_eq!(host.events.borrow().len(), 12);
    assert_eq!(state.gas, 5_200u32.into());
    assert_eq!(state.stack, [Word::from(7)]);
    assert_eq!(state.data, s.data);
    assert_eq!(after, chain);
    assert_eq!(s, before);
}

#[test]
fn no_recursion_charges_work_for_shifting_previous_calls() {
    let mut s = State::new(
        Version::Solidity1,
        vec![],
        100_000u32.into(),
        FloatProfile::Otp26Word64,
    );
    s.no_recursion = true;
    for target in 1u64..=64 {
        // CALL with no value or memory ranges, then POP its success flag.
        s.code.extend([0xf1, 0x50]);
        s.stack.extend([50, target, 0, 0, 0, 0, 0].map(Word::from));
    }
    let before = s.clone();
    let chain = map(vec![(atom("balance"), int(7))]);
    let host = Source {
        mode: "normal",
        events: RefCell::new(vec![]),
        fail: Cell::new(None),
    };
    let run = |max_work| {
        outer_call::evaluate(
            &s,
            &chain,
            &host,
            Limits {
                max_work,
                ..Limits::default()
            },
        )
    };
    // The input and opcodes fit, but prepending 64 records shifts 2,016 entries.
    assert_eq!(
        run(1024),
        Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit)))
    );
    assert!((2..64).contains(&host.events.borrow().len()));
    assert_eq!(s, before);
    host.events.borrow_mut().clear();
    let Outcome::Complete {
        state,
        chain: after,
    } = run(4096).unwrap()
    else {
        panic!("expected all calls to be recorded");
    };
    assert_eq!(host.events.borrow().len(), 64);
    assert!(state.stack.is_empty());
    assert_eq!(state.call_creates.len(), 64);
    for (call, target) in state.call_creates.iter().zip((1..=64).rev()) {
        assert_eq!(call.destination, BigInt::from(target));
    }
    assert_eq!(after, chain);
    assert_eq!(s, before);
}

#[test]
fn outer_call_resource_and_host_failures_preserve_input_and_retry() {
    for row in DATA["runs"].as_array().unwrap().iter().filter(|r| {
        r["vm"] == 6
            && r["gas"] == 10000
            && r["requested"] == 50
            && ["normal", "local_get", "local_put", "local_tolist"]
                .iter()
                .any(|m| r["mode"] == *m)
    }) {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let host = Source {
            mode: row["mode"].as_str().unwrap(),
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let expected = outer_call::evaluate(&s, &chain, &host, Limits::default());
        check(row, expected.clone());
        for dim in 0..4 {
            let mut stopped = false;
            let mut reached = false;
            for n in [0, 1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 1_000_000] {
                let mut l = Limits::default();
                match dim {
                    0 => l.max_work = n,
                    1 => l.max_bytes = n,
                    2 => l.max_depth = n,
                    _ => l.max_memory_words = n,
                }
                match outer_call::evaluate(&s, &chain, &host, l) {
                    Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit))) => {
                        stopped = true
                    }
                    result => {
                        assert_eq!(result, expected);
                        reached = true;
                        break;
                    }
                }
                assert_eq!(s, before);
            }
            assert!(stopped && reached);
        }
        for stage in ["types", "balance", "call", "store"] {
            let applicable = stage == "balance"
                || (row["mode"] == "normal" && ["types", "call"].contains(&stage))
                || (row["mode"] == "local_tolist" && stage == "store");
            if !applicable {
                continue;
            }
            host.fail.set(Some(stage));
            assert_eq!(
                outer_call::evaluate(&s, &chain, &host, Limits::default()),
                Err(Fault::Runtime(runtime::Fault::Host(stage)))
            );
            assert_eq!(s, before);
            host.fail.set(None);
            assert_eq!(
                outer_call::evaluate(&s, &chain, &host, Limits::default()),
                expected
            );
        }
    }
}

#[test]
fn suspended_invocations_match_original_states_native_failures_and_host_order() {
    let rows = INVOCATIONS["runs"].as_array().unwrap();
    assert_eq!(rows.len(), 225);
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let host = Source {
            mode: row["mode"].as_str().unwrap(),
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let input = ty(&row["type"]);
        let mut budget = Budget::new(Limits::default());
        budget.check_call_depth(1).unwrap();
        let mut progress = outer_call::start(
            &s,
            Some(&input),
            &chain,
            &host,
            OrderProfile::Otp26Word64Crc32c,
            &mut budget,
        );
        let actual = loop {
            match progress {
                Ok(outer_call::Progress::Complete(outcome)) => break Ok(outcome),
                Ok(outer_call::Progress::Call(call)) => {
                    let (response, next) =
                        match host.call(call.request(), call.chain(), &mut budget) {
                            Ok(outcome) => outcome,
                            Err(e) => break Err(e),
                        };
                    progress = outer_call::resume(
                        *call,
                        response,
                        next,
                        &host,
                        OrderProfile::Otp26Word64Crc32c,
                        &mut budget,
                    );
                }
                Err(e) => break Err(e),
            }
        };
        check(row, actual);
        assert_eq!(
            logical(list(host.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
}

#[test]
fn map_empty_returns_the_stored_successor_at_exact_call_gas() {
    // CALL costs 700 and serializing the six input words costs 18 twice.
    // PUSH1 costs 3 and RETURN serializes one word for another 3.
    check_map_empty_calls(&[0xf1, 0x60, 0, 0xf3], 1, 742);
}

#[test]
fn consecutive_map_empty_calls_keep_both_ids_after_reopening() {
    // POP discards the first ID, but its map must survive the next CALL.
    // Two calls cost 736 each, POP costs 2 and the return sequence costs 6.
    check_map_empty_calls(&[0xf1, 0x50, 0xf1, 0x60, 0, 0xf3], 2, 1_480);
}

fn check_map_empty_calls(code: &[u8], calls: u8, cost: u64) {
    use ae_vm_aevm::{
        maps::{Data, Map},
        runtime_heap::Type,
        store,
    };
    use std::sync::Arc;

    let initial = fixture(include_str!("fixtures/erlang_maps.json"));
    let updated = fixture(include_str!("fixtures/erlang_store_reads.json"));
    let loaded = initial["stored"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row, &row["store"], &row["heap"]));
    let changed = ["updates", "competing_updates"]
        .into_iter()
        .flat_map(|part| updated[part].as_array().unwrap())
        .map(|row| {
            let result = &row["result"]["value"];
            (row, field(result, "contents"), field(result, "heap"))
        });
    let mut cases = 0;
    let chain = map(vec![(atom("balance"), int(0))]);
    for (index, (row, contents, captured)) in loaded.chain(changed).enumerate() {
        let version = Version::from_id(row["vm"].as_u64().unwrap().try_into().unwrap()).unwrap();
        let raw = support::store(contents);
        let original = heap(captured);
        let observed = store::load(&raw, Limits::default()).unwrap();
        assert_eq!(observed, original);
        let first = &original.maps.next_id;
        let output = Word::from_unsigned(&(first + (calls - 1)));
        let mut expected = original.maps.clone();
        for offset in 0..calls {
            let empty = Map {
                key_type: Arc::new(Type::Word),
                value_type: Arc::new(Type::Word),
                parent: None,
                size: BigInt::from(0),
                data: Data::Local(Default::default()),
            };
            assert!(expected.entries.insert(first + offset, empty).is_none());
        }
        expected.next_id = first + calls;

        for gas in [cost - 1, cost, cost + 1, 20_000] {
            let mut s = State::new(
                version,
                code.to_vec(),
                gas.into(),
                FloatProfile::Otp26Word64,
            );
            s.context.caller = 2.into();
            s.context.origin = 3.into();
            s.context.creator = 4.into();
            s.maps = observed.maps.clone();
            s.map_store = raw.clone();
            s.stack = [10_000u64, 0, 0, 32, 0, 0, 0]
                .map(Word::from)
                .repeat(usize::from(calls));
            s.out_type = Some(Arc::new(Type::Word));
            for (address, value) in [(32u32, 300u64), (64, 128), (96, 160), (160, 0)] {
                s.memory.store(&address.into(), Word::from(value));
            }
            let source = Source {
                mode: "local_empty",
                events: RefCell::new(vec![]),
                fail: Cell::new(None),
            };
            let result = outer_call::evaluate(&s, &chain, &source, Limits::default()).unwrap();
            assert_eq!(
                source.events.into_inner(),
                vec![tuple(vec![atom("balance"), binary(Word::from(1).0)]); usize::from(calls)]
            );
            if gas < cost {
                assert_eq!(
                    result,
                    Outcome::Error {
                        reason: Failure::OutOfGas,
                        gas: 0u8.into()
                    }
                );
            } else {
                let Outcome::Complete {
                    state,
                    chain: after,
                } = result
                else {
                    panic!("map allocation failed for store {index}, {version:?}, gas {gas}")
                };
                assert_eq!(after, chain);
                assert_eq!(state.gas, num_bigint::BigUint::from(gas - cost));
                assert_eq!(state.output, output.0);
                assert_eq!(
                    state.maps, expected,
                    "store {index}, {version:?}, gas {gas}"
                );
                assert!(state.stack.is_empty() && state.logs.is_empty());
                assert_eq!(state.map_store, raw);
            }
            cases += 1;
        }
    }
    assert_eq!(cases, 272);
}

#[test]
fn map_updates_keep_prior_versions_and_reopen_with_historical_gas_and_size() {
    use ae_vm_aevm::{
        execution::Failure,
        heap::{self, Value},
        runtime_heap::Type,
        store,
    };
    use std::sync::Arc;
    let encode = |v| heap::encode(&v, heap::Limits::default()).unwrap();
    let pair = |(k, v): (i32, i32)| (Value::Integer(k.into()), Value::Integer(v.into()));
    let initial = encode(Value::Tuple(vec![
        Value::Type(heap::Type::Map(
            Box::new(heap::Type::Word),
            Box::new(heap::Type::Word),
        )),
        Value::Map(
            [(1, 1000), (2, 2000), (500, 5000)]
                .into_iter()
                .map(pair)
                .collect(),
        ),
    ]));
    let expected = encode(Value::Map(
        (3..=148)
            .map(|k| (k, k + 600))
            .chain([(2, 4050), (500, 5000)])
            .map(pair)
            .collect(),
    ));
    // Load the stored map. Each CALL writes a new ID to the next argument.
    // Update two existing keys, insert 146, delete a present and an absent
    // key, overwrite key 2, log the last ID, then persist and return that map.
    let mut code = hex::decode("50600051").unwrap();
    let store_word = |v: u16, at| {
        let [hi, lo] = v.to_be_bytes();
        [0x61, hi, lo, 0x60, at, 0x52]
    };
    let call = hex::decode("6000600060006020600060005af1").unwrap();
    for (k, v) in
        (1..=148)
            .map(|k| (k, Some(k + 600)))
            .chain([(1, None), (999, None), (2, Some(4050))])
    {
        code.extend([0x60, 64, 0x52]);
        code.extend(store_word(if v.is_some() { 302 } else { 303 }, 32));
        code.extend(store_word(k, 96));
        if let Some(value) = v {
            code.extend(store_word(value, 128));
        }
        code.extend_from_slice(&call);
    }
    code.extend(hex::decode("8060a05260a0600052602060a0a06000f3").unwrap());
    let w = Arc::new(Type::Word);
    let arg = Arc::new(Type::Tuple(vec![w.clone(), w.clone()]));
    let result = Arc::new(Type::Map(w.clone(), w));
    let chain = map(vec![(atom("balance"), int(0))]);
    let order = OrderProfile::Otp26Word64Crc32c;
    for (vm, protocol, cost) in [
        (Version::Sophia1, 1, 121802u64),
        (Version::Sophia3, 3, 121802),
        (Version::Sophia2, 5, 168842),
        (Version::Sophia4, 6, 168842),
    ] {
        let mut s = State::new(vm, code.clone(), cost.into(), FloatProfile::Otp26Word64);
        s.context.address = 11.into();
        s.protocol = protocol;
        s.data = [word(32), word(99), word(0)].concat();
        s.out_type = Some(result.clone());
        s.map_store = store::initialize(vm, order, &initial, Limits::default()).unwrap();
        let original = s.clone();
        let host = Source {
            mode: "local",
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let invoke =
            |s: &State, limits| outer_call::invoke(s, Some(&arg), &chain, &host, order, limits);
        let short = Limits {
            max_bytes: 256 * 1024,
            ..Limits::default()
        };
        assert_eq!(
            invoke(&s, short),
            Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit)))
        );
        assert!((1..151).contains(&host.events.borrow().len()));
        assert_eq!(s, original);
        host.events.borrow_mut().clear();

        let Outcome::Complete {
            state,
            chain: after,
        } = invoke(&s, Limits::default()).unwrap()
        else {
            panic!("expected successful map update")
        };
        assert_eq!(state.gas, 0u8.into());
        assert_eq!(host.events.borrow().len(), 152);
        assert_eq!(state.output, expected);
        assert_eq!(state.logs.len(), 1);
        assert_eq!(state.logs[0].data, Word::from(151).0);
        assert_eq!(state.maps.next_id, 152u32.into());
        assert_eq!(state.maps.entries.len(), 152);
        let value = |id: u32, k| {
            state
                .maps
                .get(&id.into(), &word(k), &state.map_store, Limits::default())
                .unwrap()
        };
        assert_eq!(value(0, 1), Some(word(1000)));
        assert_eq!(value(148, 1), Some(word(601)));
        assert_eq!(value(149, 1), None);
        assert_eq!(value(150, 2), Some(word(602)));
        assert_eq!(value(151, 2), Some(word(4050)));
        assert_eq!(s, original);

        s.gas -= 1u8;
        if vm == Version::Sophia2 {
            assert_eq!(
                invoke(&s, Limits::default()),
                Err(Fault::Runtime(runtime::Fault::Native(
                    runtime::Native::OutOfGas
                )))
            );
        } else {
            assert_eq!(
                invoke(&s, Limits::default()),
                Ok(Outcome::Error {
                    reason: Failure::OutOfGas,
                    gas: 0u8.into()
                })
            );
        }

        s.map_store = support::store(field(&after, "store"));
        s.map_store.retain(|_, v| !v.is_empty());
        s.code = hex::decode("5060005160006000526000f3").unwrap();
        s.gas = 2_000_000u64.into();
        let Outcome::Complete {
            state,
            chain: unchanged,
        } = invoke(&s, Limits::default()).unwrap()
        else {
            panic!("expected saved map")
        };
        assert_eq!(unchanged, chain);
        assert_eq!(state.output, expected);
        assert_eq!(state.gas, 1_997_509u64.into());
        // VM 1 reuses the original metadata size even after adding entries.
        assert_eq!(
            state.maps.size(&151u32.into()).unwrap(),
            &BigInt::from(if vm == Version::Sophia1 { 3 } else { 148 })
        );
    }
}

#[test]
fn repeated_spends_use_the_private_call_frame_and_preserve_native_gas() {
    use ae_vm_aevm::runtime_heap::Type;
    use std::sync::Arc;

    // Clear the state pointer, store {spend, recipient} at 32, and transfer
    // one unit per CALL. Log the recipient and return the word 42.
    let mut code = hex::decode("50600060005260016020527f").unwrap();
    code.extend(Word::from(9).0);
    code.extend([0x60, 64, 0x52]);
    let spend = hex::decode("6000600060006020600160005af150").unwrap();
    code.extend(spend.repeat(96));
    code.extend(hex::decode("60206040a0602a6000f3").unwrap());
    // Unreached code still costs work to scan and copy at invocation.
    code.resize(code.len() + 24 * 1024, 0);

    let word_type = Arc::new(Type::Word);
    let input = Arc::new(Type::Tuple(vec![word_type.clone(), word_type.clone()]));
    let chain = map(vec![(atom("balance"), int(96))]);
    for (vm, protocol) in [(Version::Sophia1, 1), (Version::Sophia3, 3)] {
        let mut s = State::new(
            vm,
            code.clone(),
            2_087_715u64.into(),
            FloatProfile::Otp26Word64,
        );
        s.protocol = protocol;
        s.context.address = 11.into();
        s.data = [word(32), word(99), word(0)].concat();
        s.out_type = Some(word_type.clone());
        let before = s.clone();
        let host = Source {
            mode: "local",
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let invoke = |state: &State, limits| {
            outer_call::invoke(
                state,
                Some(&input),
                &chain,
                &host,
                OrderProfile::Otp26Word64Crc32c,
                limits,
            )
        };
        let small = Limits {
            max_work: code.len() - 1,
            ..Limits::default()
        };
        assert_eq!(
            invoke(&s, small),
            Err(Fault::Runtime(runtime::Fault::Stop(Stop::ResourceLimit)))
        );
        assert!(host.events.borrow().is_empty());
        let Outcome::Complete {
            state,
            chain: after,
        } = invoke(&s, Limits::default()).unwrap()
        else {
            panic!("expected all spends to complete")
        };
        assert_eq!(state.gas, 0u8.into());
        assert_eq!(state.output, Word::from(42).0);
        assert_eq!(state.logs.len(), 1);
        assert_eq!(state.logs[0].data, Word::from(9).0);
        assert_eq!(field(field(&after, "spent"), "amount"), &int(1));
        assert_eq!(host.events.borrow().len(), 96 * 3);
        assert_eq!(s, before);

        host.events.borrow_mut().clear();
        s.gas -= 1u8;
        assert_eq!(
            invoke(&s, Limits::default()),
            Ok(Outcome::Error {
                reason: Failure::OutOfGas,
                gas: 0u8.into(),
            })
        );
        assert_eq!(host.events.borrow().len(), 96 * 3);
        assert!(optional(&chain, "spent").is_none());
    }
}

#[test]
fn owned_completion_persists_each_call_on_the_shared_budget() {
    use ae_vm_aevm::{
        heap::{self, Value},
        runtime_heap::Type,
        store,
    };
    use std::sync::Arc;
    let initial = heap::encode(
        &Value::Tuple(vec![
            Value::Type(heap::Type::Tuple(vec![heap::Type::Word, heap::Type::Word])),
            Value::Tuple(vec![Value::Integer(1.into()), Value::Integer(2.into())]),
        ]),
        heap::Limits::default(),
    )
    .unwrap();
    let w = Arc::new(Type::Word);
    let pair = Arc::new(Type::Tuple(vec![w.clone(), w.clone()]));
    let input = Arc::new(Type::Tuple(vec![w, pair.clone()]));
    let order = OrderProfile::Otp26Word64Crc32c;
    // Log the first field, save both fields and return the pair. Use the
    // code size of the Fortuna contract whose getters publish their store.
    let mut code = hex::decode("6020015180602090a0805980600052526000f3").unwrap();
    code.resize(7216, 0);
    for (vm, protocol, cost) in [
        (Version::Sophia3, 3, 687u64),
        (Version::Sophia3, 4, 1007),
        (Version::Sophia4, 6, 1007),
    ] {
        let mut s = State::new(vm, code.clone(), cost.into(), FloatProfile::Otp26Word64);
        s.context.address = 11.into();
        s.protocol = protocol;
        s.out_type = Some(pair.clone());
        s.map_store = store::initialize(vm, order, &initial, Limits::default()).unwrap();
        let host = Source {
            mode: "local",
            events: RefCell::new(vec![]),
            fail: Cell::new(None),
        };
        let mut chain = map(vec![]);
        let mut budget = Budget::new(Limits::default());
        for i in 1..=96 {
            s.data = [word(32), word(99), word(96), word(i), word(i + 1)].concat();
            let before = s.clone();
            let result = if i % 2 == 0 {
                let outer_call::Progress::Complete(done) =
                    outer_call::start(&s, Some(&input), &chain, &host, order, &mut budget).unwrap()
                else {
                    panic!()
                };
                done
            } else {
                outer_call::invoke_budgeted(&s, Some(&input), &chain, &host, order, &mut budget)
                    .unwrap()
            };
            assert_eq!(s, before);
            let Outcome::Complete { state, chain: next } = result else {
                panic!("expected a published pair")
            };
            let expected = [word(32), word(i), word(i + 1)].concat();
            assert_eq!(state.output, expected);
            assert_eq!(state.gas, 0u8.into());
            assert_eq!(state.logs.len(), 1);
            assert_eq!(state.logs[0].data, word(i).as_ref());
            assert_eq!(host.events.borrow().len(), i as usize);
            chain = next;
            s.map_store = support::store(field(&chain, "store"));
            assert_eq!(s.map_store[&vec![0]], expected);
        }
        // Native publication precedes the final gas check. Failure must not
        // replace the supplied store even after the callback was reached.
        s.data = [word(32), word(99), word(96), word(97), word(98)].concat();
        s.gas = (cost - 1).into();
        let before = s.clone();
        let limits = Limits {
            max_work: 16_000,
            ..Limits::default()
        };
        assert_eq!(
            runtime::invoke(&s, Some(&input), &chain, &host, order, limits),
            Ok(Outcome::Error {
                reason: Failure::OutOfGas,
                gas: 0u8.into()
            })
        );
        assert_eq!(host.events.borrow().len(), 97);
        assert_eq!(s, before);
        assert_eq!(s.map_store, support::store(field(&chain, "store")));
        let tiny = Limits {
            max_work: s.code.len() - 1,
            ..limits
        };
        assert_eq!(
            runtime::finalize(&s, &chain, &host, order, tiny),
            Err(runtime::Fault::Stop(Stop::ResourceLimit))
        );
        assert_eq!(host.events.borrow().len(), 97);
    }
}
