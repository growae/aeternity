use super::*;
use ae_types::{Id, IdTag};
use ae_vm_aevm::{
    calls, heap,
    primops::{self, AddressKind, ChainHost, HostResult},
};

static CHAIN: LazyLock<J> =
    LazyLock::new(|| fixture(include_str!("../fixtures/erlang_chain_primops.json")));
static EDGES: LazyLock<J> =
    LazyLock::new(|| fixture(include_str!("../fixtures/erlang_chain_call_edges.json")));
impl ChainHost for Source<'_> {
    type Spend = J;
    type Oracle = ();
    type Name = ();
    fn get_store(&self, _: &J) -> Result<Store, runtime::Fault<Self::Error>> {
        self.event(atom("store"));
        self.check("store").map_err(runtime::Fault::Host)?;
        Ok(Store::new())
    }
    fn resolve_name(
        &self,
        name: &[u8],
        key: &[u8],
        ty: &heap::Type,
        _: &J,
        _: &mut Budget,
    ) -> HostResult<heap::Value, Self::Error> {
        assert_eq!(name, b"demo.test");
        assert_eq!(key, b"account_pubkey");
        assert_eq!(*ty, heap::Type::Word);
        self.event(atom("resolve"));
        Ok(Ok(heap::Value::Option(Some(Box::new(
            heap::Value::Integer(9.into()),
        )))))
    }
    fn prepare_name(
        &self,
        request: primops::NameWrite<'_>,
        chain: &J,
        _: &mut Budget,
    ) -> HostResult<((), usize), Self::Error> {
        let primops::NameWrite::Preclaim {
            account,
            commitment,
        } = request
        else {
            panic!("expected a preclaim")
        };
        assert_eq!(account, Word::from(11));
        assert_eq!(commitment.unsigned(), uint(field(chain, "count")) + 1u8);
        self.event(atom("prepare"));
        // The 96 native preclaims use one-byte nonces and 75-byte transactions.
        Ok(Ok(((), 75)))
    }
    fn apply_name(
        &self,
        op: Word,
        _: (),
        _: [u8; 64],
        chain: &J,
        _: &mut Budget,
    ) -> HostResult<J, Self::Error> {
        assert_eq!(op, Word::from(201));
        self.event(atom("apply"));
        Ok(Ok(put(
            chain,
            "count",
            int(uint(field(chain, "count")) + 1u8),
        )))
    }
    fn prepare_spend(
        &self,
        recipient: Id,
        value: &BigInt,
        _: &J,
        _: &mut Budget,
    ) -> HostResult<J, Self::Error> {
        assert_eq!(recipient.tag, IdTag::Account);
        let recipient = tuple(vec![atom("id"), atom("account"), binary(recipient.value)]);
        self.event(tuple(vec![atom("spend_tx"), recipient.clone(), int(value)]));
        self.check("spend_tx").map_err(runtime::Fault::Host)?;
        match self.mode {
            "prepare_error" => Ok(Err("not_allowed_off_chain".into())),
            "throw" => Err(runtime::Fault::Native(runtime::Native::BadCallData)),
            _ => Ok(Ok(map(vec![
                (atom("recipient"), recipient),
                (atom("amount"), int(value)),
            ]))),
        }
    }
    fn apply_spend(&self, spend: J, chain: &J, _: &mut Budget) -> HostResult<J, Self::Error> {
        self.event(tuple(vec![atom("spend"), spend.clone()]));
        self.check("spend").map_err(runtime::Fault::Host)?;
        Ok(match self.mode {
            "apply_error" => Err("not_allowed_off_chain".into()),
            "not_payable" => Err("account_is_not_payable".into()),
            _ => Ok(put(chain, "spent", spend)),
        })
    }
    fn address(
        &self,
        kind: AddressKind,
        address: Word,
        _: &J,
        _: &mut Budget,
    ) -> HostResult<Word, Self::Error> {
        let name = match kind {
            AddressKind::Oracle => "oracle",
            AddressKind::Contract => "contract",
            AddressKind::Payable => "payable",
        };
        self.event(tuple(vec![atom(name), binary(address.0)]));
        self.check("address").map_err(runtime::Fault::Host)?;
        match self.mode {
            "prepare_error" => Ok(Err("not_allowed_off_chain".into())),
            "apply_error" => Ok(Err("query_failed".into())),
            "not_payable" => Ok(Err("account_is_not_payable".into())),
            "throw" | "boolean" => Err(runtime::Fault::Native(runtime::Native::BadCallData)),
            mode => Ok(Ok(Word::from(u64::from(mode != "false")))),
        }
    }
}
fn host(row: &J) -> Source<'_> {
    Source {
        mode: row["mode"].as_str().unwrap_or("normal"),
        events: RefCell::new(vec![]),
        fail: Cell::new(None),
    }
}
pub(super) fn expected(row: &J) -> (primops::Outcome, J) {
    let r = &row["result"];
    assert_eq!(r["kind"], "ok");
    let v = &r["value"][1];
    if v[0] == atom("ok") {
        return (
            primops::Outcome::Complete {
                data: bytes(&v[1]),
                gas_spent: uint(&v[2]),
                state: Box::new(state(row, &v[3])),
            },
            logical(field(&v[3], "chain_state").clone()),
        );
    }
    assert_eq!(v[0], atom("primop_error"));
    let error = if v[1][0] == "tuple" {
        let p = &v[1][1];
        if p[0] == atom("illegal_oracle_primop_call") {
            return (
                primops::Outcome::Error(primops::Error::IllegalOracle(Word::from_unsigned(&uint(
                    &p[1],
                )))),
                logical(field(&row["before"], "chain_state").clone()),
            );
        }
        assert_eq!(p[0], atom("out_of_gas"));
        let charge = &p[1][1];
        let resource = &charge[0][1];
        assert_eq!(resource[0], atom("primop"));
        let base = &resource[1][1];
        assert_eq!(base[0], atom("base"));
        assert_eq!(
            logical(field(&p[2], "chain_state").clone()),
            logical(field(&row["before"], "chain_state").clone())
        );
        primops::Error::BaseGas {
            op: Word::from_unsigned(&uint(&base[1])),
            required: uint(&charge[1]),
            state: Box::new(state(row, &row["before"])),
        }
    } else {
        match v[1][1].as_str().unwrap() {
            "out_of_gas" => primops::Error::OutOfGas,
            "illegal_primop_call" => primops::Error::IllegalCall,
            reason => primops::Error::Chain(reason.into()),
        }
    };
    (
        primops::Outcome::Error(error),
        logical(field(&row["before"], "chain_state").clone()),
    )
}
#[test]
fn spend_and_address_primitives_match_original_gas_auth_callbacks_and_errors() {
    let rows = CHAIN["runs"].as_array().unwrap();
    assert_eq!(rows.len(), 3360);
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let h = host(row);
        let actual = primops::call(
            &s,
            &row["call_gas"].as_u64().unwrap().into(),
            &row["value"].as_str().unwrap().parse().unwrap(),
            &bytes(&row["data"]),
            &chain,
            &h,
            Limits::default(),
        );
        assert_eq!(actual, Ok(expected(row)), "{row}");
        assert_eq!(
            logical(list(h.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
}
#[test]
fn spend_and_address_input_types_skip_dynamic_hashes_and_preserve_gas() {
    let rows = CHAIN["inputs"].as_array().unwrap();
    assert_eq!(rows.len(), 192);
    struct Types;
    impl calls::InputHost for Types {
        type Error = &'static str;
        fn function_types(
            &self,
            _: Word,
            _: ae_vm_aevm::calls::ContractVersion,
            _: Word,
            _budget: &mut ae_vm_aevm::execution::Budget,
        ) -> ae_vm_aevm::calls::FunctionTypes<Self::Error> {
            panic!("static primitive types")
        }
    }
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let actual = calls::prepare_input(
            &s,
            calls::Input {
                target: Word::ZERO,
                offset: Word::from_unsigned(&row["pointer"].as_str().unwrap().parse().unwrap()),
                size: Word::from(777),
            },
            &Types,
            Limits::default(),
        );
        let r = &row["result"];
        let expected = if r["kind"] == "native" {
            assert!(
                r["reason"] == atom("out_of_gas")
                    || r["reason"]
                        == tuple(vec![atom("aevm_eval_error"), atom("out_of_gas"), int(0)])
            );
            Err(runtime::Fault::Native(runtime::Native::OutOfGas))
        } else {
            let v = &r["value"][1];
            Ok(calls::Prepared {
                data: bytes(&v[0]),
                output_type: Some(ty(&v[1])),
                state: Box::new(state(row, &v[2])),
            })
        };
        assert_eq!(actual, expected, "{row}");
        assert_eq!(s, before);
        assert_eq!(row["host_calls"], list(vec![]));
    }
}
#[test]
fn outer_spend_and_address_calls_preserve_chain_updates_and_special_errors() {
    let rows = CHAIN["outer"].as_array().unwrap();
    assert_eq!(rows.len(), 1344);
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let h = host(row);
        check(row, outer_call::evaluate(&s, &chain, &h, Limits::default()));
        assert_eq!(
            logical(list(h.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
}
#[test]
fn chain_primitives_do_not_publish_staged_state_on_limits_or_host_failure() {
    let mut count = 0;
    for row in CHAIN["runs"].as_array().unwrap().iter().filter(|r| {
        r["vm"] == 6
            && r["mode"] == "normal"
            && r["value"] == "7"
            && r["result"]["value"][1][0] == atom("ok")
    }) {
        count += 1;
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let h = host(row);
        let data = bytes(&row["data"]);
        let gas = row["call_gas"].as_u64().unwrap().into();
        let value = 7.into();
        let expected = Ok(expected(row));
        for dim in 0..2 {
            let mut stopped = false;
            let mut reached = false;
            for n in [
                0, 1, 2, 3, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096, 16384,
            ] {
                let mut limits = Limits::default();
                if dim == 0 {
                    limits.max_work = n;
                } else {
                    limits.max_bytes = n;
                }
                match primops::call(&s, &gas, &value, &data, &chain, &h, limits) {
                    Err(runtime::Fault::Stop(Stop::ResourceLimit)) => stopped = true,
                    actual => {
                        assert_eq!(actual, expected);
                        reached = true;
                        break;
                    }
                }
            }
            assert!(stopped && reached);
        }
        let failures = if row["op"] == 1 {
            vec!["spend_tx", "spend"]
        } else {
            vec!["address"]
        };
        for failure in failures {
            h.fail.set(Some(failure));
            assert_eq!(
                primops::call(&s, &gas, &value, &data, &chain, &h, Limits::default()),
                Err(runtime::Fault::Host(failure))
            );
            h.fail.set(None);
            assert_eq!(
                primops::call(&s, &gas, &value, &data, &chain, &h, Limits::default()),
                expected
            );
        }
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert_eq!(count, 8);
}

#[test]
fn malformed_chain_calls_preserve_base_check_order_and_native_catch() {
    let rows = EDGES["malformed"].as_array().unwrap();
    assert_eq!(rows.len(), 600);
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let h = host(row);
        assert_eq!(
            primops::call(
                &s,
                &row["call_gas"].as_u64().unwrap().into(),
                &7.into(),
                &bytes(&row["data"]),
                &chain,
                &h,
                Limits::default()
            ),
            Ok(expected(row)),
            "{row}"
        );
        assert_eq!(
            logical(list(h.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
    }
}
#[test]
fn full_chain_invocations_preserve_finalization_and_parent_rollback() {
    let rows = EDGES["invocations"].as_array().unwrap();
    assert_eq!(rows.len(), 600);
    let mut spent_then_failed = 0;
    let mut stored_then_failed = 0;
    for row in rows {
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let h = host(row);
        let input = ty(&row["type"]);
        assert_eq!(
            runtime::initialize(&s, Some(&input), Limits::default()).unwrap(),
            state(row, &row["ready"])
        );
        let actual = outer_call::invoke(
            &s,
            Some(&input),
            &chain,
            &h,
            OrderProfile::Otp26Word64Crc32c,
            Limits::default(),
        );
        if !matches!(&actual, Ok(Outcome::Complete { .. })) {
            let events = h.events.borrow();
            if events
                .iter()
                .any(|e| e[0] == "tuple" && e[1][0] == atom("spend"))
            {
                spent_then_failed += 1;
            }
            if events
                .iter()
                .any(|e| e[0] == "tuple" && e[1][0] == atom("set_store"))
            {
                stored_then_failed += 1;
            }
        }
        check(row, actual);
        assert_eq!(
            logical(list(h.events.borrow().clone())),
            logical(row["host_calls"].clone()),
            "{row}"
        );
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert!(spent_then_failed > 0);
    assert!(stored_then_failed > 0);
}

#[test]
fn full_chain_invocations_retry_after_limits_and_each_host_failure() {
    let mut count = 0;
    for row in EDGES["invocations"].as_array().unwrap().iter().filter(|r| {
        r["vm"] == 6
            && r["mode"] == "normal"
            && field(&r["before"], "protocol_version") == &int(4)
            && field(&r["before"], "gas") == &int(30000)
    }) {
        count += 1;
        let s = state(row, &row["before"]);
        let before = s.clone();
        let chain = logical(field(&row["before"], "chain_state").clone());
        let original = chain.clone();
        let h = host(row);
        let input = ty(&row["type"]);
        let run = |limits| {
            outer_call::invoke(
                &s,
                Some(&input),
                &chain,
                &h,
                OrderProfile::Otp26Word64Crc32c,
                limits,
            )
        };
        let expected = run(Limits::default());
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
        let failures = if row["op"] == 1 {
            vec!["balance", "spend_tx", "spend", "set_store"]
        } else {
            vec!["balance", "address", "set_store"]
        };
        for failure in failures {
            h.fail.set(Some(failure));
            assert_eq!(
                run(Limits::default()),
                Err(Fault::Runtime(runtime::Fault::Host(failure)))
            );
            h.fail.set(None);
            assert_eq!(run(Limits::default()), expected);
        }
        assert_eq!(s, before);
        assert_eq!(chain, original);
    }
    assert_eq!(count, 4);
}

#[test]
fn name_resolution_reuses_the_private_frame_at_exact_gas() {
    repeated_name_calls(false);
}
#[test]
fn name_preclaims_reuse_the_private_frame_at_exact_gas() {
    repeated_name_calls(true);
}
fn repeated_name_calls(preclaim: bool) {
    use ae_vm_aevm::{heap::Value as V, runtime_heap::Type};
    use std::sync::Arc;
    let w = Arc::new(Type::Word);
    let input = Arc::new(Type::Tuple(vec![w.clone(), w.clone()]));
    let op = if preclaim { 201 } else { 200 };
    let (args, hash, output, expected, cost) = if preclaim {
        (
            vec![
                V::Integer(201.into()),
                V::Integer(11.into()),
                V::Integer(0.into()),
                V::Tuple(vec![V::Integer(0.into()); 2]),
            ],
            vec![0; 32],
            w.clone(),
            V::Integer(42.into()),
            1_370_931u64,
        )
    } else {
        (
            vec![
                V::Integer(200.into()),
                V::String(b"demo.test".to_vec()),
                V::String(b"account_pubkey".to_vec()),
                V::Type(heap::Type::Word),
            ],
            hex::decode("8894d30457d3fd2c3a7d831c23f9c1251f271e71895783bd9031863cd312b609")
                .unwrap(),
            Arc::new(Type::Variant(vec![vec![], vec![w]])),
            V::Option(Some(Box::new(V::Integer(9.into())))),
            1_228_487,
        )
    };
    let encode = |value| heap::encode(&value, heap::Limits::default()).unwrap();
    // Place the argument tuple at offset 32. Only the commitment changes.
    let args = encode(V::Tuple(args));
    let mut code = hex::decode("506000600052").unwrap();
    for (index, chunk) in args[32..].chunks_exact(32).enumerate() {
        code.push(0x7f);
        code.extend_from_slice(chunk);
        code.push(0x61);
        code.extend((32 * (index as u16 + 1)).to_be_bytes());
        code.push(0x52);
    }
    for i in 1..=96 {
        if preclaim {
            code.extend([0x60, i, 0x60, 96, 0x52]);
        }
        code.extend([0x60, 0, 0x60, 0, 0x7f]);
        code.extend_from_slice(&hash);
        code.extend([0x60, 32, 0x60, 0, 0x60, 0, 0x5a, 0xf1]);
        if preclaim || i < 96 {
            code.push(0x50);
        }
    }
    if preclaim {
        code.extend([0x60, 42]);
    }
    // Return the last result and log the operation. The final 24 KiB are unreachable.
    code.extend(hex::decode("60206020a06000f3").unwrap());
    code.resize(code.len() + 24 * 1024, 0);
    let mut s = State::new(
        Version::Sophia1,
        code,
        cost.into(),
        FloatProfile::Otp26Word64,
    );
    s.protocol = 1;
    s.context.address = 11.into();
    s.out_type = Some(output);
    s.data = [word(32), word(99), word(0)].concat();
    let before = s.clone();
    let c = map(vec![(atom("balance"), int(2)), (atom("count"), int(0))]);
    let h = host(&J::Null);
    let run = |s: &State| {
        outer_call::invoke(
            s,
            Some(&input),
            &c,
            &h,
            OrderProfile::Otp26Word64Crc32c,
            Limits::default(),
        )
    };
    let Outcome::Complete { state, chain } = run(&s).unwrap() else {
        panic!("expected successful name calls")
    };
    assert_eq!(state.gas, 0u8.into());
    assert_eq!(state.output, encode(expected));
    assert_eq!(state.logs.len(), 1);
    assert_eq!(state.logs[0].data, Word::from(op).0);
    assert_eq!(h.events.borrow().len(), if preclaim { 288 } else { 192 });
    assert_eq!(field(&chain, "count"), &int(if preclaim { 96 } else { 0 }));
    assert_eq!(s, before);
    s.gas -= 1u8;
    assert_eq!(
        run(&s),
        Ok(Outcome::Error {
            reason: Failure::OutOfGas,
            gas: 0u8.into()
        })
    );
    assert_eq!(field(&c, "count"), &int(0));
}
