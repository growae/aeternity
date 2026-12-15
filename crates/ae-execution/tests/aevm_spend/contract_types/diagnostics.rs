use super::*;
use ae_codec::{
    object::{FieldType, ObjectTag},
    sophia::{
        SophiaCode,
        diagnostics::{Exception, Term},
    },
};
use ae_execution::transactions::{Error as TransactionError, batch::Failure};
use ae_vm_aevm::outer_call;

fn raw(t: Term) -> J {
    match t {
        Term::Binary(b) => bin(b),
        Term::List(v) => list(v.into_iter().map(raw).collect()),
    }
}
fn kind(t: FieldType) -> J {
    match t {
        FieldType::Binary => atom("binary"),
        FieldType::Integer => atom("int"),
        FieldType::Boolean => atom("bool"),
        FieldType::List(t) => list(vec![kind(*t)]),
        FieldType::Tuple(ts) => tuple(ts.into_iter().map(kind).collect()),
        _ => panic!("unexpected Sophia field"),
    }
}
pub(super) fn reason(error: Exception) -> J {
    match error {
        Exception::Atom(name) => atom(name),
        Exception::BadMatch(value) => tuple(vec![atom("badmatch"), raw(value)]),
        Exception::Trailing {
            decoded,
            input,
            tail,
        } => tuple(vec![atom("trailing"), raw(decoded), bin(input), bin(tail)]),
        Exception::IllegalField {
            field,
            value,
            offending_type,
            offending_value,
        } => tuple(vec![
            atom("illegal_field"),
            atom(&field.name),
            kind(field.kind),
            raw(value),
            kind(offending_type),
            raw(offending_value),
        ]),
        Exception::IllegalTemplateOrValues { template, values } => tuple(vec![
            atom("illegal_template_or_values"),
            list(
                template
                    .into_iter()
                    .map(|f| tuple(vec![atom(&f.name), kind(f.kind)]))
                    .collect(),
            ),
            raw(Term::List(values)),
        ]),
        Exception::IllegalCodeObject {
            tag,
            version,
            fields,
        } => tuple(vec![
            atom("illegal_code_object"),
            tuple(vec![
                atom(tag.name()),
                int(BigUint::from_bytes_be(version.as_bytes())),
                raw(Term::List(fields)),
            ]),
        ]),
    }
}

fn classification(fault: Fault<ae_execution::contracts::aevm::HostError>) -> (bool, bool) {
    let outer = outer_call::Fault::Runtime(fault);
    let failure: Failure = Failure::Transaction(Box::new(TransactionError::Aevm(Box::new(outer))));
    (failure.is_native(), failure.is_operational())
}

#[test]
fn native_contract_diagnostics_preserve_both_caller_versions_and_all_contract_roots() {
    let inputs: J = serde_json::from_str(include_str!(
        "../../../../ae-tx/tests/fixtures/erlang_sophia_code.json"
    ))
    .unwrap();
    let expected: J = serde_json::from_str(include_str!(
        "../../fixtures/erlang_aevm_contract_diagnostics.json"
    ))
    .unwrap();
    let rows = inputs["decode"].as_array().unwrap();
    let cases = expected["cases"].as_array().unwrap();
    let outcomes = expected["vm6"].as_array().unwrap();
    assert_eq!((rows.len(), cases.len(), outcomes.len()), (896, 896, 139));
    let mut roots = Vec::new();
    let mut counts = [0; 3];
    let mut used = std::collections::BTreeSet::new();
    for (i, (row, index)) in rows.iter().zip(cases).enumerate() {
        let bytes = hex::decode(row["bytes"].as_str().unwrap()).unwrap();
        let index = index.as_u64().unwrap() as usize;
        used.insert(index);
        let outcome = &outcomes[index];
        let wrapped = aevm_chain::decode_code(&bytes, &mut Budget::new(Limits::default()));
        if let Err(Fault::Native(n)) = &wrapped {
            assert_eq!(&native(n.clone()), outcome, "decode {i}");
            assert_eq!(classification(Fault::Native(n.clone())), (true, false));
            counts[0] += 1;
        } else {
            assert_eq!(wrapped.unwrap(), SophiaCode::decode(&bytes).unwrap());
        }
        let mut c = Contract::new(
            AccountPublicKey(Word::from(9).0),
            Nonce::Number(&1.into()),
            Version { vm: 6, abi: 1 },
            Code::Inline(bytes),
            0.into(),
        )
        .unwrap();
        c.public_key = Word::from(1).0;
        let mut trees = trees_from(&map(vec![("accounts", list(vec![]))]));
        trees.contracts.insert(&c, &Default::default()).unwrap();
        let before = trees.roots();
        roots.extend_from_slice(&before.hash().0);
        let reads = Reads {
            top: View {
                accounts: &trees.accounts,
                contracts: &trees.contracts,
                oracles: &trees.oracles,
            },
            onchain: None,
        };
        for (vm, want) in [(1, &expected["vm1"]), (6, outcome)] {
            let version = ContractVersion {
                vm: VmVersion::from_id(vm).unwrap(),
                abi: 1,
            };
            let found = reads.function_types(
                Word::from(1),
                version,
                Word::from(1),
                &mut Budget::new(Limits::default()),
            );
            if vm == 6 {
                match &found {
                    Ok(Err(TypeError::BadTypeData)) => counts[1] += 1,
                    Ok(Err(TypeError::UnknownFunction)) => counts[2] += 1,
                    Err(Fault::Native(_)) => (),
                    other => panic!("{i} {other:?}"),
                }
            }
            assert_eq!(&result(found), want, "lookup {i} caller {vm}");
            assert_eq!(trees.roots(), before);
        }
    }
    assert_eq!(used.len(), outcomes.len());
    assert_eq!(counts, [674, 161, 61]);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&roots).0),
        "a1da4174b2f2f4cb05a79e91c8653bd105f7ca0193bfe6e8e300d845beb87881"
    );
}

#[test]
fn code_header_and_field_precedence_follow_native_order() {
    fn error(code: &[u8]) -> J {
        let Err(Fault::Native(n)) =
            aevm_chain::decode_code(code, &mut Budget::new(Limits::default()))
        else {
            panic!()
        };
        native(n)["reason"].clone()
    }
    assert_eq!(error(&[0xc0]), tuple(vec![atom("badmatch"), list(vec![])]));
    assert_eq!(error(&[0xb8, 0]), atom("leading_zeroes_in_size"));
    assert_eq!(error(&[0xc2, 0x7f, 1]), atom("function_clause"));
    assert_eq!(
        error(&[0xc2, 0x7f, 0xc0]),
        tuple(vec![
            atom("illegal_field"),
            atom("vsn"),
            atom("int"),
            list(vec![]),
            atom("int"),
            list(vec![])
        ])
    );
    assert_eq!(
        error(&[0xc3, 70, 1, 0xc0]),
        tuple(vec![
            atom("illegal_field"),
            atom("source_hash"),
            atom("binary"),
            list(vec![]),
            atom("binary"),
            list(vec![])
        ])
    );
    assert_eq!(
        error(&[0xc2, 10, 1]),
        tuple(vec![
            atom("illegal_code_object"),
            tuple(vec![atom("account"), int(1), list(vec![])])
        ])
    );
    assert_eq!(ObjectTag::Account as u64, 10);
}

#[test]
fn wrapper_budget_and_interruptions_remain_operational() {
    let code = [0xc3, 70, 1, 0xc0];
    for limits in [
        Limits {
            max_depth: 0,
            ..Limits::default()
        },
        Limits {
            max_work: 3,
            ..Limits::default()
        },
        Limits {
            max_bytes: 63,
            ..Limits::default()
        },
    ] {
        let err = aevm_chain::decode_code(&code, &mut Budget::new(limits)).unwrap_err();
        assert_eq!(err, Fault::Stop(Stop::ResourceLimit));
    }
    let cancel = ae_types::work::Control::new(|| true);
    let mut b = Budget::controlled(Limits::default(), Some(cancel));
    assert_eq!(
        aevm_chain::decode_code(&code, &mut b),
        Err(Fault::Stop(Stop::Interrupted))
    );
    for stop in [Stop::Interrupted, Stop::ResourceLimit] {
        assert_eq!(classification(Fault::Stop(stop)), (false, true));
    }
    let host = aevm_chain::Error::Contracts(ae_state::contracts::Error::InvalidValue);
    assert_eq!(
        classification(Fault::Host(
            ae_execution::contracts::aevm::HostError::Chain(host)
        )),
        (false, true)
    );
}
