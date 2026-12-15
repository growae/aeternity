use super::*;
use crate::http::dry_run::{Profile, response};
use ae_execution::{aevm_chain, dry_run};
use ae_protocol::Protocol;
use ae_trie::{MemoryStore, Overlay};
use ae_vm_aevm::execution::{Budget, Stop};
use serde_json::{Value as J, json};

fn output(n: Native) -> dry_run::Output<MemoryStore, MemoryStore> {
    let failure = batch::Failure::Transaction(Box::new(transactions::Error::Aevm(Box::new(
        Fault::Runtime(Runtime::Native(n)),
    ))));
    assert!(failure.is_native() && !failure.is_operational());
    dry_run::Output {
        results: vec![dry_run::ResultItem {
            transaction_type: ae_tx::TransactionKind::ContractCall,
            result: Err(failure),
        }],
        events: vec![],
        context: ae_execution::Context::transaction(1, Protocol::Lima),
        trees: ae_state::Trees::from_roots_lazy(
            &Default::default(),
            None,
            None,
            Overlay::new(MemoryStore::default(), Default::default()),
        ),
    }
}

#[test]
fn original_sophia_errors_keep_strict_dry_run_reasons_and_pool_tuple_behavior() {
    let fixture: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_aevm_dry_run_diagnostics.json"
    )))
    .unwrap();
    let corpus: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-tx/tests/fixtures/erlang_sophia_code.json"
    )))
    .unwrap();
    let rows = corpus["decode"].as_array().unwrap();
    assert_eq!(rows.len(), 896);
    let inputs = rows
        .iter()
        .map(|r| &r["bytes"])
        .chain(fixture["extra"].as_array().unwrap());
    let mut digest = Vec::new();
    let mut errors = 0;
    for (i, input) in inputs.enumerate() {
        let bytes = hex::decode(input.as_str().unwrap()).unwrap();
        let result = aevm_chain::decode_code(&bytes, &mut Budget::new(Default::default()));
        if i < rows.len() && !rows[i]["result"].is_null() {
            result.unwrap();
            continue;
        }
        let Err(Runtime::Native(native)) = result else {
            panic!("expected native failure at {i}")
        };
        let output = output(native);
        let rendered =
            response::body(&output, Profile::Internal, false, None, Default::default()).unwrap();
        let reason = rendered["results"][0]["reason"].as_str().unwrap();
        assert_eq!(rendered["results"][0]["type"], "contract_call");
        assert_eq!(rendered["results"][0]["result"], "error");
        assert_eq!(
            response::pool_check(&output).unwrap(),
            json!({"reason":"Internal server error"})
        );
        if let Some(expected) = fixture["examples"].get(i.to_string()) {
            assert_eq!(expected, reason, "row {i}");
        }
        // Bind every byte of each original HTTP reason in source order.
        digest.extend((i as u32).to_be_bytes());
        digest.extend((reason.len() as u32).to_be_bytes());
        digest.extend(reason.as_bytes());
        errors += 1;
    }
    assert_eq!(errors, 684);
    assert_eq!(
        hex::encode(ae_crypto::sha256(&digest).0),
        fixture["diagnostics_sha256"]
    );
}

#[test]
fn contract_code_projection_bounds_nodes_bytes_and_depth_and_keeps_stops_operational() {
    let bytes = hex::decode("c5460180c0c0").unwrap();
    let Err(Runtime::Native(native)) =
        aevm_chain::decode_code(&bytes, &mut Budget::new(Default::default()))
    else {
        panic!()
    };
    let output = output(native);
    let failure = output.results[0].result.as_ref().unwrap_err();
    for limits in [
        ae_vm_fate::Limits {
            max_bytes: 1,
            ..Default::default()
        },
        ae_vm_fate::Limits {
            max_nodes: 1,
            ..Default::default()
        },
        ae_vm_fate::Limits {
            max_depth: 1,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            response::reason(failure, limits),
            Err(Error::Capacity | Error::Diagnostic(ae_vm_fate::Error::ResourceLimit))
        ));
    }
    assert_eq!(
        response::reason(failure, Default::default()).unwrap(),
        "Internal error:\n  {error,{illegal_field,byte_code,binary,[],binary,[]}}\n"
    );
    for stop in [Stop::Interrupted, Stop::ResourceLimit] {
        let failure: batch::Failure = batch::Failure::Transaction(Box::new(
            transactions::Error::Aevm(Box::new(Fault::Runtime(Runtime::Stop(stop)))),
        ));
        assert!(failure.is_operational() && !failure.is_native());
        assert!(decoder(&failure).is_none());
    }
}
