use super::*;
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_admin_mutations.json"
    ))
    .unwrap()
}
#[test]
fn admin_accepts_native_wire_families_and_historical_wrappers_without_rewriting_bytes() {
    let fixture = fixture();
    let rows = fixture["families"].as_array().unwrap();
    assert_eq!(rows.len(), 31);
    for row in rows {
        for force in [false, true] {
            let decoded = admission::decode(Operation::Push {
                encoded: row["encoded"].as_str().unwrap().into(),
                force,
            });
            let admission::Decoded::Push {
                transaction,
                force: actual,
            } = decoded.unwrap_or_else(|e| panic!("{}: {e:?}", row["name"]))
            else {
                panic!("unexpected operation");
            };
            assert_eq!(actual, force);
            assert_eq!(
                hex::encode(transaction.encode()),
                row["canonical"],
                "{}",
                row["name"]
            );
            assert_eq!(
                hex::encode(transaction.hash().0),
                row["hash"],
                "{}",
                row["name"]
            );
        }
    }
}
fn failure(reason: &str) -> worker::Error {
    use ae_mempool::pool::Error as E;
    worker::Error::Service(Failure::Policy(match reason {
        "already_known" => E::AlreadyKnown,
        "already_accepted" => E::AlreadyAccepted,
        "not_found" => E::NotFound,
        "no_origin" => E::NoOrigin,
        "nonce_too_low" => E::NonceTooLow,
        "nonce_too_high" => E::NonceTooHigh,
        "generalized_account_cant_sign_non_meta_tx" => E::GeneralizedAccount,
        "too_much_gas_for_auth_function" => E::TooMuchAuthGas,
        "invalid_at_protocol" => E::InvalidAtProtocol,
        "signature_check_failed" => {
            E::Signature(ae_execution::transactions::SignatureError::CheckFailed)
        }
        "too_low_fee" => E::TooLowFee,
        "too_low_gas_price" => E::TooLowGasPrice,
        "too_low_gas_price_for_miner" => E::TooLowMinerGasPrice,
        "account_is_not_payable" => E::NotPayable,
        "could_not_resolve_recipient" => E::UnresolvedRecipient,
        "ttl_expired" => E::TtlExpired,
        _ => panic!("unknown native policy reason"),
    }))
}
#[test]
fn mutation_decoding_canonical_hashes_and_outcomes_match_original_handlers() {
    let fixture = fixture();
    for row in fixture["cases"].as_array().unwrap() {
        let asset = fixture["assets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == row["asset"])
            .unwrap();
        let response = if row["kind"] == "delete" {
            match row["error"].as_str() {
                Some(error) => Response::failure(failure(error)),
                None => admission::deleted(),
            }
        } else {
            let operation = Operation::Push {
                encoded: asset["encoded"].as_str().unwrap().into(),
                force: row["force"].as_bool().unwrap(),
            };
            match admission::decode(operation) {
                Err(response) => {
                    assert_eq!(row["kind"], "decode");
                    response
                }
                Ok(admission::Decoded::Push { transaction, force }) => {
                    assert_eq!(row["kind"], "push");
                    assert_eq!(force, row["force"].as_bool().unwrap());
                    assert_eq!(hex::encode(transaction.encode()), asset["canonical"]);
                    assert_eq!(hex::encode(transaction.hash().0), asset["hash"]);
                    match row["error"].as_str() {
                        Some(error) => admission::push_failure(failure(error)),
                        None => admission::pushed(),
                    }
                }
                _ => panic!("unexpected decoded operation"),
            }
        };
        assert_eq!(
            u8::from(!response.success),
            row["exit_code"].as_u64().unwrap() as u8,
            "case {}",
            row["id"]
        );
        assert_eq!(
            response.text,
            row[if response.success { "stdout" } else { "stderr" }]
                .as_str()
                .unwrap(),
            "case {}",
            row["id"]
        );
        assert_eq!(row[if response.success { "stderr" } else { "stdout" }], "");
    }
}
#[test]
fn force_boolean_and_inline_selection_match_locked_native_parser() {
    let fixture = fixture();
    for row in fixture["parser"].as_array().unwrap() {
        let arguments = row["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        let request = Request::parse(arguments).unwrap();
        assert_eq!(
            request.timeout.as_millis(),
            row["options"]["timeout"].as_u64().unwrap() as u128
        );
        match request.operation {
            Operation::Push { encoded, force } => {
                assert_eq!(encoded, row["options"]["tx"]);
                assert_eq!(force, row["options"]["force"]);
            }
            Operation::Size(show) => {
                assert_eq!(show, Selection::Visited);
                assert_eq!(row["options"]["show"], "visited");
            }
            _ => panic!("unexpected parser case"),
        }
    }
}
#[test]
fn transaction_resource_limits_and_unknown_outcomes_are_not_policy_rejections() {
    let encoded = api::encode(ApiType::Transaction, &vec![0; (8 << 20) + 1]);
    let result = admission::decode(Operation::Push {
        encoded,
        force: true,
    });
    assert!(
        matches!(result, Err(Response { success: false, ref text }) if text == "Transaction decoding limit reached\n")
    );
    for push in [false, true] {
        for error in [
            worker::Error::Disconnected,
            worker::Error::Panicked,
            worker::Error::Timeout,
        ] {
            assert_eq!(
                admission::mutation_failure(error, push).text,
                "Admin command failed; transaction outcome is unknown\n"
            );
        }
    }
    assert!(
        !admission::mutation_failure(failure("already_known"), true)
            .text
            .contains("unknown")
    );
    for command in ["inspect", "delete"] {
        assert!(
            Request::parse(vec![
                "tx_pool".into(),
                command.into(),
                format!("th_{}", "1".repeat(4096))
            ])
            .is_err()
        );
    }
}
