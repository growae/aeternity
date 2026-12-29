use ae_execution::transactions;
use ae_types::AccountPublicKey;
use serde_json::{Value as J, json};

pub(super) fn event(e: &transactions::batch::Event) -> J {
    use ae_execution::aevm_chain::{EnvironmentEvent, EventContext};
    use ae_execution::fate_chain::TransferEvent;
    use ae_execution::{Event as P, contracts::Event as C, transactions::Event as E};
    use ae_tx::CanonicalTransaction;
    use num_bigint::{BigInt, Sign};
    let tx = hex::encode(e.transaction_hash.0);
    let ty = e.transaction_type.native_name();
    let (account, value, debit, info) = match &e.value {
        E::Primitive(P::Spend { from, to, amount })
        | E::Contract(C::Aevm(EnvironmentEvent {
            event: P::Spend { from, to, amount },
            context: EventContext::None,
        })) => {
            let value = BigInt::from_bytes_be(Sign::Plus, amount.as_bytes());
            return json!([
                tx,
                ty,
                "Spend.amount",
                hex::encode(from.0),
                hex::encode(to.0),
                value.to_string()
            ]);
        }
        E::Primitive(P::FeeDebit { account, amount })
        | E::Contract(C::Aevm(EnvironmentEvent {
            event: P::FeeDebit { account, amount },
            context: EventContext::None,
        })) => (*account, amount, true, "Chain.fee"),
        E::Primitive(P::OracleQueryFee { account, amount }) => {
            (*account, amount, false, "Oracle.queryfee")
        }
        E::Contract(C::Internal(TransferEvent::Delta {
            account,
            amount,
            debit,
        })) => (*account, amount, *debit, "Spend.amount"),
        E::Contract(C::Internal(TransferEvent::InternalCall(spend))) => {
            let label = std::str::from_utf8(spend.payload()).unwrap();
            return json!([tx, ty, label, hex::encode(spend.encode())]);
        }
        E::Contract(C::Internal(TransferEvent::OracleCall { info, transaction })) => {
            return json!([tx, ty, info, hex::encode(transaction.encode())]);
        }
        E::Contract(C::Internal(TransferEvent::OracleDelta {
            info,
            account,
            amount,
            debit,
        })) => (*account, amount, *debit, *info),
        E::Primitive(P::NameDebit { account, amount }) => (*account, amount, true, "Name.lock"),
        E::Primitive(P::NameRefund { account, amount }) => (*account, amount, false, "Name.refund"),
        E::Primitive(P::NameFeeLocked { amount }) => {
            (AccountPublicKey::ZERO, amount, false, "Chain.lock")
        }
        E::Primitive(P::ContractDelta {
            account,
            amount,
            debit,
            info,
        })
        | E::Contract(C::Aevm(EnvironmentEvent {
            event:
                P::ContractDelta {
                    account,
                    amount,
                    debit,
                    info,
                },
            context: EventContext::None,
        }))
        | E::Contract(C::Delta {
            account,
            amount,
            debit,
            info,
        }) => (*account, amount, *debit, *info),
        E::Channel {
            channel,
            transaction_hash,
            transaction_type,
        } => {
            assert_eq!(transaction_hash, &e.transaction_hash);
            assert_eq!(transaction_type, &e.transaction_type);
            return json!([tx, ty, "channel", hex::encode(channel)]);
        }
        other => panic!("unexpected body event {other:?}"),
    };
    let n = BigInt::from_bytes_be(
        if debit { Sign::Minus } else { Sign::Plus },
        value.as_bytes(),
    );
    json!([tx, ty, info, hex::encode(account.0), n.to_string()])
}
