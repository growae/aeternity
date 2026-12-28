use ae_execution::transactions;
use ae_types::AccountPublicKey;
use serde_json::{Value as J, json};

pub(super) fn event(e: &transactions::batch::Event) -> J {
    use ae_execution::{Event as P, contracts::Event as C, transactions::Event as E};
    use num_bigint::{BigInt, Sign};
    let tx = hex::encode(e.transaction_hash.0);
    let ty = e.transaction_type.native_name();
    let (account, value, debit, info) = match &e.value {
        E::Primitive(P::Spend { from, to, amount }) => {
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
        E::Primitive(P::FeeDebit { account, amount }) => (*account, amount, true, "Chain.fee"),
        E::Primitive(P::OracleQueryFee { account, amount }) => {
            (*account, amount, false, "Oracle.queryfee")
        }
        E::Primitive(P::NameDebit { account, amount }) => (*account, amount, true, "Name.lock"),
        E::Primitive(P::NameFeeLocked { amount }) => {
            (AccountPublicKey::ZERO, amount, false, "Chain.lock")
        }
        E::Primitive(P::ContractDelta {
            account,
            amount,
            debit,
            info,
        })
        | E::Contract(C::Delta {
            account,
            amount,
            debit,
            info,
        }) => (*account, amount, *debit, *info),
        other => panic!("unexpected body event {other:?}"),
    };
    let n = BigInt::from_bytes_be(
        if debit { Sign::Minus } else { Sign::Plus },
        value.as_bytes(),
    );
    json!([tx, ty, info, hex::encode(account.0), n.to_string()])
}
