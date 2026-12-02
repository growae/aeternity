// aesc_fsm check_tx_if_expected / check_update_ack_, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use ae_execution::channels::state::{Signed, State};
use ae_tx::{TransactionLeaf, TransactionRef, Wrapper, channels::Operation};
use ae_types::Unsigned;
pub mod flow;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    NotOffchain,
    NotDeposit,
    NotWithdraw,
    NotSettle,
    NotCloseMutual,
    ChannelId,
    WrongRound,
    StateHash,
    DifferentTransaction,
    MissingState,
    UndefinedCallback,
}
fn innermost(signed: &Signed) -> TransactionRef<'_> {
    let mut view = signed.transaction().view();
    while matches!(view.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
        view = view.inner().expect("GA inner transaction");
    }
    view
}
pub fn incoming(signed: &Signed, state: &State, channel: [u8; 32]) -> Result<(), Error> {
    if innermost(signed).layer().is_some() {
        return Err(Error::NotOffchain);
    }
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        return Err(Error::NotOffchain);
    };
    let Operation::Offchain {
        channel: actual, ..
    } = tx.operation()
    else {
        return Err(Error::NotOffchain);
    };
    if *actual != channel {
        return Err(Error::ChannelId);
    }
    if *tx.nonce()
        != state
            .latest_signed()
            .map_err(|_| Error::MissingState)?
            .0
            .add(&1.into())
    {
        return Err(Error::WrongRound);
    }
    Ok(())
}
pub fn expected(signed: &Signed, old: &Signed) -> Result<(), Error> {
    if innermost(signed).layer().is_some() {
        return Err(Error::UndefinedCallback);
    }
    let TransactionLeaf::Channel(old) = old.transaction().leaf() else {
        return Err(Error::NotOffchain);
    };
    let Operation::Offchain {
        channel: expected_channel,
        state_hash: expected_hash,
        ..
    } = old.operation()
    else {
        return Err(Error::NotOffchain);
    };
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        return Err(Error::NotOffchain);
    };
    let (channel, round, hash) = match tx.operation() {
        Operation::Offchain {
            channel,
            state_hash,
            ..
        } => (
            *channel,
            Some(tx.nonce().clone()),
            Some(state_hash.as_slice()),
        ),
        Operation::Deposit {
            channel,
            round,
            state_hash,
            ..
        }
        | Operation::Withdraw {
            channel,
            round,
            state_hash,
            ..
        } => (*channel, Some(round.clone()), Some(state_hash.as_slice())),
        Operation::SetDelegates {
            channel,
            round,
            state_hash,
            ..
        }
        | Operation::ForceProgress {
            channel,
            round,
            state_hash,
            ..
        } => (*channel, Some(round.clone()), Some(state_hash.as_slice())),
        Operation::CloseMutual { channel, .. } | Operation::Settle { channel, .. } => {
            (*channel, None, None)
        }
        Operation::Create {
            initiator,
            responder,
            state_hash,
            ..
        } => (
            ae_state::channels::channel_id(
                *initiator,
                ae_state::channels::Nonce::Number(tx.nonce()),
                *responder,
            )
            .0,
            Some(Unsigned::from(1)),
            Some(state_hash.as_slice()),
        ),
        _ => return Err(Error::NotOffchain),
    };
    if channel != *expected_channel {
        return Err(Error::ChannelId);
    }
    if round.is_some_and(|round| &round != old.nonce()) {
        return Err(Error::WrongRound);
    }
    if hash.is_some_and(|hash| hash != expected_hash) {
        return Err(Error::StateHash);
    }
    if !matches!(tx.operation(), Operation::Offchain { .. }) {
        return Err(Error::NotOffchain);
    }
    Ok(())
}
pub fn acknowledgement(signed: &Signed, half_signed: &Signed) -> Result<(), Error> {
    if innermost(signed).encode() != innermost(half_signed).encode() {
        return Err(Error::DifferentTransaction);
    }
    Ok(())
}
impl Error {
    pub fn native(self) -> &'static str {
        match self {
            Self::NotDeposit => "not_deposit_tx",
            Self::NotWithdraw => "not_withdraw_tx",
            Self::NotSettle => "not_settle_tx",
            Self::NotCloseMutual => "not_close_mutual_tx",
            Self::NotOffchain => "not_offchain_tx",
            Self::ChannelId => "different_channel_id",
            Self::WrongRound => "wrong_round",
            Self::StateHash => "bad_state_hash",
            Self::DifferentTransaction => "different_tx",
            Self::MissingState => "missing_signed_state",
            Self::UndefinedCallback => "undef",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(n: u8) -> ae_types::AccountPublicKey {
        let mut seed = [0; 32];
        seed[31] = n;
        ae_crypto::Ed25519SecretKey::from_seed(&seed).public_key()
    }
    fn meta(signed: Signed, n: u8) -> Signed {
        let tx = signed.transaction().clone().wrap(
            ae_tx::Wrapper::GaMeta(ae_tx::GaMeta {
                account: key(n),
                auth_data: b"not executed".to_vec(),
                abi_version: 3.into(),
                fee: 1.into(),
                gas: 0.into(),
                gas_price: 1.into(),
                ttl: None,
            }),
            signed.signatures().to_vec(),
        );
        Signed::new(tx, vec![])
    }
    fn payer(signed: Signed, count: u8) -> Signed {
        let tx = signed.transaction().clone().wrap(
            ae_tx::Wrapper::PayingFor(ae_tx::PayingFor {
                payer: key(3),
                nonce: 1.into(),
                fee: 1.into(),
            }),
            signed.signatures().to_vec(),
        );
        Signed::new(
            tx,
            (1..=count)
                .map(|n| {
                    let mut bytes = [0; 64];
                    bytes[63] = n;
                    ae_types::Signature(bytes)
                })
                .collect(),
        )
    }
    #[test]
    fn native_field_order_acknowledgements_and_authentication_counts_match() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_offchain_updates.json"
        ))
        .unwrap();
        let rows = fixture["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 192);
        for row in rows {
            let decode = |name: &str| {
                Signed::decode(&hex::decode(row[name].as_str().unwrap()).unwrap()).unwrap()
            };
            let raw = hex::decode(row["new"].as_str().unwrap()).unwrap();
            let new = if matches!(row["wrapper"].as_str(), Some("payer" | "ga_payer")) {
                // Native construction/serialization permits this object; native
                // deserialization rejects sponsorship of off-chain transactions.
                assert!(matches!(
                    Signed::decode(&raw),
                    Err(ae_tx::Error::NotAllowedToPayFor(
                        ae_tx::TransactionKind::ChannelOffchain
                    ))
                ));
                let base = rows
                    .iter()
                    .find(|r| {
                        r["old_kind"] == row["old_kind"]
                            && r["kind"] == row["kind"]
                            && r["bits"] == row["bits"]
                            && r["signatures"] == row["signatures"]
                            && r["wrapper"] == "none"
                    })
                    .unwrap();
                let signed =
                    Signed::decode(&hex::decode(base["new"].as_str().unwrap()).unwrap()).unwrap();
                if row["wrapper"] == "payer" {
                    payer(signed, 1)
                } else {
                    meta(payer(meta(signed, 1), 2), 2)
                }
            } else {
                decode("new")
            };
            assert_eq!(new.encode(), raw);
            let old = decode("old");
            assert_eq!(
                expected(&new, &old).map_or_else(Error::native, |_| "ok"),
                row["expected"].as_str().unwrap(),
                "{row}"
            );
            assert_eq!(
                acknowledgement(&new, &old).map_or_else(Error::native, |_| "ok"),
                row["ack"].as_str().unwrap(),
                "{row}"
            );
            assert_eq!(
                ae_execution::channels::authentication::authentication_count(&new) as u64,
                row["authentications"].as_u64().unwrap(),
                "{row}"
            );
        }
    }
}
