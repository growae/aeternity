// aesc_fsm:is_onchain_tx_malicious / apply_non_malicious_txs_, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{state::Signed, unilateral};
use ae_tx::{TransactionKind, TransactionLeaf, Wrapper, channels::Operation};
use ae_types::Unsigned;

#[derive(Debug)]
pub enum Error<E> {
    NativeException,
    Payload(super::Error),
    Backend(E),
}
#[derive(Debug)]
pub enum Plan<'a> {
    Keep,
    Force(&'a ae_tx::channels::Update),
    Malicious,
}
pub fn malicious(kind: TransactionKind, observed: &Unsigned, latest: &Unsigned) -> bool {
    match kind {
        TransactionKind::ChannelCloseSolo => observed < latest,
        TransactionKind::ChannelForceProgress => observed < &latest.add(&1.into()),
        _ => false,
    }
}
// History has already selected confirmed transactions for this channel. The
// caller supplies the close-solo channel round at that transaction's block,
// not the current channel round. Native innermost_tx unwraps GA only.
pub fn plan<'a, E>(
    signed: &'a Signed,
    latest: &Unsigned,
    limits: unilateral::Limits,
    historical_round: impl FnOnce([u8; 32]) -> Result<Unsigned, E>,
) -> Result<Plan<'a>, Error<E>> {
    if signed
        .transaction()
        .layers()
        .iter()
        .any(|l| !matches!(l.wrapper(), Wrapper::GaMeta(_)))
    {
        return Err(Error::NativeException);
    }
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        return Err(Error::NativeException);
    };
    let round = match tx.operation() {
        Operation::Create { .. } => 1.into(),
        Operation::Deposit { round, .. }
        | Operation::Withdraw { round, .. }
        | Operation::SetDelegates { round, .. }
        | Operation::ForceProgress { round, .. } => round.clone(),
        Operation::Offchain { .. } => tx.nonce().clone(),
        Operation::CloseSolo { channel, .. } => {
            historical_round(*channel).map_err(Error::Backend)?
        }
        Operation::SnapshotSolo { payload, .. } => {
            let payload = unilateral::deserialize(payload, limits, None)
                .map_err(|e| match e {
                    super::Error::Codec(ref codec) if codec.is_operational() => Error::Payload(e),
                    _ => Error::NativeException,
                })?
                .ok_or(Error::NativeException)?;
            unilateral::state(&payload).1.clone()
        }
        // Native calls Mod:round even for types that do not implement it.
        Operation::CloseMutual { .. } | Operation::Slash { .. } | Operation::Settle { .. } => {
            return Err(Error::NativeException);
        }
    };
    if malicious(tx.kind(), &round, latest) {
        Ok(Plan::Malicious)
    } else if let Operation::ForceProgress { update, .. } = tx.operation() {
        Ok(Plan::Force(update))
    } else {
        Ok(Plan::Keep)
    }
}
