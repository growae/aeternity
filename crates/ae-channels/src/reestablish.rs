// aesc_fsm check_reestablish_msg/check_reestablish_ack_msg, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{
    funding::exchange::Decode,
    noise::Role,
    opening::{Depth, Preference},
};
use ae_execution::channels::state::{self, Signed, State};
use ae_tx::{TransactionKind, Wrapper};
use ae_types::{Hash256, Unsigned};

#[derive(Debug)]
pub enum Error<E> {
    Native(&'static str),
    // Native acknowledgement decoding and missing-channel matches raise;
    // incoming request decoding instead returns invalid_reestablish.
    Decode(ae_tx::Error),
    NativeException,
    Backend(E),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Location {
    Confirmed,
    Pool,
    Missing,
}
// The node implements these reads and historical authentication against one
// bounded snapshot. Native lookup order is part of the public wire behavior.
pub trait Context {
    type Error;
    type Channel;
    fn genesis(&mut self) -> Result<[u8; 32], Self::Error>;
    fn channel(&mut self, id: [u8; 32]) -> Result<Option<Self::Channel>, Self::Error>;
    fn authenticate(
        &mut self,
        id: [u8; 32],
        channel: &Self::Channel,
        signed: &Signed,
    ) -> Result<bool, Self::Error>;
    fn location(&mut self, hash: Hash256) -> Result<Location, Self::Error>;
}
pub struct Message<'a> {
    pub chain: &'a [u8],
    pub channel: &'a [u8],
    pub transaction: &'a [u8],
}
pub struct Checked<C> {
    pub channel: C,
    pub minimum_depth: Option<Depth>,
}
fn decode(bytes: &[u8], limits: Decode<'_>) -> Result<Signed, ae_tx::Error> {
    Signed::decode_with_state_config(bytes, limits.transaction, limits.state)
}
pub fn offchain(signed: &Signed) -> bool {
    let mut tx = signed.transaction().view();
    while matches!(tx.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
        tx = tx.inner().expect("GA inner");
    }
    tx.kind() == TransactionKind::ChannelOffchain
}
pub fn incoming<C: Context>(
    context: &mut C,
    message: Message<'_>,
    state: &State,
    limits: Decode<'_>,
) -> Result<Checked<C::Channel>, Error<C::Error>> {
    if message.chain != context.genesis().map_err(Error::Backend)? {
        return Err(Error::Native("chain_hash_mismatch"));
    }
    let id = message
        .channel
        .try_into()
        .map_err(|_| Error::Native("not_found"))?;
    let channel = context
        .channel(id)
        .map_err(Error::Backend)?
        .ok_or(Error::Native("not_found"))?;
    let signed =
        decode(message.transaction, limits).map_err(|_| Error::Native("invalid_reestablish"))?;
    state.check_reestablish(&signed).map_err(|e| match e {
        state::Error::Rejected(reason) => Error::Native(reason),
        _ => Error::Native("invalid_reestablish"),
    })?;
    Ok(Checked {
        channel,
        minimum_depth: None,
    })
}
pub fn acknowledgement<C: Context>(
    context: &mut C,
    message: Message<'_>,
    expected_channel: [u8; 32],
    state: &State,
    preference: &Preference,
    limits: Decode<'_>,
) -> Result<Checked<C::Channel>, Error<C::Error>> {
    let signed = decode(message.transaction, limits).map_err(Error::Decode)?;
    if message.chain != context.genesis().map_err(Error::Backend)? {
        return Err(Error::Native("chain_hash_mismatch"));
    }
    if message.channel != expected_channel {
        return Err(Error::Native("channel_id_mismatch"));
    }
    let channel = context
        .channel(expected_channel)
        .map_err(Error::Backend)?
        .ok_or(Error::NativeException)?;
    if offchain(&signed) {
        if !context
            .authenticate(expected_channel, &channel, &signed)
            .map_err(Error::Backend)?
        {
            return Err(Error::Native("signatures_invalid"));
        }
    } else {
        match context.location(signed.hash()).map_err(Error::Backend)? {
            Location::Confirmed => (),
            Location::Pool => return Err(Error::Native("on_chain_transaction_in_mempool")),
            Location::Missing => return Err(Error::Native("on_chain_transaction_rejected")),
        }
    }
    let (_, old) = state.latest_signed().map_err(|_| Error::NativeException)?;
    if signed.encode() != old.encode() {
        return Err(Error::Native("offchain_state_mismatch"));
    }
    // Reestablish wire messages carry no depth fields. Native fills missing
    // local options even for an initiator with neither preference configured.
    Ok(Checked {
        channel,
        minimum_depth: preference.normalize(Role::Responder),
    })
}
// Restart history differs from live force-progress event handling. The native
// restart check rejects stale rounds, but does not reject every future round.
pub fn malicious(
    kind: TransactionKind,
    observed_round: &Unsigned,
    latest_round: &Unsigned,
) -> bool {
    match kind {
        TransactionKind::ChannelCloseSolo => observed_round < latest_round,
        TransactionKind::ChannelForceProgress => observed_round < &latest_round.add(&1.into()),
        _ => false,
    }
}
#[cfg(test)]
#[path = "reestablish/tests.rs"]
mod tests;
