// aesc_fsm request_signing/has_my_signature, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use ae_execution::channels::state::Signed;
use ae_protocol::{NetworkProfile, Protocol};
use ae_tx::{SignaturePayload, Wrapper, channels::Update};
use ae_types::{AccountPublicKey, work::Control};
use std::sync::Arc;

pub mod abort;

pub const MAX_BYTES: usize = 1 << 20;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Cancelled,
    ClientDisconnected,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Unsigned,
    Signed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Deliver,
    Automatic,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Send,
    Defer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tag {
    Create,
    FundingCreated,
    Deposit,
    DepositCreated,
    Withdraw,
    WithdrawCreated,
    SnapshotSolo,
    // Legacy WebSocket alias emits snapshot_tx, which never matches the
    // FSM's snapshot_solo_tx request but still enters its normal event flow.
    SnapshotLegacy,
    Shutdown,
    ShutdownAck,
    Update,
    UpdateAck,
    Slash,
    CloseSolo,
    Settle,
    ForceProgress,
}
impl Tag {
    pub const ALL: [Self; 16] = [
        Self::Create,
        Self::FundingCreated,
        Self::Deposit,
        Self::DepositCreated,
        Self::Withdraw,
        Self::WithdrawCreated,
        Self::SnapshotSolo,
        Self::SnapshotLegacy,
        Self::Shutdown,
        Self::ShutdownAck,
        Self::Update,
        Self::UpdateAck,
        Self::Slash,
        Self::CloseSolo,
        Self::Settle,
        Self::ForceProgress,
    ];
    pub fn name(self) -> &'static str {
        match self {
            Self::Create => "create_tx",
            Self::FundingCreated => "funding_created",
            Self::Deposit => "deposit_tx",
            Self::DepositCreated => "deposit_created",
            Self::Withdraw => "withdraw_tx",
            Self::WithdrawCreated => "withdraw_created",
            Self::SnapshotSolo => "snapshot_solo_tx",
            Self::SnapshotLegacy => "snapshot_tx",
            Self::Shutdown => "shutdown",
            Self::ShutdownAck => "shutdown_ack",
            Self::Update => "update",
            Self::UpdateAck => "update_ack",
            Self::Slash => "slash_tx",
            Self::CloseSolo => "close_solo_tx",
            Self::Settle => "settle_tx",
            Self::ForceProgress => "force_progress_tx",
        }
    }
}
pub fn decide(
    source: Source,
    client_connected: bool,
    has_handler: bool,
    has_signature: impl FnOnce() -> Result<bool, Error>,
) -> Result<Action, Error> {
    if source == Source::Unsigned && !client_connected {
        return Err(Error::ClientDisconnected);
    }
    if has_handler {
        return Ok(Action::Deliver);
    }
    if has_signature()? {
        Ok(Action::Automatic)
    } else {
        Err(Error::ClientDisconnected)
    }
}

pub fn transaction_weight(signed: &Signed) -> Result<usize, Error> {
    if signed.transaction().layers().len() > 64 {
        return Err(Error::Capacity);
    }
    signed
        .signatures()
        .len()
        .checked_mul(66)
        .and_then(|n| n.checked_add(signed.transaction().view().wire_size()))
        .filter(|n| *n <= MAX_BYTES)
        .ok_or(Error::Capacity)
}
// This is presence, not GA authorization: a matching outer GA owner suffices.
// Stop at a non-GA wrapper (including paying-for), just like the native helper.
pub fn has_my_signature(
    me: AccountPublicKey,
    signed: &Signed,
    network: &NetworkProfile,
    protocol: Protocol,
    control: Option<&Control>,
) -> Result<bool, Error> {
    transaction_weight(signed)?;
    let check = || {
        if control.is_some_and(|c| c.check().is_err()) {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    };
    let mut view = signed.transaction().view();
    let mut signatures = signed.signatures();
    while let Some(layer) = view.layer() {
        check()?;
        let Wrapper::GaMeta(meta) = layer.wrapper() else {
            break;
        };
        if meta.account == me {
            return Ok(true);
        }
        signatures = layer.inner_signatures();
        view = view.inner().expect("layer has inner transaction");
    }
    check()?;
    let payload = SignaturePayload::new(&view.encode(), network, protocol);
    for signature in signatures {
        check()?;
        if payload.verify(&me, signature) {
            return Ok(true);
        }
    }
    check()?;
    Ok(false)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub tag: Tag,
    signed: Arc<Signed>,
    signed_bytes: Arc<[u8]>,
    updates: Arc<[Update]>,
    block_hash: [u8; 32],
    weight: usize,
}
impl Request {
    pub fn new(
        tag: Tag,
        signed: &Signed,
        updates: &[Update],
        block_hash: [u8; 32],
    ) -> Result<Arc<Self>, Error> {
        let mut weight = transaction_weight(signed)?
            .checked_mul(2)
            .ok_or(Error::Capacity)?;
        if updates.len() > 1024 {
            return Err(Error::Capacity);
        }
        for update in updates {
            let mut add = |n: usize| -> Result<(), Error> {
                weight = weight
                    .checked_add(n.checked_mul(2).ok_or(Error::Capacity)?)
                    .filter(|n| *n <= MAX_BYTES - 512)
                    .ok_or(Error::Capacity)?;
                Ok(())
            };
            add(256)?;
            match update {
                Update::Transfer { amount, .. }
                | Update::Deposit { amount, .. }
                | Update::Withdraw { amount, .. } => add(amount.as_bytes().len())?,
                Update::CreateContract {
                    code,
                    deposit,
                    call_data,
                    ..
                } => {
                    add(code.len())?;
                    add(deposit.as_bytes().len())?;
                    add(call_data.len())?;
                }
                Update::CallContract {
                    abi_version,
                    amount,
                    gas,
                    gas_price,
                    call_data,
                    call_stack,
                    ..
                } => {
                    for n in [abi_version, amount, gas, gas_price] {
                        add(n.as_bytes().len())?;
                    }
                    add(call_data.len())?;
                    if call_stack.len() > 1024 {
                        return Err(Error::Capacity);
                    }
                    for n in call_stack {
                        add(n.as_bytes().len() + 32)?;
                    }
                }
                Update::Meta { data } => add(data.len())?,
            }
        }
        if weight > MAX_BYTES - 512 {
            return Err(Error::Capacity);
        }
        let raw = signed.encode();
        if raw.len() > MAX_BYTES - 512 {
            return Err(Error::Capacity);
        }
        Ok(Arc::new(Self {
            tag,
            signed: Arc::new(signed.clone()),
            signed_bytes: raw.into(),
            updates: updates.into(),
            block_hash,
            weight,
        }))
    }
    pub fn signed(&self) -> &Arc<Signed> {
        &self.signed
    }
    pub fn signed_bytes(&self) -> &[u8] {
        &self.signed_bytes
    }
    pub fn updates(&self) -> &[Update] {
        &self.updates
    }
    pub fn block_hash(&self) -> &[u8; 32] {
        &self.block_hash
    }
    pub fn weight(&self) -> usize {
        self.weight
    }
}

#[cfg(test)]
mod tests;
