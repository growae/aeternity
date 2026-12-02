// Owned funding-lock execution using the existing node's pinned state.
use super::{authentication, watch};
use crate::runtime;
use ae_chain::channel::execution::{self as chain, Transition};
use ae_channels::funding::exchange::{AsyncError, Exchange, Locked};
use ae_execution::channels::state::State;
use ae_tx::channels::Update;
use ae_types::work::Control;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

pub use chain::Limits;
#[derive(Debug)]
pub enum Error {
    Configuration,
    Capacity,
    Timeout,
    Genesis,
    Node(watch::Error),
    Execution(chain::Error),
}
pub(super) fn weight(limits: Limits) -> Result<usize, Error> {
    let s = limits.state;
    let tx = limits.transaction;
    if s.max_input_bytes > 16 << 20
        || s.max_work_bytes > 64 << 20
        || s.max_items > 65536
        || s.max_entries > 65536
        || s.max_depth > 128
        || s.max_key_bytes > 4096
        || tx.rlp.max_input_bytes > 1 << 20
        || tx.rlp.max_items > 8192
        || tx.rlp.max_depth > 64
        || tx.max_layers > 64
        || tx.max_total_bytes > 16 << 20
    {
        return Err(Error::Configuration);
    }
    let base = authentication::Limits {
        execution: limits.environment,
        transaction_bytes: tx.rlp.max_input_bytes,
    }
    .weight()
    .map_err(|_| Error::Configuration)?;
    s.max_input_bytes
        .checked_mul(4)
        .and_then(|n| n.checked_add(s.max_work_bytes))
        .and_then(|n| n.checked_add(base))
        .filter(|n| *n > 0 && *n <= 128 << 20)
        .ok_or(Error::Configuration)
}
struct Cancel(Control);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
// Bound allocations before cloning the peer's updates into an owned worker.
pub(super) fn bounded_updates(
    updates: &[Update],
    reserve: &ae_types::Unsigned,
    maximum: usize,
) -> bool {
    if updates.len() > 1024 || reserve.as_bytes().len() > 4096 {
        return false;
    }
    let mut bytes = reserve.as_bytes().len();
    let mut add = |n| {
        bytes = bytes.saturating_add(n);
        bytes <= maximum
    };
    for update in updates {
        if !add(std::mem::size_of::<Update>()) {
            return false;
        }
        let valid = match update {
            Update::Transfer { amount, .. }
            | Update::Deposit { amount, .. }
            | Update::Withdraw { amount, .. } => add(amount.as_bytes().len()),
            Update::CreateContract {
                code,
                deposit,
                call_data,
                ..
            } => add(code.len()) && add(deposit.as_bytes().len()) && add(call_data.len()),
            Update::CallContract {
                abi_version,
                amount,
                gas,
                gas_price,
                call_data,
                call_stack,
                ..
            } => {
                add(abi_version.as_bytes().len())
                    && add(amount.as_bytes().len())
                    && add(gas.as_bytes().len())
                    && add(gas_price.as_bytes().len())
                    && add(call_data.len())
                    && add(call_stack
                        .len()
                        .saturating_mul(std::mem::size_of::<ae_types::Unsigned>()))
                    && call_stack.iter().all(|n| add(n.as_bytes().len()))
            }
            Update::Meta { data } => add(data.len()),
        };
        if !valid {
            return false;
        }
    }
    bytes <= maximum
}
pub(super) fn preflight(
    exchange: &Exchange,
    temporary: &[u8],
    channel: &[u8],
    limits: Limits,
) -> Result<usize, AsyncError<Error>> {
    // Wrong phase and peer IDs win before any environment or ledger work.
    exchange
        .check_locked(temporary, channel)
        .map_err(AsyncError::Protocol)?;
    let weight = weight(limits).map_err(AsyncError::Execution)?;
    if let Some(pending) = exchange.pending() {
        if !bounded_updates(
            pending.updates(),
            &exchange
                .opening()
                .negotiation()
                .parameters()
                .channel_reserve,
            limits.transaction.rlp.max_input_bytes,
        ) {
            return Err(AsyncError::Execution(Error::Capacity));
        }
        pending
            .signed()
            .signatures()
            .len()
            .checked_mul(66)
            .and_then(|n| n.checked_add(pending.signed().transaction().view().wire_size()))
            .filter(|n| *n <= limits.transaction.rlp.max_input_bytes)
            .ok_or(AsyncError::Execution(Error::Capacity))?;
    }
    Ok(weight)
}
impl runtime::Handle {
    pub async fn receive_channel_funding_locked(
        &self,
        exchange: &mut Exchange,
        temporary: &[u8],
        channel: &[u8],
        limits: Limits,
        deadline: Instant,
    ) -> Result<(), AsyncError<Error>> {
        let weight = preflight(exchange, temporary, channel, limits)?;
        let genesis = *exchange.opening().negotiation().chain_hash();
        exchange
            .receive_locked_with(temporary, channel, |input| {
                self.execute_channel_locked(genesis, input, limits, weight, deadline)
            })
            .await
    }
    pub(super) async fn execute_channel_locked(
        &self,
        genesis: [u8; 32],
        input: Locked,
        limits: Limits,
        weight: usize,
        deadline: Instant,
    ) -> Result<State, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
        let execution = parent.information.channel_authentication.clone();
        if genesis != bound.identity.genesis.0 {
            return Err(Error::Genesis);
        }
        let importer = parent
            .importer()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let expected = Arc::downgrade(&importer);
        watch::live(&parent, &expected).map_err(Error::Node)?;
        let database = bound
            .database
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let work = timeout_at(deadline, importer.service_work_wait(weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let pending = work
            .submit(move || {
                if control.check().is_err() {
                    return Err(Error::Timeout);
                }
                let view = database
                    .view()
                    .map_err(|e| Error::Node(watch::Error::Storage(e)))?;
                chain::Runner {
                    identity: &bound.identity,
                    execution: &execution.execution,
                    block_gas_limit: &execution.gas_limit,
                    limits,
                    control: Some(&control),
                }
                .apply(
                    &view,
                    Transition {
                        state: &input.state,
                        signed: &input.signed,
                        updates: &input.updates,
                        block_hash: input.block_hash,
                        reserve: &input.reserve,
                    },
                )
                .map(|applied| applied.state)
                .map_err(Error::Execution)
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        result
    }
}
