// aec_jobs_queues and the three aehttp dispatchers at fa2a6d7.
// Reuse the existing jobs0.9.0-derived FIFO/lease engine. HTTP reads have
// their own application owner; importer resources and WebSocket jobs differ.
use super::{
    Config,
    response::{Operation, Response},
};
use crate::channels::websocket::jobs::{Error, Lease};
pub(super) use crate::channels::websocket::jobs::{Handle, Owner, Policy};
use crate::{configuration::resolution::Resolved, runtime};

pub(crate) fn resolve(resolved: &Resolved<'_>) -> Result<Policy, Error> {
    let policy = Policy::resolve_named(resolved, "http_read")?;
    // Validate operational representation before application storage/binding,
    // just as the existing channel queue does. No task is started here.
    Owner::new(policy.clone(), Default::default())?;
    Ok(policy)
}

pub(super) fn is_read(operation: &Operation) -> bool {
    match operation {
        Operation::Rosetta(operation) => !operation.update(),
        Operation::Internal { operation, .. } => matches!(
            operation,
            super::internal::Operation::NetworkStatus | super::internal::Operation::ChannelCount
        ),
        // GetAccountByPubkeyAndHash falls through to http_update in
        // aehttp_dispatch_ext. The importer still serves a committed read.
        Operation::Accounts {
            operation: super::accounts::Operation::Hash { .. },
            ..
        } => false,
        Operation::GasPrices { .. }
        | Operation::ChainEnds { .. }
        | Operation::Parameters
        | Operation::Settings
        | Operation::Hyperchain(_)
        | Operation::Channels { .. }
        | Operation::Names { .. }
        | Operation::Oracles { .. }
        | Operation::Contracts { .. }
        | Operation::Accounts { .. }
        | Operation::PendingKey
        | Operation::Current { .. }
        | Operation::SyncStatus { .. }
        | Operation::PeerPublicKey
        | Operation::Status { .. }
        | Operation::Blocks { .. }
        | Operation::Transactions { .. } => true,
        Operation::Specification
        | Operation::TokenSupply { .. }
        | Operation::PostKeyBlock { .. }
        | Operation::DeleteTransaction(_)
        | Operation::CheckTransaction { .. }
        | Operation::Construction { .. }
        | Operation::DryRun { .. }
        | Operation::Currency
        | Operation::PostTransaction { .. } => false,
    }
}

pub(super) fn failure(error: Error) -> Response {
    match error {
        // Native jobs:ask returns {error,timeout}, which the wrapper raises as
        // {rejected,timeout}. It is overload, unlike when_stable timeout.
        Error::Rejected | Error::Timeout | Error::Capacity => Response::unavailable(true),
        Error::Closed => Response::unavailable(false),
        Error::Configuration => Response::internal(),
    }
}

pub(super) async fn admit(
    handle: &Handle,
    parent: &runtime::Handle,
    config: &Config,
) -> Result<Lease, Response> {
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    let metrics = metrics::Binding::for_parent(parent, metrics::Queue::Read);
    let lease = tokio::time::timeout(config.timeout, metrics::ask(handle, metrics.as_ref()))
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(failure)?;
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    #[cfg(feature = "test-support")]
    config.read_probe.after_admit().await;
    Ok(lease)
}

pub(crate) mod metrics;
pub(crate) mod update;

#[cfg(test)]
mod tests;
