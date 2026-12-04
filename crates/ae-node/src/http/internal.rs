// aehttp_dispatch_int internal GET operations, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, post, response::Response};
use crate::runtime;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Operation {
    NodePublicKey,
    Crash,
    Commitment,
    PeerCount,
    Peers,
    Beneficiary,
    PendingTransactions,
    NetworkStatus,
    ChannelCount,
}
impl Operation {
    pub const ALL: [Self; 9] = [
        Self::NodePublicKey,
        Self::Crash,
        Self::Commitment,
        Self::PeerCount,
        Self::Peers,
        Self::Beneficiary,
        Self::PendingTransactions,
        Self::NetworkStatus,
        Self::ChannelCount,
    ];
    pub fn available(self, v3: bool) -> bool {
        self != Self::PeerCount || v3
    }
    pub fn debug(self) -> bool {
        self.tags().contains(&"debug")
    }
    pub fn id(self) -> &'static str {
        match self {
            Self::NodePublicKey => "GetNodePubkey",
            Self::Crash => "GetCrashRequest",
            Self::Commitment => "GetCommitmentId",
            Self::PeerCount => "GetPeerCount",
            Self::Peers => "GetPeers",
            Self::Beneficiary => "GetNodeBeneficiary",
            Self::PendingTransactions => "GetPendingTransactions",
            Self::NetworkStatus => "GetNetworkStatus",
            Self::ChannelCount => "GetChannelsFsmCount",
        }
    }
    pub fn path(self) -> &'static str {
        match self {
            Self::NodePublicKey => "/debug/accounts/node",
            Self::Crash => "/debug/crash",
            Self::Commitment => "/debug/names/commitment-id",
            Self::PeerCount => "/node/operator/peers/count",
            Self::Peers => "/debug/peers",
            Self::Beneficiary => "/debug/accounts/beneficiary",
            Self::PendingTransactions => "/debug/transactions/pending",
            Self::NetworkStatus => "/debug/network",
            Self::ChannelCount => "/debug/channels/fsm-count",
        }
    }
    pub fn tags(self) -> &'static [&'static str] {
        match self {
            Self::NodePublicKey
            | Self::Peers
            | Self::Beneficiary
            | Self::NetworkStatus
            | Self::ChannelCount => &["internal", "node_info", "debug"],
            Self::Crash => &["internal", "debug"],
            Self::Commitment => &["internal", "name_service", "debug"],
            Self::PeerCount => &["internal", "node-operator"],
            Self::PendingTransactions => &["internal", "transaction", "debug"],
        }
    }
}

pub(super) fn finish(
    operation: Operation,
    v3: bool,
    strings: bool,
    response: Response,
) -> Response {
    finish_named(operation.id(), v3, strings, response)
}
pub(super) fn finish_named(id: &str, v3: bool, strings: bool, response: Response) -> Response {
    let Ok(mut body) = serde_json::from_slice::<Value>(&response.body) else {
        return Response::invalid_response();
    };
    if strings {
        super::response::integers_as_strings(&mut body);
    }
    if !(500..600).contains(&response.status)
        && !super::model::valid(&format!("{id}:{}", response.status), &body, v3)
    {
        return Response::invalid_response();
    }
    let mut rendered = Response::json(response.status, body);
    rendered.headers.extend(response.headers);
    rendered
}

pub(super) fn admit(
    ready: bool,
    updates: Arc<Semaphore>,
) -> Result<OwnedSemaphorePermit, Response> {
    // These GETs use the original update queue, after the stability check.
    if !ready {
        return Err(Response::unavailable(false));
    }
    updates
        .clone()
        .try_acquire_owned()
        .map_err(|_| Response::unavailable(!updates.is_closed()))
}

pub(super) struct Completed {
    pub response: Response,
    pub update: Option<OwnedSemaphorePermit>,
    pub credits: Option<ae_sync::blocking::Credits>,
}
pub(super) fn network_failure(error: ae_sync::network::Error) -> Response {
    match error {
        ae_sync::network::Error::Busy => Response::unavailable(true),
        _ => Response::internal(),
    }
}
pub(super) fn network_current(
    parent: &runtime::Handle,
    captured: &ae_sync::runtime::connection::Generation,
) -> bool {
    captured.network.status().ready
        && parent
            .connections()
            .and_then(|c| c.current())
            .is_some_and(|now| now.number == captured.number && now.sync.same_owner(&captured.sync))
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    operation: Operation,
    v3: bool,
    strings: bool,
    query: String,
) -> Result<Completed, Response> {
    if operation == Operation::Commitment {
        return super::commitment::query(parent, config, posts, query, v3).await;
    }
    if operation == Operation::PeerCount {
        return super::peer_count::query(parent, config, posts, strings).await;
    }
    if operation == Operation::Peers {
        return super::peers::query(parent, config, posts, v3, strings).await;
    }
    if operation == Operation::Beneficiary {
        return super::beneficiary::query(parent, config, posts, v3).await;
    }
    if operation == Operation::PendingTransactions {
        return super::pending_transactions::query(parent, config, posts, v3, strings).await;
    }
    if operation == Operation::NetworkStatus {
        return super::network_status::query(parent, config, posts, v3, strings).await;
    }
    if operation == Operation::ChannelCount {
        return super::channel_count::query(parent, config, posts, v3).await;
    }
    let permit = admit(parent.status().ready, posts.updates())?;
    let response = match operation {
        Operation::NodePublicKey => super::key::signing(parent, config)
            .await
            .map(|body| Response::json(200, body))
            .unwrap_or_else(|response| response),
        // The original request's deliberate badmatch is caught by its own
        // dispatcher. The node and the HTTP listener remain alive.
        Operation::Crash => Response::internal(),
        Operation::Commitment
        | Operation::PeerCount
        | Operation::Peers
        | Operation::Beneficiary
        | Operation::NetworkStatus
        | Operation::ChannelCount
        | Operation::PendingTransactions => {
            unreachable!("bounded query dispatch")
        }
    };
    Ok(Completed {
        response: finish(operation, v3, strings, response),
        update: Some(permit),
        credits: None,
    })
}
