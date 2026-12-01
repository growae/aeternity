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
}
impl Operation {
    pub const ALL: [Self; 3] = [Self::NodePublicKey, Self::Crash, Self::Commitment];
    pub fn id(self) -> &'static str {
        match self {
            Self::NodePublicKey => "GetNodePubkey",
            Self::Crash => "GetCrashRequest",
            Self::Commitment => "GetCommitmentId",
        }
    }
    pub fn path(self) -> &'static str {
        match self {
            Self::NodePublicKey => "/debug/accounts/node",
            Self::Crash => "/debug/crash",
            Self::Commitment => "/debug/names/commitment-id",
        }
    }
    pub fn tags(self) -> &'static [&'static str] {
        match self {
            Self::NodePublicKey => &["internal", "node_info", "debug"],
            Self::Crash => &["internal", "debug"],
            Self::Commitment => &["internal", "name_service", "debug"],
        }
    }
}

pub(super) fn finish(
    operation: Operation,
    v3: bool,
    strings: bool,
    response: Response,
) -> Response {
    let Ok(mut body) = serde_json::from_slice::<Value>(&response.body) else {
        return Response::invalid_response();
    };
    if strings {
        super::response::integers_as_strings(&mut body);
    }
    if !(500..600).contains(&response.status)
        && !super::model::valid(
            &format!("{}:{}", operation.id(), response.status),
            &body,
            v3,
        )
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
    let permit = admit(parent.status().ready, posts.updates())?;
    let response = match operation {
        Operation::NodePublicKey => super::key::signing(parent, config)
            .await
            .map(|body| Response::json(200, body))
            .unwrap_or_else(|response| response),
        // The original request's deliberate badmatch is caught by its own
        // dispatcher. The node and the HTTP listener remain alive.
        Operation::Crash => Response::internal(),
        Operation::Commitment => unreachable!("commitment uses bounded CPU dispatch"),
    };
    Ok(Completed {
        response: finish(operation, v3, strings, response),
        update: Some(permit),
        credits: None,
    })
}
