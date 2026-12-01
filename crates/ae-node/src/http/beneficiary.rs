// aehttp_dispatch_int:GetNodeBeneficiary, aeternity fa2a6d7. ISC: LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use ae_codec::api::{self, ApiType};
use ae_protocol::ConsensusAlgorithm;
use ae_sync::chain::{self, hyperchain::beneficiary as hc};
use ae_types::AccountPublicKey;
use serde_json::json;
use std::sync::Arc;

#[cfg(test)]
mod tests;

fn pow(value: chain::on_demand::runtime::Beneficiary) -> Result<AccountPublicKey, Response> {
    match value {
        Ok(Some(key)) => Ok(key),
        Ok(None) => Err(Response::json(
            404,
            json!({"reason":"beneficiary_not_configured"}),
        )),
        // The native tuple {beneficiary_error, Reason} fails atom_to_binary in
        // the dispatcher; it is caught as 500 rather than a 404 reason string.
        Err(_) => Err(Response::internal()),
    }
}
fn failure(error: hc::Error) -> Response {
    match error {
        hc::Error::NotInCache => Response::json(404, json!({"reason":"not_in_cache"})),
        hc::Error::Busy
        | hc::Error::Source(chain::Error::Busy)
        | hc::Error::Clock(chain::hyperchain::conductor::Error::Backpressured) => {
            Response::unavailable(true)
        }
        _ => Response::internal(),
    }
}
fn chain_failure(error: chain::Error) -> Response {
    if error == chain::Error::Busy {
        Response::unavailable(true)
    } else {
        Response::internal()
    }
}
fn current(parent: &runtime::Handle, importer: &Arc<chain::Importer>) -> bool {
    parent.status().ready && parent.importer().is_some_and(|h| Arc::ptr_eq(&h, importer))
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    v3: bool,
) -> Result<internal::Completed, Response> {
    let update = internal::admit(parent.status().ready, posts.updates())?;
    let reservation = posts.reserve_query(128 << 20)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let importer = parent.importer().ok_or_else(Response::internal)?;
    // Sample consensus at the accepted current header's height, before
    // calling its beneficiary method. Pending/next-header rules differ.
    let algorithm = tokio::time::timeout_at(
        deadline,
        importer
            .current_header(1024, |header| header.algorithm)
            .map_err(chain_failure)?
            .wait(),
    )
    .await
    .map_err(|_| Response::unavailable(false))?
    .map_err(chain_failure)?;
    let ordinary = parent.pow().map(|h| h.beneficiary());
    let hyperchain = parent.hyperchain().and_then(|h| h.beneficiary());
    let captured = hyperchain.clone();
    let owner = parent.clone();
    let chain = importer.clone();
    let pending = reservation
        .submit(move |cancel| {
            let response = if cancel.cancelled()
                || tokio::time::Instant::now() >= deadline
                || !current(&owner, &chain)
            {
                Response::unavailable(false)
            } else {
                let key = match algorithm {
                    ConsensusAlgorithm::Cuckoo | ConsensusAlgorithm::OnDemand => {
                        ordinary.ok_or_else(Response::internal).and_then(pow)
                    }
                    ConsensusAlgorithm::Hyperchain => captured
                        .as_ref()
                        .ok_or_else(Response::internal)
                        .and_then(|(source, clock)| source.read(clock).map_err(failure)),
                };
                key.map(|key| {
                    Response::json(
                        200,
                        json!({"pub_key":api::encode(ApiType::AccountPubkey,key.as_ref())}),
                    )
                })
                .unwrap_or_else(|r| r)
            };
            // Neither API version declares int-as-string or any query input.
            internal::finish(internal::Operation::Beneficiary, v3, false, response)
        })
        .map_err(post::cpu_error)?;
    let held = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let response = if !current(parent, &importer) {
        Response::unavailable(false)
    } else if hyperchain
        .as_ref()
        .is_some_and(|(source, clock)| source.check().is_err() || clock.check().is_err())
    {
        Response::internal()
    } else {
        held.value
    };
    Ok(internal::Completed {
        response,
        update: Some(update),
        credits: Some(held.credits),
    })
}
