// aehttp PostKeyBlock, aeternity fa2a6d7. ISC: repository LICENSE.
use super::{Body, Limits, Prevalidation, PrevalidationError, Request};
use crate::{
    http::{Config, post, response::Response},
    runtime,
};
use ae_sync::{blocking, chain};
use num_traits::ToPrimitive;
use serde_json::json;
use std::{
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub(in crate::http) struct Submission {
    pub v3: bool,
    pub query: String,
    pub body: post::Body,
    pub importer: Option<Arc<chain::Importer>>,
}
fn check(
    parent: &runtime::Handle,
    importer: &Arc<chain::Importer>,
    deadline: Instant,
) -> Result<(), Response> {
    if Instant::now() >= deadline
        || !parent.status().ready
        || importer.cached_height().is_none()
        || parent
            .importer()
            .is_none_or(|live| !Arc::ptr_eq(&live, importer))
    {
        Err(Response::unavailable(false))
    } else {
        Ok(())
    }
}
fn rejected() -> Response {
    Response::json(400, json!({"reason":"Block rejected"}))
}
fn import_error(error: chain::Error) -> Response {
    match error {
        chain::Error::Busy => Response::unavailable(true),
        chain::Error::Closed
        | chain::Error::Cancelled
        | chain::Error::Timeout
        | chain::Error::Stale
        | chain::Error::RecoveryRequired => Response::unavailable(false),
        chain::Error::Storage(_)
        | chain::Error::WorkerPanicked
        | chain::Error::CommitUncertain { .. }
        | chain::Error::PolicyUncertain { .. }
        | chain::Error::Validation {
            operational: true, ..
        } => Response::internal(),
        chain::Error::SameKeyDifferentContent
        | chain::Error::WrongConsensus
        | chain::Error::SpecialConsensusActive
        | chain::Error::BlockedByWhitelist
        | chain::Error::Policy { .. }
        | chain::Error::Validation {
            operational: false, ..
        }
        | chain::Error::Block(_) => rejected(),
        _ => Response::internal(),
    }
}
pub(in crate::http) async fn submit(
    service: &post::Service,
    reservation: blocking::Reservation,
    parent: runtime::Handle,
    config: &Config,
    request: Submission,
) -> Result<blocking::Retained<Response>, Response> {
    let deadline = Instant::now() + config.timeout;
    let limits = Limits {
        body_bytes: config.body_bytes,
        ..Default::default()
    };
    let updates = service.updates();
    let dispatch = service.dispatch();
    let executor = tokio::runtime::Handle::current();
    let selected = request.importer.clone();
    let checked_parent = parent.clone();
    let v3 = request.v3;
    let pending = reservation
        .submit(move |cancel| {
            let body = match &request.body {
                post::Body::Complete(raw) => Body::Complete(raw),
                post::Body::More(raw) => Body::More(raw),
            };
            // Cowboy schema validation precedes stability and the shared write queue.
            let parsed = Request::parse(body, request.v3, &request.query, limits)
                .map_err(super::SchemaError::response)?;
            drop(request.body);
            let importer = request
                .importer
                .ok_or_else(|| Response::unavailable(false))?;
            let active = || {
                if cancel.cancelled() {
                    return Err(Response::unavailable(false));
                }
                check(&parent, &importer, deadline)
            };
            active()?;
            let _lease = executor.block_on(dispatch.acquire(active))?;
            let _update = updates
                .clone()
                .try_acquire_owned()
                .map_err(|_| Response::unavailable(!updates.is_closed()))?;
            // Erlang's consensus schedule selects its final entry for binary terms.
            // The hard-fork height assertion happens only after client decoding.
            let height = super::number(parsed.height())
                .ok()
                .and_then(|n| n.to_u128());
            let (mode, algorithm) = importer
                .key_block_consensus(height.unwrap_or(u128::MAX))
                .map_err(import_error)?;
            let decoded = parsed
                .decode(mode, algorithm)
                .map_err(|_| Response::json(400, json!({"reason":"Invalid block"})))?;
            let height = height.ok_or_else(Response::internal)?;
            let rules = importer.key_block_rules(height).map_err(import_error)?;
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .and_then(|d| u64::try_from(d.as_millis()).ok())
                .ok_or_else(Response::internal)?;
            decoded
                .validate_before_conductor(&Prevalidation {
                    protocol: rules.protocol,
                    algorithm,
                    now_ms,
                    edge_bits: rules.edge_bits,
                    checkpoints: &rules.checkpoints,
                })
                .map_err(|error| match error {
                    PrevalidationError::Rejected => rejected(),
                    PrevalidationError::Internal => Response::internal(),
                })?;
            // A wide native record is not the canonical block at its wrapped height.
            // It must never enter canonical intake or its known-hash shortcut.
            if height > u128::from(u64::MAX) {
                return Err(rejected());
            }
            let bytes = decoded
                .serialize_native()
                .map_err(|_| Response::internal())?;
            active()?;
            let ticket = importer.import_block(bytes, now_ms).map_err(import_error)?;
            let result = executor.block_on(async {
                #[cfg(feature = "test-support")]
                dispatch.submitted(deadline.into()).await;
                tokio::time::timeout_at(deadline.into(), ticket.wait()).await
            });
            Ok((
                result,
                [
                    ae_types::Hash256(decoded.previous_hash),
                    ae_types::Hash256(decoded.previous_key_hash),
                ],
            ))
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline.into(), pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    let (response, validate_response) = match reply.value {
        // Schema failures may echo large input. They are already rendered by
        // the bounded CPU worker, before native dispatcher response validation.
        Err(response) => (response, false),
        Ok((result, parents)) => {
            // The owned callback settled the accepted ticket under its original
            // deadline before releasing the named dispatcher lease.
            let response = match result {
                Ok(Ok(_)) => Response::json(200, json!({})),
                Ok(Err(failure)) => match failure.error {
                    chain::Error::Storage(ae_chain::repository::Error::Missing(hash))
                        if parents.contains(&hash) =>
                    {
                        rejected()
                    }
                    other => import_error(other),
                },
                Err(_) => Response::unavailable(false),
            };
            let response = if selected
                .as_ref()
                .is_none_or(|importer| check(&checked_parent, importer, deadline).is_err())
            {
                Response::unavailable(false)
            } else {
                response
            };
            (response, true)
        }
    };
    let response = if validate_response && (response.status == 200 || response.status == 400) {
        super::response(
            response.status,
            serde_json::from_slice(&response.body).map_err(|_| Response::internal())?,
            v3,
            limits,
        )
        .map(|body| Response::json(response.status, body))
        .unwrap_or_else(super::SchemaError::response)
    } else {
        response
    };
    Ok(blocking::Retained {
        value: response,
        credits: reply.credits,
    })
}
