// aehttp_dispatch_int:GetTokenSupplyByHeight, aeternity fa2a6d7. ISC: LICENSE.
use super::{Config, internal, post, response::Response};
use crate::runtime;
use ae_chain::supply;
use ae_sync::chain::{self, query::Retained};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;

// Ten bounded integers plus overlapping decimal/JSON buffers. The core reader
// bounds each integer to 4096 bytes; reserve separately from traversal work.
const RENDER_BYTES: usize = 1 << 20;
pub(super) fn parse_height(raw: &[u8], v3: bool) -> Result<u128, Response> {
    // Bound decimal coercion and validation-error echoes on the async request
    // path, independently of the operator's configurable header-byte ceiling.
    if raw.len() > 4096 {
        return Err(Response::unavailable(true));
    }
    super::blocks::height(raw, v3)
}
pub(super) fn finish(response: Response, v3: bool, strings: bool) -> Response {
    internal::finish_named("GetTokenSupplyByHeight", v3, strings, response)
}
pub(super) fn error(error: supply::Error) -> Response {
    match error {
        supply::Error::HeightNotAvailable => {
            Response::json(400, json!({"reason":"Chain too short"}))
        }
        supply::Error::GarbageCollected => Response::json(
            410,
            json!({"reason":"State data at the requested height has been garbage-collected"}),
        ),
        supply::Error::ResourceLimit => Response::unavailable(true),
        _ => Response::internal(),
    }
}
fn body(reply: supply::Reply) -> Result<Value, Response> {
    let mut values = serde_json::Map::new();
    for (name, value) in reply.state.fields().into_iter().chain([
        ("pending_rewards", &reply.pending_rewards),
        ("total", &reply.total),
    ]) {
        if value.as_bytes().len() > 4096 {
            return Err(Response::unavailable(true));
        }
        values.insert(name.into(), super::accounts::number(value)?);
    }
    Ok(Value::Object(values))
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    captured: Option<&Arc<chain::Importer>>,
    height: &[u8],
    version: (bool, bool),
) -> Result<(Retained<Response>, OwnedSemaphorePermit), Response> {
    let (v3, strings) = version;
    let height = parse_height(height, v3)?;
    let update = internal::admit(parent.status().ready, posts.updates())?;
    let importer = captured.ok_or_else(|| Response::unavailable(false))?;
    let (permit, remaining) = super::transport::admit_read(parent, config, importer, || {
        importer.token_supply_query(RENDER_BYTES)
    })
    .await?;
    let (gc, access) = super::reachability::capture(parent);
    let access = access.ok_or_else(|| Response::unavailable(false))?;
    let ticket = permit
        .submit(height, access, remaining, move |r| {
            let response = r
                .map_err(error)
                .and_then(body)
                .map(|b| Response::json(200, b))
                .unwrap_or_else(|r| r);
            finish(response, v3, strings)
        })
        .map_err(super::transport::failure)?;
    let held = tokio::time::timeout(remaining, ticket.wait_retained())
        .await
        .map_err(|_| Response::internal())?
        .map_err(|e| {
            if e == chain::Error::Timeout {
                Response::internal()
            } else {
                super::transport::failure(e)
            }
        })?;
    if !parent.status().ready
        || parent
            .importer()
            .is_none_or(|live| !Arc::ptr_eq(&live, importer))
    {
        return Err(Response::unavailable(false));
    }
    if super::reachability::replaced(parent, gc.as_ref()) {
        return Err(Response::unavailable(false));
    }
    Ok((held, update))
}
