// aehttp_dispatch_int:GetCheckTxInPool, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, dry_run::service, internal, post, response::Response};
use crate::{dry_run_worker::pipeline, runtime};
use serde_json::{Value, json};

pub(super) fn finish(response: Response, v3: bool, strings: bool) -> Response {
    if (500..600).contains(&response.status) {
        return response;
    }
    let Ok(mut body) = serde_json::from_slice::<Value>(&response.body) else {
        return Response::invalid_response();
    };
    if strings {
        super::response::integers_as_strings(&mut body);
    }
    if !super::model::valid(&format!("GetCheckTxInPool:{}", response.status), &body, v3) {
        return Response::invalid_response();
    }
    let mut result = Response::json(response.status, body);
    result.headers.extend(response.headers);
    result
}
fn response(receipt: &mut service::Receipt) -> Response {
    match std::mem::replace(&mut receipt.value.response, Err(pipeline::Error::Capacity)) {
        Ok(value) => Response::raw_json(value.status, value.body),
        Err(pipeline::Error::Configuration(_)) => {
            Response::json(200, json!({"status":"unhandled"}))
        }
        Err(pipeline::Error::Control(e))
            if super::dry_run::failure::native_admission(e).is_some() =>
        {
            Response::json(200, json!({"status":"unhandled"}))
        }
        Err(pipeline::Error::Control(e)) => service::admission_error(e),
        Err(pipeline::Error::Capacity) => Response::unavailable(true),
        Err(_) => Response::internal(),
    }
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    service: Option<&service::Service>,
    raw: Vec<u8>,
    v3: bool,
    strings: bool,
) -> Result<(internal::Completed, Option<service::Receipt>), Response> {
    let update = internal::admit(parent.status().ready, posts.updates())?;
    let reservation = posts.reserve_query(64 << 10)?;
    let deadline = tokio::time::Instant::now() + config.timeout;
    let owner = parent.clone();
    let reply = reservation
        .submit(move |cancel| {
            if cancel.cancelled() || !owner.status().ready {
                return Err(Response::unavailable(false));
            }
            super::delete_transaction::decode(&raw)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout_at(deadline, reply.retained())
        .await
        .map_err(|_| Response::unavailable(true))?
        .map_err(post::cpu_error)?;
    let mut receipt = None;
    let rendered = match reply.value {
        Err(r) => r,
        Ok(hash) => match service {
            None => Response::unavailable(false),
            Some(service) => {
                let reservation = service
                    .reserve(deadline.saturating_duration_since(tokio::time::Instant::now()))?;
                let ticket = service.submit_check(reservation, hash)?;
                match tokio::time::timeout_at(deadline, ticket.wait_retained()).await {
                    Err(_) => Response::unavailable(true),
                    Ok(Err(e)) => service::admission_error(e),
                    Ok(Ok(mut held)) => {
                        let result = response(&mut held);
                        receipt = Some(held);
                        result
                    }
                }
            }
        },
    };
    Ok((
        internal::Completed {
            response: finish(rendered, v3, strings),
            update: Some(update),
            credits: Some(reply.credits),
        },
        receipt,
    ))
}
