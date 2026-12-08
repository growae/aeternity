// aehttp_dispatch_int:GetCommitmentId, aens and aens_hash, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Config, internal, post, response::Response, transport};
use crate::runtime;
use ae_codec::{
    api::{self, ApiType},
    idna,
};
use ae_types::Unsigned;
use num_bigint::{BigInt, Sign};
use serde_json::{Value, json};
use std::time::Instant;

#[cfg(test)]
mod tests;

// Operational service bounds, independent of consensus and name validity.
const QUERY_BYTES: usize = 64 << 10;
const NAME_BYTES: usize = 4096;
const SALT_BYTES: usize = 4096;
const WORK_BYTES: usize = 64 << 20;

#[derive(Debug)]
struct Parsed {
    // A bare `name` query parameter is Erlang true, not the string "true".
    name: Option<Vec<u8>>,
    salt: BigInt,
    strings: bool,
}
fn validation(parameter: &str, info: Value) -> Response {
    Response::json(
        400,
        json!({"reason":"validation_error","parameter":parameter,"info":info}),
    )
}
fn required(query: &str, parameter: &str) -> Result<Option<Vec<u8>>, Response> {
    transport::query_value(query, parameter.as_bytes())?
        .ok_or_else(|| validation(parameter, json!({"error":"missing_required_property"})))
}
fn request(query: &str, v3: bool) -> Result<Parsed, Response> {
    if query.len() > QUERY_BYTES {
        return Err(Response::unavailable(true));
    }
    // The generated v3 catalog puts int-as-string before name and salt.
    // Both versions then validate name presence, salt type, and salt minimum.
    let strings = if v3 {
        transport::strings(query)?
    } else {
        false
    };
    let name = required(query, "name")?;
    if name.as_ref().is_some_and(|v| v.len() > NAME_BYTES) {
        return Err(Response::unavailable(true));
    }
    let salt = required(query, "salt")?.ok_or_else(|| Response::stream_error(500))?;
    if salt.len() > SALT_BYTES {
        return Err(Response::unavailable(true));
    }
    let number = std::str::from_utf8(&salt)
        .ok()
        .and_then(|s| {
            let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
            (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
                .then(|| s.parse::<BigInt>().ok())
                .flatten()
        })
        .ok_or_else(|| {
            validation(
                "salt",
                json!({"error":"wrong_type","data":super::text::binary(&salt)}),
            )
        })?;
    if number.sign() == Sign::Minus {
        return Err(validation(
            "salt",
            json!({"error":"not_in_range","data":serde_json::from_str::<Value>(&number.to_string()).expect("integer JSON")}),
        ));
    }
    Ok(Parsed {
        name,
        salt: number,
        strings,
    })
}
fn invalid_name(reason: &str) -> Response {
    Response::json(
        400,
        json!({"reason":format!("Name validation failed with a reason: {reason}")}),
    )
}
fn body(name: &[u8], salt: &BigInt) -> Response {
    let ascii = match idna::to_ascii(name) {
        Ok(ascii) => ascii,
        Err(error) => {
            return match error {
                idna::Error::NoRegistrar => invalid_name("no_registrar"),
                idna::Error::RegistrarUnknown => invalid_name("registrar_unknown"),
                idna::Error::MultipleNamespaces => invalid_name("multiple_namespaces"),
                idna::Error::NoLabelInRegistrar => invalid_name("no_label_in_registrar"),
                // The original dispatcher calls atom_to_binary on tuple errors.
                idna::Error::InvalidCodepoint(_)
                | idna::Error::BadLabel(_)
                | idna::Error::ReferenceException { .. } => Response::internal(),
            };
        }
    };
    let bytes = if salt.sign() == Sign::Minus {
        if ascii.split(|b| *b == b'.').rfind(|p| !p.is_empty()) == Some(b"chain".as_slice()) {
            return invalid_name("illegal_salt_value");
        }
        // The native core accepts signed legacy salts; HTTP rejects negatives
        // before dispatch. Erlang bit syntax keeps their low 256 bits.
        let modulus = BigInt::from(1u8) << 256;
        let wrapped: BigInt = ((salt % &modulus) + &modulus) % &modulus;
        wrapped.to_bytes_be().1
    } else {
        // Preserve positivity until the core check, even for a positive
        // multiple of 2^256 whose serialized salt bytes are all zero.
        salt.to_bytes_be().1
    };
    let salt = Unsigned::from_field_bytes(&bytes).expect("canonical integer magnitude");
    match ae_state::names::hashing::commitment_hash(&ascii, &salt) {
        Ok(hash) => Response::json(
            200,
            json!({"commitment_id":api::encode(ApiType::Commitment,hash.as_ref())}),
        ),
        Err(_) => invalid_name("illegal_salt_value"),
    }
}
fn dispatch(parsed: &Parsed) -> Response {
    parsed
        .name
        .as_ref()
        .map_or_else(Response::internal, |name| body(name, &parsed.salt))
}
pub(super) async fn query(
    parent: &runtime::Handle,
    config: &Config,
    posts: &post::Service,
    query: String,
    v3: bool,
) -> Result<internal::Completed, Response> {
    if query.len() > QUERY_BYTES {
        return Err(Response::unavailable(true));
    }
    let reservation = posts.reserve_query(WORK_BYTES + query.len() * 32)?;
    let updates = posts.updates();
    let admission = posts.dispatch();
    let executor = tokio::runtime::Handle::current();
    let owner = parent.clone();
    let deadline = Instant::now() + config.timeout;
    let pending = reservation
        .submit(move |cancel| {
            let mut update = None;
            let response = (|| {
                let parsed = request(&query, v3)?;
                if cancel.cancelled() || Instant::now() >= deadline {
                    return Err(Response::unavailable(false));
                }
                let _lease = executor.block_on(admission.acquire(|| {
                    if cancel.cancelled() || Instant::now() >= deadline || !owner.status().ready {
                        Err(Response::unavailable(false))
                    } else {
                        Ok(())
                    }
                }))?;
                update = Some(internal::admit(owner.status().ready, updates)?);
                let response = dispatch(&parsed);
                if cancel.cancelled() || Instant::now() >= deadline || !owner.status().ready {
                    return Err(Response::unavailable(false));
                }
                Ok(internal::finish(
                    internal::Operation::Commitment,
                    v3,
                    parsed.strings,
                    response,
                ))
            })()
            .unwrap_or_else(|response| response);
            (response, update)
        })
        .map_err(post::cpu_error)?;
    let reply = tokio::time::timeout(config.timeout, pending.retained())
        .await
        .map_err(|_| Response::unavailable(false))?
        .map_err(post::cpu_error)?;
    // Validation-error echoes also retain CPU/memory quota until socket output.
    let (mut response, update) = reply.value;
    if update.is_some() && !parent.status().ready {
        response = Response::unavailable(false);
    }
    Ok(internal::Completed {
        response,
        update,
        credits: Some(reply.credits),
    })
}
