// aehttp_dispatch_rosetta blockTransaction/mempoolTransaction and aeapi.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
mod source;
use super::{Operation, error};
use crate::http::response::Response;
use ae_codec::{
    api::{self, ApiType},
    headers::Header,
};
use ae_mempool::pool::{Location, Signed};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use num_bigint::BigInt;
use serde_json::{Value, json};
pub(super) use source::Live;
use std::sync::Arc;

pub(super) struct Selection {
    pub micro: Option<Hash256>,
    pub transactions: Vec<Arc<Signed>>,
}
pub(super) struct Block {
    pub header: Header,
    pub transactions: Option<Vec<Arc<Signed>>>,
}
#[derive(Debug)]
pub(super) enum Error {
    Native,
    Invalid(u8),
    Capacity,
    Operational(Response),
}
impl Error {
    pub fn response(self) -> Response {
        match self {
            Self::Native => Response::internal(),
            Self::Invalid(code) => Response::json(500, error(code)),
            Self::Capacity => Response::unavailable(true),
            Self::Operational(response) => response,
        }
    }
}
type Result<T> = std::result::Result<T, Error>;
pub(super) trait Source {
    fn height(&mut self, height: &BigInt) -> Result<Option<Header>>;
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>>;
    fn find(&mut self, hash: Hash256) -> Result<Option<(Location, Arc<Signed>)>>;
    fn location(&mut self, hash: Hash256) -> Result<Location>;
    fn signed(&mut self, hash: Hash256) -> Result<Option<Arc<Signed>>>;
    fn block(&mut self, hash: Hash256) -> Result<Option<Block>>;
    fn pending_before(
        &mut self,
        account: Option<AccountPublicKey>,
        nonce: &Unsigned,
    ) -> Result<Vec<Arc<Signed>>>;
}
fn decode(value: &Value) -> Result<(ApiType, Vec<u8>)> {
    let text = value.as_str().ok_or(Error::Native)?;
    if text.len() > 4096 {
        return Err(Error::Capacity);
    }
    api::decode_with_limit(text, 4096).map_err(|_| Error::Native)
}
fn hash(header: &Header) -> Result<Hash256> {
    header.hash().map_err(|_| Error::Native)
}
fn key(source: &mut impl Source, value: &Value) -> Result<Header> {
    let object = value.as_object().ok_or(Error::Native)?;
    let by_height = if let Some(index) = object.get("index") {
        let n = index.as_number().ok_or(Error::Native)?.as_str();
        if n.len() > 4096 {
            return Err(Error::Capacity);
        }
        let height: BigInt = n.parse().map_err(|_| Error::Native)?;
        Some(source.height(&height)?.ok_or(Error::Native)?)
    } else {
        None
    };
    let by_hash = if let Some(encoded) = object.get("hash") {
        let (kind, bytes) = decode(encoded)?;
        if kind != ApiType::KeyBlockHash {
            return Err(Error::Native);
        }
        let hash = Hash256(bytes.try_into().map_err(|_| Error::Native)?);
        Some(source.header(hash)?.ok_or(Error::Native)?)
    } else {
        None
    };
    match (by_height, by_hash) {
        (Some(a), Some(b)) if a != b => Err(Error::Invalid(3)),
        (Some(a), _) | (_, Some(a)) => Ok(a),
        _ => Err(Error::Invalid(3)),
    }
}
fn bound(txs: &[Arc<Signed>]) -> Result<()> {
    if txs.len() > 100_000 {
        return Err(Error::Capacity);
    }
    let mut remaining = 8usize << 20;
    for tx in txs {
        remaining = remaining
            .checked_sub(tx.transaction().view().wire_size())
            .and_then(|v| v.checked_sub(tx.signatures().len().checked_mul(64)?))
            .and_then(|v| v.checked_sub(64))
            .ok_or(Error::Capacity)?;
    }
    Ok(())
}
pub(super) fn select(op: Operation, input: &Value, source: &mut impl Source) -> Result<Selection> {
    let mined = op == Operation::BlockTransaction;
    let Some(tx_hash) = input["transaction_identifier"].get("hash") else {
        return Err(Error::Operational(Response::json(501, json!({}))));
    };
    if input["network_identifier"]["blockchain"] != "aeternity"
        || (mined && input.get("block_identifier").is_none())
    {
        return Err(Error::Operational(Response::json(501, json!({}))));
    }
    // This endpoint compares both supplied identifiers; it does not use the
    // index-over-hash priority of accountBalance and block.
    let requested = if mined {
        Some(key(source, &input["block_identifier"])?)
    } else {
        None
    };
    let (kind, bytes) = decode(tx_hash)?;
    if kind != ApiType::TxHash {
        return Err(if mined {
            Error::Invalid(5)
        } else {
            Error::Native
        });
    }
    let target = Hash256(bytes.try_into().map_err(|_| Error::Native)?);
    if let Some(requested) = requested {
        let Some((Location::Block(micro), signed)) = source.find(target)? else {
            return Err(Error::Invalid(3));
        };
        let block = source.block(micro)?.ok_or(Error::Invalid(3))?;
        if block.header.common().previous_key_hash != hash(&requested)?.0 {
            return Err(Error::Invalid(3));
        }
        let transactions = block.transactions.ok_or(Error::Native)?;
        bound(&transactions)?;
        let until = signed.hash();
        let end = transactions.iter().position(|tx| tx.hash() == until);
        // Native keep_tx_until returns [] when the target is not present, then
        // still calls replay before lists:last raises on its empty output.
        let transactions =
            end.map_or_else(Vec::new, |n| transactions.into_iter().take(n + 1).collect());
        Ok(Selection {
            micro: Some(hash(&block.header)?),
            transactions,
        })
    } else {
        if source.location(target)? != Location::Pool {
            return Err(Error::Native);
        }
        let signed = source.signed(target)?.ok_or(Error::Native)?;
        let view = signed.transaction().view();
        let nonce = view.nonce();
        // aeapi resolves the sender even when nonce zero skips the pool lookup.
        let sender = view.origin().map_err(|_| Error::Native)?;
        let mut transactions = if nonce == 0.into() {
            vec![]
        } else {
            source.pending_before(Some(sender), &nonce)?
        };
        transactions.insert(0, signed);
        bound(&transactions)?;
        // Original lists:sort uses strict </2, reversing equal-nonce input
        // order. The target's nonce is above every selected predecessor.
        transactions.reverse();
        transactions.sort_by(|a, b| {
            a.transaction()
                .view()
                .nonce()
                .cmp(&b.transaction().view().nonce())
        });
        Ok(Selection {
            micro: None,
            transactions,
        })
    }
}
pub(super) fn last(value: Value) -> Result<Value> {
    let Value::Array(mut values) = value else {
        return Err(Error::Native);
    };
    Ok(json!({"transaction":values.pop().ok_or(Error::Native)?}))
}
fn native(reason: &str) -> Response {
    match crate::http::dry_run::failure::body(reason, 1 << 20) {
        Ok((_, body)) => Response::json(403, body),
        Err(_) => Response::internal(),
    }
}
pub(super) fn admission_error(error: ae_sync::dry_run::Error) -> Response {
    crate::http::dry_run::failure::native_admission(error)
        .map(native)
        .unwrap_or_else(|| crate::http::dry_run::service::admission_error(error))
}
pub(super) fn finish_response(
    op: Operation,
    response: Response,
    limits: super::schema::Limits,
) -> Response {
    if response.status >= 500 {
        return response;
    }
    match serde_json::from_slice(&response.body) {
        Ok(body) => super::finish(op, response.status, body, limits),
        Err(_) => Response::internal(),
    }
}
pub(super) fn response(receipt: &mut crate::http::dry_run::service::Receipt) -> Response {
    use crate::dry_run_worker::pipeline;
    match std::mem::replace(&mut receipt.value.response, Err(pipeline::Error::Capacity)) {
        Ok(reply) => match serde_json::from_slice(&reply.body)
            .map_err(|_| Error::Native)
            .and_then(last)
        {
            Ok(body) => Response::json(200, body),
            Err(e) => e.response(),
        },
        Err(error) => replay_error(error),
    }
}
pub(super) fn replay_error<E, S>(error: crate::dry_run_worker::pipeline::Error<E, S>) -> Response {
    use crate::{dry_run_worker::pipeline, http::dry_run::failure};
    match error {
        pipeline::Error::Control(e) => admission_error(e),
        pipeline::Error::Worker(e) => failure::worker(&e).map(native).unwrap_or_else(|| {
            if e.kind == crate::dry_run_worker::Kind::Capacity {
                Response::unavailable(true)
            } else {
                Response::internal()
            }
        }),
        pipeline::Error::Process(e) => {
            // Whole-job service timeouts remain operational. Only the native
            // timer/heap exit is translated to the original replay 403 reason.
            if let ae_sync::dry_run::process::Error::Control(e) = e {
                return admission_error(e);
            }
            failure::process(&e)
                .map(native)
                .unwrap_or_else(Response::internal)
        }
        pipeline::Error::Capacity => Response::unavailable(true),
        _ => Response::internal(),
    }
}
#[cfg(test)]
mod tests;
