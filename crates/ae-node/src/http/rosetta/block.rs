// aehttp_dispatch_rosetta:block and aeapi:balance_change_events_in_block.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
mod source;
use super::{Operation, error, transactions};
use crate::{dry_run_worker::pipeline, http::response::Response};
use ae_codec::{
    api::{self, ApiType},
    headers::Header,
};
use ae_types::Hash256;
use num_bigint::BigInt;
use serde_json::{Value, json};
pub(in crate::http) use source::{Rules, finish, prepare};
use transactions::Block;

pub(in crate::http) struct Context {
    pub header: Header,
    parent: Header,
}
impl Context {
    pub fn direct(&self) -> bool {
        matches!(self.header, Header::Micro(_))
    }
}
pub(in crate::http) type Receipt = ae_sync::dry_run::Retained<
    pipeline::replay::BatchCompleted<crate::http::dry_run::service::Source, Context, Response>,
>;
#[derive(Debug)]
enum Error {
    Native,
    Invalid(u8),
    Capacity,
    Response(Response),
}
impl Error {
    fn response(self) -> Response {
        match self {
            Self::Native => Response::internal(),
            Self::Invalid(code) => Response::json(500, error(code)),
            Self::Capacity => Response::unavailable(true),
            Self::Response(response) => response,
        }
    }
}
type Result<T> = std::result::Result<T, Error>;
trait Source {
    fn top(&mut self) -> Result<Option<Block>>;
    fn height(&mut self, height: &BigInt) -> Result<Option<Block>>;
    fn block(&mut self, hash: Hash256) -> Result<Option<Block>>;
    fn generation(&mut self, hash: Hash256) -> Result<Vec<Block>>;
}
fn hash(header: &Header) -> Result<Hash256> {
    header.hash().map_err(|_| Error::Native)
}
fn previous(source: &mut impl Source, block: Block) -> Result<Block> {
    match source.block(Hash256(block.header.common().previous_key_hash))? {
        Some(previous) => Ok(previous),
        None if block.header.common().height == 0 => Ok(block),
        None => Err(Error::Native),
    }
}
enum Selector {
    Height(BigInt),
    Hash(Hash256),
    Previous,
}
fn selector(input: &Value, network: &[u8]) -> Result<Selector> {
    if input["network_identifier"]["blockchain"] != "aeternity"
        || input["network_identifier"].get("network").is_none()
    {
        return Err(Error::Response(Response::json(501, json!({}))));
    }
    if input["network_identifier"]["network"]
        .as_str()
        .map(str::as_bytes)
        != Some(network)
    {
        return Err(Error::Invalid(2));
    }
    let partial = input.get("block_identifier").ok_or(Error::Native)?;
    Ok(if let Some(index) = partial.get("index") {
        let n = index.as_number().ok_or(Error::Native)?.as_str();
        if n.len() > 4096 {
            return Err(Error::Capacity);
        }
        let height = n.parse::<BigInt>().map_err(|_| Error::Native)?;
        Selector::Height(height)
    } else if let Some(encoded) = partial.get("hash") {
        let encoded = encoded.as_str().ok_or(Error::Native)?;
        if encoded.len() > 4096 {
            return Err(Error::Capacity);
        }
        let (kind, bytes) = api::decode_with_limit(encoded, 4096).map_err(|_| Error::Native)?;
        if kind != ApiType::KeyBlockHash {
            return Err(Error::Native);
        }
        Selector::Hash(Hash256(bytes.try_into().map_err(|_| Error::Native)?))
    } else {
        Selector::Previous
    })
}
#[cfg(test)]
fn select(
    input: &Value,
    network: &[u8],
    source: &mut impl Source,
) -> Result<(Vec<pipeline::replay::Plan>, Context)> {
    select_at(selector(input, network)?, source)
}
fn select_at(
    selector: Selector,
    source: &mut impl Source,
) -> Result<(Vec<pipeline::replay::Plan>, Context)> {
    let selected = match selector {
        Selector::Height(height) => source.height(&height)?.ok_or(Error::Native)?,
        Selector::Hash(hash) => source.block(hash)?.ok_or(Error::Invalid(3))?,
        Selector::Previous => {
            let top = source.top()?.ok_or(Error::Invalid(3))?;
            previous(source, top)?
        }
    };
    let parent = previous(
        source,
        Block {
            header: selected.header.clone(),
            transactions: None,
        },
    )?
    .header;
    let context = Context {
        header: selected.header.clone(),
        parent,
    };
    // The native hash helper validates the API prefix, not the stored type.
    // A kh_-encoded micro hash takes the direct path without synthetic effects.
    let micros = if context.direct() {
        vec![selected]
    } else {
        source.generation(hash(&selected.header)?)?
    };
    let mut plans = Vec::new();
    plans
        .try_reserve(micros.len())
        .map_err(|_| Error::Capacity)?;
    for micro in micros {
        plans.push(pipeline::replay::Plan {
            point: pipeline::replay::Point::InMicro(hash(&micro.header)?),
            transactions: micro.transactions.ok_or(Error::Native)?,
        });
    }
    Ok((plans, context))
}
fn identifier(header: &Header) -> Result<Value> {
    Ok(
        json!({"index":header.common().height,"hash":api::encode(ApiType::KeyBlockHash,hash(header)?.as_ref())}),
    )
}
fn assemble(context: &Context, transactions: Vec<Value>) -> Result<Value> {
    let timestamp = match &context.header {
        Header::Key(k) => k.time,
        Header::Micro(m) => m.time,
    };
    let mut body = json!({"block":{
        "block_identifier":identifier(&context.header)?,
        "parent_block_identifier":identifier(&context.parent)?,
        "timestamp":timestamp
    }});
    // Move the rendered generation directly. Interpolating it into json!
    // serializes every operation into a second set of JSON values.
    body["block"]["transactions"] = Value::Array(transactions);
    Ok(body)
}
pub(in crate::http) fn admission_error(error: ae_sync::dry_run::Error, direct: bool) -> Response {
    let response = transactions::admission_error(error);
    final_error(response, direct)
}
fn final_error(response: Response, direct: bool) -> Response {
    // /block declares only a 200 response. Native direct-micro 403 errors
    // therefore fail the original HTTP response schema with an empty 500.
    transactions::finish_response(
        Operation::Block,
        normalize(response, direct),
        Default::default(),
    )
}
fn normalize(response: Response, direct: bool) -> Response {
    if !direct && response.status == 403 {
        Response::internal()
    } else {
        response
    }
}
pub(in crate::http) fn response(receipt: &mut Receipt) -> Response {
    match std::mem::replace(&mut receipt.value.response, Err(pipeline::Error::Capacity)) {
        Ok(response) => response,
        Err(error) => {
            let response = transactions::replay_error(error);
            final_error(
                response,
                receipt.value.context.as_ref().is_some_and(Context::direct),
            )
        }
    }
}
#[cfg(test)]
mod roma;
#[cfg(test)]
mod tests;
