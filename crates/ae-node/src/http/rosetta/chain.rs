// aehttp_dispatch_rosetta and aeapi, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
mod source;
use super::{Operation, error};
use crate::http::{construction::SourceError, response::Response};
use ae_codec::{
    api::{self, ApiType},
    headers::Header,
};
use ae_types::{Hash256, Unsigned};
use num_bigint::BigInt;
use serde_json::{Value, json};
pub(super) use source::{Fence, Live};

#[derive(Debug)]
pub(super) enum Error {
    Native,
    Internal,
    Invalid(u8),
    Capacity,
    Operational(Response),
}
impl From<SourceError<Response>> for Error {
    fn from(value: SourceError<Response>) -> Self {
        match value {
            SourceError::Native => Self::Native,
            SourceError::Capacity => Self::Capacity,
            SourceError::Operational(response) => Self::Operational(response),
        }
    }
}
type Result<T> = std::result::Result<T, Error>;
pub(super) enum Selection {
    Height(BigInt),
    Hash(Hash256),
}
pub(super) struct Peer {
    pub key: [u8; 32],
    pub host: Value,
    pub port: Value,
}
pub(super) trait Source {
    fn top_key(&mut self) -> Result<Option<Header>>;
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>>;
    fn key(&mut self, height: &BigInt) -> Result<Option<Header>>;
    fn genesis(&mut self) -> Result<Header>;
    fn balance(&mut self, key: [u8; 32], selection: Selection) -> Result<Unsigned>;
    fn sync(&mut self) -> Result<Value>;
    fn peers(&mut self) -> Result<Vec<Peer>>;
}
pub(super) fn sync_status(syncing: bool, percent: &Value, target: Value) -> Value {
    // Erlang's pattern requires the float 100.0; integer 100 is not a match.
    let synced = !syncing && percent.is_f64() && percent.as_f64() == Some(100.0);
    if synced {
        json!({"synced":true})
    } else {
        json!({"synced":false,"target_index":target})
    }
}
fn hash(header: &Header) -> Result<Hash256> {
    header.hash().map_err(|_| Error::Native)
}
fn identifier(header: &Header) -> Result<Value> {
    Ok(
        json!({"index":header.common().height,"hash":api::encode(ApiType::KeyBlockHash,hash(header)?.as_ref())}),
    )
}
fn previous(source: &mut impl Source, header: Header) -> Result<Header> {
    match source.header(Hash256(header.common().previous_key_hash))? {
        Some(previous) => Ok(previous),
        None if header.common().height == 0 => Ok(header),
        None => Err(Error::Native),
    }
}
fn network(source: &mut impl Source) -> Result<Value> {
    let top = source.top_key()?.ok_or(Error::Native)?;
    let current = if top.common().height == 0 {
        top
    } else {
        previous(source, top)?
    };
    let current_id = identifier(&current)?;
    let timestamp = match current {
        Header::Key(k) => k.time,
        Header::Micro(m) => m.time,
    };
    let genesis = identifier(&source.genesis()?)?;
    let sync = source.sync()?;
    let peers = source.peers()?;
    if peers.len() > 1024 {
        return Err(Error::Capacity);
    }
    let peers:Vec<_>=peers.into_iter().map(|p|json!({"peer_id":api::encode(ApiType::PeerPubkey,&p.key),"metadata":{"ip":p.host,"port":p.port}})).collect();
    Ok(
        json!({"current_block_identifier":current_id,"current_block_timestamp":timestamp,"genesis_block_identifier":genesis,"sync_status":sync,"peers":peers}),
    )
}
fn api_key(value: &Value, kinds: &[ApiType]) -> Result<[u8; 32]> {
    let text = value.as_str().ok_or(Error::Native)?;
    if text.len() > 4096 {
        return Err(Error::Capacity);
    }
    let (kind, bytes) = api::decode_with_limit(text, 4096).map_err(|_| Error::Native)?;
    if !kinds.contains(&kind) {
        return Err(Error::Native);
    }
    bytes.try_into().map_err(|_| Error::Native)
}
fn height(value: &Value) -> Result<BigInt> {
    let number = value.as_number().ok_or(Error::Native)?.as_str();
    if number.len() > 4096 {
        return Err(Error::Capacity);
    }
    number.parse().map_err(|_| Error::Native)
}
fn account(source: &mut impl Source, input: &Value) -> Result<Value> {
    let key = api_key(
        &input["account_identifier"]["address"],
        &[ApiType::AccountPubkey, ApiType::ContractPubkey],
    )?;
    let partial = &input["block_identifier"];
    let (header, balance) = if let Some(index) = partial.get("index") {
        let index = height(index)?;
        let block = source.key(&index)?.ok_or(Error::Native)?;
        let balance = source.balance(key, Selection::Height(index + 1))?;
        (block, balance)
    } else if let Some(encoded) = partial.get("hash") {
        let selected = Hash256(api_key(encoded, &[ApiType::KeyBlockHash])?);
        // catch in the original helper returns a thrown atom to a tuple-only
        // case, unlike EXITs (code 6). A missing decoded hash is generic 500.
        let block = source.header(selected)?.ok_or(Error::Internal)?;
        let balance = source.balance(
            key,
            Selection::Height(BigInt::from(block.common().height) + 1),
        )?;
        (block, balance)
    } else {
        let top = source.top_key()?.ok_or(Error::Native)?;
        let top_hash = hash(&top)?;
        let block = previous(source, top)?;
        let balance = source.balance(key, Selection::Hash(top_hash))?;
        (block, balance)
    };
    if balance.as_bytes().len() > 2048 {
        return Err(Error::Capacity);
    }
    let balance = num_bigint::BigUint::from_bytes_be(balance.as_bytes()).to_string();
    Ok(
        json!({"block_identifier":identifier(&header)?,"balances":[{"value":balance,"currency":{"symbol":"AE","decimals":18}}]}),
    )
}
pub(super) fn execute(
    op: Operation,
    input: &Value,
    network_id: &[u8],
    source: &mut impl Source,
) -> std::result::Result<(u16, Value), Response> {
    if input["network_identifier"]["blockchain"] != "aeternity"
        || input["network_identifier"].get("network").is_none()
        || (op == Operation::AccountBalance && input["account_identifier"].get("address").is_none())
    {
        return Ok((501, json!({})));
    }
    let result = if input["network_identifier"]["network"]
        .as_str()
        .map(str::as_bytes)
        != Some(network_id)
    {
        Err(Error::Invalid(2))
    } else {
        match op {
            Operation::NetworkStatus => network(source),
            Operation::AccountBalance => account(source, input),
            _ => Err(Error::Internal),
        }
    };
    match result {
        Ok(body) => Ok((200, body)),
        Err(Error::Native) => Ok((
            500,
            error(if op == Operation::NetworkStatus { 1 } else { 6 }),
        )),
        Err(Error::Invalid(code)) => Ok((500, error(code))),
        Err(Error::Internal) => Err(Response::internal()),
        Err(Error::Capacity) => Err(Response::unavailable(true)),
        Err(Error::Operational(response)) => Err(response),
    }
}

#[cfg(test)]
mod tests;
