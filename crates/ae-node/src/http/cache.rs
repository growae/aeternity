// aehttp_cache_{etag,expires} and Cowboy REST preconditions, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{
    Config, blocks,
    response::{Headers, Operation, Response},
    transactions,
};
use crate::{configuration::http::cache::Policy, runtime};
use ae_codec::{
    api::{self, ApiType},
    headers::Header,
};
use ae_mempool::pool::Location;
use ae_sync::chain::{
    self,
    query::{
        ReadCredits,
        http_cache::{Reader, Weight},
    },
};
use ae_types::Hash256;
use md5::{Digest, Md5};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::sync::Arc;

mod date;

pub(super) fn stamp(headers: &mut Headers) -> std::io::Result<()> {
    let date = date::format(&date::now())
        .map_err(|e| std::io::Error::other(format!("HTTP date: {e:?}")))?;
    headers.insert("date".into(), date);
    // Deliberate, truthful implementation identity; native uses Cowboy.
    headers.insert("server".into(), "aeternity".into());
    Ok(())
}

#[derive(Debug)]
enum Error {
    Header,
    Configuration,
    Callback,
    Date(date::Error),
    Query(chain::Error),
}
impl From<chain::Error> for Error {
    fn from(e: chain::Error) -> Self {
        Self::Query(e)
    }
}
impl From<crate::configuration::resolution::Error> for Error {
    fn from(_: crate::configuration::resolution::Error) -> Self {
        Self::Configuration
    }
}
impl From<date::Error> for Error {
    fn from(e: date::Error) -> Self {
        Self::Date(e)
    }
}
impl Error {
    fn response(self) -> Response {
        match self {
            Self::Header => Response::stream_error(400),
            Self::Query(chain::Error::Storage(_)) => Response::stream_error(500),
            Self::Query(e) => super::transport::failure(e),
            Self::Date(date::Error::BeforeCalendar | date::Error::Limit) => {
                Response::stream_error(500)
            }
            Self::Configuration | Self::Callback => Response::stream_error(500),
        }
    }
}

#[derive(Clone)]
enum Endpoint {
    None,
    Top,
    CurrentKey,
    Hash {
        raw: Vec<u8>,
        kind: ApiType,
        micro: bool,
    },
    Height {
        raw: Vec<u8>,
        generation: bool,
    },
    Generation(Vec<u8>),
    Transaction(Vec<u8>),
}
impl Endpoint {
    fn of(operation: &Operation) -> Self {
        match operation {
            Operation::Blocks { operation, .. } => match operation {
                blocks::Operation::Top { envelope: true } => Self::Top,
                blocks::Operation::CurrentKey => Self::CurrentKey,
                blocks::Operation::KeyHash(raw) => Self::Hash {
                    raw: raw.clone(),
                    kind: ApiType::KeyBlockHash,
                    micro: false,
                },
                blocks::Operation::KeyHeight(raw) => Self::Height {
                    raw: raw.clone(),
                    generation: false,
                },
                blocks::Operation::MicroHeader(raw) | blocks::Operation::MicroCount(raw) => {
                    Self::Hash {
                        raw: raw.clone(),
                        kind: ApiType::MicroBlockHash,
                        micro: true,
                    }
                }
                blocks::Operation::GenerationHash(raw) => Self::Generation(raw.clone()),
                blocks::Operation::GenerationHeight(raw) => Self::Height {
                    raw: raw.clone(),
                    generation: true,
                },
                _ => Self::None,
            },
            Operation::Transactions { operation, .. } => match operation {
                transactions::Operation::Hash(raw) | transactions::Operation::Info(raw) => {
                    Self::Transaction(raw.clone())
                }
                transactions::Operation::Micro(raw)
                | transactions::Operation::Index { hash: raw, .. } => Self::Hash {
                    raw: raw.clone(),
                    kind: ApiType::MicroBlockHash,
                    micro: true,
                },
            },
            _ => Self::None,
        }
    }
    fn weight(&self) -> Weight {
        match self {
            Self::Top | Self::CurrentKey => Weight::Block,
            Self::Generation(_)
            | Self::Height {
                generation: true, ..
            } => Weight::Generation,
            Self::Transaction(_) => Weight::Transaction,
            // Even a micro expiry may ask for the current full key block.
            Self::Hash { micro: true, .. } => Weight::Block,
            _ => Weight::Header,
        }
    }
}
fn hash(raw: &[u8], kind: ApiType) -> Option<Hash256> {
    let text = std::str::from_utf8(raw).ok()?;
    api::decode_as(kind, text)
        .ok()?
        .try_into()
        .ok()
        .map(Hash256)
}
fn height(raw: &[u8]) -> Result<Option<u64>, Error> {
    let Ok(text) = std::str::from_utf8(raw) else {
        return Ok(None);
    };
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    let Ok(value) = text.parse::<BigInt>() else {
        return Ok(None);
    };
    // Native to_int accepts signed integers, then aec_chain's nonnegative
    // height guard fails before ordinary endpoint schema validation.
    if value.sign() == num_bigint::Sign::Minus {
        return Err(Error::Callback);
    }
    Ok(value.to_u64())
}
fn header_hash(header: &Header) -> Result<Hash256, Error> {
    header.hash().map_err(|_| Error::Callback)
}
fn seconds(header: &Header) -> BigInt {
    BigInt::from(match header {
        Header::Key(h) => h.time,
        Header::Micro(h) => h.time,
    }) / 1000
}

#[derive(Clone, Copy)]
enum TagQuery {
    Top,
    CurrentKey,
    Height(u64),
    Generation(Hash256),
    GenerationHeight(u64),
    Transaction(Hash256),
}
#[derive(Clone, Copy)]
enum ExpiryQuery {
    Top,
    CurrentKey,
    Header(Hash256, bool),
    Height(u64, bool),
    Transaction(Hash256),
}
enum Pending {
    Tag(TagQuery),
    Expiry(ExpiryQuery),
}
enum Prepared<T> {
    Value(Option<String>),
    Query(T),
}
fn prepare_tag(endpoint: &Endpoint, policy: &Policy) -> Result<Prepared<TagQuery>, Error> {
    if !policy.enabled()? {
        return Ok(Prepared::Value(None));
    }
    Ok(match endpoint {
        Endpoint::None => Prepared::Value(None),
        Endpoint::Top => Prepared::Query(TagQuery::Top),
        Endpoint::CurrentKey => Prepared::Query(TagQuery::CurrentKey),
        Endpoint::Hash { raw, .. } => Prepared::Value(Some(
            std::str::from_utf8(raw)
                .map_err(|_| Error::Callback)?
                .into(),
        )),
        Endpoint::Height { raw, generation } => match height(raw)? {
            Some(h) => Prepared::Query(if *generation {
                TagQuery::GenerationHeight(h)
            } else {
                TagQuery::Height(h)
            }),
            None => Prepared::Value(None),
        },
        Endpoint::Generation(raw) => match hash(raw, ApiType::KeyBlockHash) {
            Some(h) => Prepared::Query(TagQuery::Generation(h)),
            None => Prepared::Value(None),
        },
        Endpoint::Transaction(raw) => match hash(raw, ApiType::TxHash) {
            Some(h) => Prepared::Query(TagQuery::Transaction(h)),
            None => Prepared::Value(None),
        },
    })
}
fn prepare_expiry(endpoint: &Endpoint, policy: &Policy) -> Result<Prepared<ExpiryQuery>, Error> {
    if !policy.enabled()? {
        return Ok(Prepared::Value(None));
    }
    Ok(match endpoint {
        Endpoint::None => Prepared::Value(None),
        Endpoint::Top => Prepared::Query(ExpiryQuery::Top),
        Endpoint::CurrentKey => Prepared::Query(ExpiryQuery::CurrentKey),
        Endpoint::Hash { raw, kind, micro } => match hash(raw, *kind) {
            Some(h) => Prepared::Query(ExpiryQuery::Header(h, *micro)),
            None => Prepared::Value(None),
        },
        Endpoint::Height { raw, generation } => match height(raw)? {
            Some(h) => Prepared::Query(ExpiryQuery::Height(h, *generation)),
            None => Prepared::Value(None),
        },
        Endpoint::Generation(raw) => match hash(raw, ApiType::KeyBlockHash) {
            Some(h) => Prepared::Query(ExpiryQuery::Header(h, true)),
            None => Prepared::Value(None),
        },
        Endpoint::Transaction(raw) => match hash(raw, ApiType::TxHash) {
            Some(h) => Prepared::Query(ExpiryQuery::Transaction(h)),
            None => Prepared::Value(None),
        },
    })
}
fn read_tag(query: TagQuery, reader: &mut dyn Reader) -> Result<Option<String>, Error> {
    let hash = match query {
        TagQuery::Top => reader.top_block()?.as_ref().map(header_hash).transpose()?,
        TagQuery::CurrentKey => reader
            .top_key_block()?
            .as_ref()
            .map(header_hash)
            .transpose()?,
        TagQuery::Height(h) => reader.key_at(h)?.as_ref().map(header_hash).transpose()?,
        TagQuery::Generation(h) => reader.generation(h)?,
        TagQuery::GenerationHeight(h) => match reader.key_at(h)? {
            Some(header) => reader.generation(header_hash(&header)?)?,
            None => None,
        },
        TagQuery::Transaction(h) => return Ok(transaction_tag(h, reader.transaction(h)?)),
    };
    Ok(hash.map(|h| hex::encode_upper(h.0)))
}
fn transaction_tag(hash: Hash256, location: Option<Location>) -> Option<String> {
    match location {
        Some(Location::Pool) => Some(hex::encode_upper(hash.0)),
        Some(Location::Block(block)) => {
            let mut md5 = Md5::new();
            md5.update(hash.0);
            md5.update(block.0);
            Some(hex::encode_upper(md5.finalize()))
        }
        _ => None,
    }
}

// The REST callbacks precede admission of the body query. Never attach an
// earlier tip's validator to a different body, or hold a read reservation
// while waiting for the body. Recheck only tags that depend on chain state.
pub(super) enum Validators {
    Captured(Headers),
    Changed(Option<String>),
}
impl Validators {
    fn compare(&mut self, current: impl FnOnce() -> Option<String>) {
        if let Self::Captured(headers) = self
            && let Some(previous) = headers.get("etag")
        {
            let current = current();
            if current
                .as_ref()
                .is_none_or(|tag| previous != &format!(r#""{tag}""#))
            {
                *self = Self::Changed(current);
            }
        }
    }
    pub(super) fn block(
        &mut self,
        operation: &blocks::Operation,
        reply: &chain::query::blocks::Reply,
    ) {
        use blocks::Operation::*;
        use chain::query::blocks::Reply;
        if matches!(
            operation,
            Top { envelope: true }
                | CurrentKey
                | KeyHeight(_)
                | GenerationHeight(_)
                | GenerationHash(_)
        ) {
            self.compare(|| {
                let hash = match reply {
                    Reply::Header(h) => h.header.hash().ok()?,
                    Reply::Generation { key, micros } => match micros.last() {
                        Some(hash) => *hash,
                        None => key.header.hash().ok()?,
                    },
                    _ => return None,
                };
                Some(hex::encode_upper(hash.0))
            });
        }
    }
    pub(super) fn transaction(
        &mut self,
        request: chain::query::transactions::Request,
        location: Option<Location>,
    ) {
        use chain::query::transactions::Request;
        if let Request::Hash(hash) | Request::Info(hash) = request {
            self.compare(|| transaction_tag(hash, location));
        }
    }
    pub(super) fn apply(self, request: &Headers, response: &mut Response) {
        match self {
            Self::Captured(headers) => response.cache_headers(headers),
            Self::Changed(tag) => {
                // Reuse the original preconditions on the actual selection.
                // The previous expiry belonged to a different object.
                let mut flow = Flow::new(Endpoint::None, "GET", request);
                flow.tag = Some(tag);
                flow.expires = Some(None);
                match flow.advance() {
                    Ok(Step::Done(Outcome::Continue(headers))) => response.cache_headers(headers),
                    Ok(Step::Done(Outcome::Terminal(terminal))) => *response = terminal,
                    Err(error) => *response = error.response(),
                    _ => unreachable!("resolved validator and expiry"),
                }
            }
        }
    }
}
fn next_time(micro: bool, reader: &mut dyn Reader, policy: &Policy) -> Result<BigInt, Error> {
    let header = reader.top_header()?.ok_or(Error::Callback)?;
    Ok(seconds(&header) + policy.rate(micro)?)
}
fn cache_time(
    header: Header,
    micro: bool,
    reader: &mut dyn Reader,
    policy: &Policy,
    now: &mut dyn FnMut() -> BigInt,
) -> Result<BigInt, Error> {
    if micro {
        let top = reader.top_key_block()?.ok_or(Error::Callback)?;
        let key = match &header {
            Header::Key(_) => header_hash(&header)?,
            Header::Micro(m) => Hash256(m.common.previous_key_hash),
        };
        if header_hash(&top)? == key {
            return next_time(true, reader, policy);
        }
    }
    // The native aged branch samples now again after its strict comparison.
    if policy.is_aged(&(now() - seconds(&header)))? {
        Ok(now() + policy.aged_cache_time()?)
    } else {
        next_time(false, reader, policy)
    }
}
fn read_expiry(
    query: ExpiryQuery,
    reader: &mut dyn Reader,
    policy: &Policy,
    now: &mut dyn FnMut() -> BigInt,
) -> Result<Option<String>, Error> {
    let (header, micro) = match query {
        ExpiryQuery::Top => return Ok(Some(date::format(&next_time(true, reader, policy)?)?)),
        ExpiryQuery::CurrentKey => (Some(reader.top_key_block()?.ok_or(Error::Callback)?), false),
        ExpiryQuery::Header(h, micro) => (reader.header(h)?, micro),
        ExpiryQuery::Height(h, micro) => (reader.key_at(h)?, micro),
        ExpiryQuery::Transaction(h) => match reader.transaction(h)? {
            Some(Location::Block(block)) => (reader.header(block)?, true),
            _ => return Ok(None),
        },
    };
    header
        .map(|header| {
            cache_time(header, micro, reader, policy, now)
                .and_then(|n| date::format(&n).map_err(Into::into))
        })
        .transpose()
}

enum Tags {
    Any,
    List(Vec<(bool, String)>),
}
fn tags(value: &str) -> Result<Tags, Error> {
    if value.trim() == "*" {
        return Ok(Tags::Any);
    }
    let mut rest = value.as_bytes();
    let mut out = Vec::new();
    loop {
        while matches!(rest.first(), Some(b' ' | b'\t' | b',')) {
            rest = &rest[1..];
        }
        if rest.is_empty() {
            break;
        }
        let weak = rest.starts_with(b"W/");
        if weak {
            rest = &rest[2..];
        }
        if rest.first() != Some(&b'"') {
            return Err(Error::Header);
        }
        rest = &rest[1..];
        let end = rest.iter().position(|b| *b == b'"').ok_or(Error::Header)?;
        if !rest[..end]
            .iter()
            .all(|b| *b == 0x21 || (0x23..=0x7e).contains(b) || *b >= 0x80)
        {
            return Err(Error::Header);
        }
        out.push((
            weak,
            std::str::from_utf8(&rest[..end])
                .map_err(|_| Error::Header)?
                .into(),
        ));
        rest = &rest[end + 1..];
        while matches!(rest.first(), Some(b' ' | b'\t')) {
            rest = &rest[1..];
        }
        if !rest.is_empty() && rest.first() != Some(&b',') {
            return Err(Error::Header);
        }
    }
    if out.is_empty() {
        return Err(Error::Header);
    }
    Ok(Tags::List(out))
}
#[derive(Clone, Copy)]
enum Stage {
    Match,
    NoneMatch,
    Method,
    Tag,
    Expires,
    Done,
}
pub(super) enum Outcome {
    Continue(Headers),
    Terminal(Response),
}
enum Step {
    Policy,
    Query,
    Done(Outcome),
}
struct Flow {
    endpoint: Endpoint,
    get: bool,
    if_match: Option<String>,
    if_none_match: Option<String>,
    stage: Stage,
    not_modified: bool,
    tag: Option<Option<String>>,
    expires: Option<Option<String>>,
    headers: Headers,
    policy: Option<Arc<Policy>>,
    pending: Option<Pending>,
}
impl Flow {
    fn new(endpoint: Endpoint, method: &str, headers: &Headers) -> Self {
        Self {
            endpoint,
            get: method == "GET",
            if_match: headers.get("if-match").cloned(),
            if_none_match: headers.get("if-none-match").cloned(),
            stage: Stage::Match,
            not_modified: false,
            tag: None,
            expires: None,
            headers: Headers::new(),
            policy: None,
            pending: None,
        }
    }
    fn failed() -> Step {
        Step::Done(Outcome::Terminal(Response::empty(412)))
    }
    fn ensure_tag(&mut self) -> Result<Option<Step>, Error> {
        if self.tag.is_some() {
            return Ok(None);
        }
        let Some(policy) = &self.policy else {
            return Ok(Some(Step::Policy));
        };
        match prepare_tag(&self.endpoint, policy)? {
            Prepared::Value(value) => {
                self.tag = Some(value);
                Ok(None)
            }
            Prepared::Query(query) => {
                self.pending = Some(Pending::Tag(query));
                Ok(Some(Step::Query))
            }
        }
    }
    fn advance(&mut self) -> Result<Step, Error> {
        loop {
            match self.stage {
                Stage::Match => {
                    if let Some(value) = &self.if_match
                        && let Tags::List(list) = tags(value)?
                    {
                        if let Some(step) = self.ensure_tag()? {
                            return Ok(step);
                        }
                        if !self
                            .tag
                            .as_ref()
                            .and_then(Option::as_ref)
                            .is_some_and(|tag| list.iter().any(|(weak, v)| !weak && v == tag))
                        {
                            return Ok(Self::failed());
                        }
                    }
                    self.stage = Stage::NoneMatch;
                }
                Stage::NoneMatch => {
                    if let Some(value) = &self.if_none_match {
                        let matches = match tags(value)? {
                            Tags::Any => true,
                            Tags::List(list) => {
                                if let Some(step) = self.ensure_tag()? {
                                    return Ok(step);
                                }
                                let Some(tag) = self.tag.as_ref().and_then(Option::as_ref) else {
                                    return Ok(Self::failed());
                                };
                                list.iter().any(|(_, v)| v == tag)
                            }
                        };
                        if matches {
                            if !self.get {
                                return Ok(Self::failed());
                            }
                            self.not_modified = true;
                        }
                    }
                    self.stage = Stage::Method;
                }
                Stage::Method => self.stage = if self.get { Stage::Tag } else { Stage::Done },
                Stage::Tag => {
                    if let Some(step) = self.ensure_tag()? {
                        return Ok(step);
                    }
                    if let Some(tag) = self.tag.as_ref().and_then(Option::as_ref) {
                        self.headers.insert("etag".into(), format!("\"{tag}\""));
                    }
                    self.stage = Stage::Expires;
                }
                Stage::Expires => {
                    if self.expires.is_none() {
                        let Some(policy) = &self.policy else {
                            return Ok(Step::Policy);
                        };
                        match prepare_expiry(&self.endpoint, policy)? {
                            Prepared::Value(value) => self.expires = Some(value),
                            Prepared::Query(query) => {
                                self.pending = Some(Pending::Expiry(query));
                                return Ok(Step::Query);
                            }
                        }
                    }
                    if let Some(value) = self.expires.as_ref().and_then(Option::as_ref) {
                        self.headers.insert("expires".into(), value.clone());
                    }
                    self.stage = Stage::Done;
                }
                Stage::Done => {
                    let headers = std::mem::take(&mut self.headers);
                    return Ok(Step::Done(if self.not_modified {
                        let mut response = Response::empty(304);
                        response.headers = headers;
                        Outcome::Terminal(response)
                    } else {
                        Outcome::Continue(headers)
                    }));
                }
            }
        }
    }
    fn complete(
        &mut self,
        reader: &mut dyn Reader,
        now: &mut dyn FnMut() -> BigInt,
    ) -> Result<(), Error> {
        match self.pending.take().expect("metadata continuation") {
            Pending::Tag(query) => self.tag = Some(read_tag(query, reader)?),
            Pending::Expiry(query) => {
                self.expires = Some(read_expiry(
                    query,
                    reader,
                    self.policy.as_ref().expect("policy captured"),
                    now,
                )?)
            }
        }
        Ok(())
    }
    fn finish(mut self, reader: &mut dyn Reader) -> Result<Outcome, Error> {
        loop {
            self.complete(reader, &mut date::now)?;
            match self.advance()? {
                Step::Done(value) => return Ok(value),
                Step::Query => (),
                Step::Policy => unreachable!("one captured policy before query"),
            }
        }
    }
}

pub(super) async fn evaluate(
    parent: &runtime::Handle,
    config: &Config,
    importer: Option<&Arc<chain::Importer>>,
    operation: &Operation,
    method: &str,
    headers: &Headers,
) -> Result<(Outcome, Option<ReadCredits>), Response> {
    let mut flow = Flow::new(Endpoint::of(operation), method, headers);
    loop {
        match flow.advance().map_err(Error::response)? {
            Step::Done(value) => return Ok((value, None)),
            Step::Policy => {
                flow.policy = Some(match &parent.information.configuration {
                    Some(client) => client
                        .http_cache_policy()
                        .map_err(|_| Response::unavailable(false))?,
                    None => parent.information.http_cache.clone(),
                });
            }
            Step::Query => {
                if !parent.status().ready {
                    return Err(Response::unavailable(false));
                }
                let importer = importer.ok_or_else(|| Response::unavailable(false))?;
                let (permit, remaining) =
                    super::transport::admit_read(parent, config, importer, || {
                        importer.http_cache_query(flow.endpoint.weight())
                    })
                    .await?;
                let ticket = permit
                    .submit(move |reader| flow.finish(reader))
                    .map_err(super::transport::failure)?;
                let reply = tokio::time::timeout(remaining, ticket.wait_retained())
                    .await
                    .map_err(|_| Response::unavailable(false))?
                    .map_err(super::transport::failure)?;
                if !parent.status().ready
                    || parent
                        .importer()
                        .is_none_or(|live| !Arc::ptr_eq(&live, importer))
                {
                    return Err(Response::unavailable(false));
                }
                let outcome = reply.value.map_err(Error::response)?;
                if matches!(outcome, Outcome::Continue(_)) {
                    // Body query admission must work with the same single slot.
                    drop(reply.credits);
                    return Ok((outcome, None));
                }
                return Ok((outcome, Some(reply.credits)));
            }
        }
    }
}

#[cfg(test)]
mod tests;
