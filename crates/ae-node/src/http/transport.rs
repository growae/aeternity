use super::{
    Config,
    response::{self, Headers, Operation, Response},
};
use crate::runtime;
use ae_sync::chain::{self, query::Current};
use serde_json::json;
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
mod body;
mod io;
mod target;
use io::Socket;

struct Request {
    method: String,
    path: String,
    query: String,
    headers: Headers,
}
struct Read {
    request: Request,
    prefetched: Vec<u8>,
    http11: bool,
}
struct Head {
    request: Request,
    http11: bool,
    end: usize,
    // Relative to this header. A chunked body must go through the body reader.
    next: Option<usize>,
}
fn parse_head(bytes: &[u8], config: &Config) -> Result<Option<Head>, u16> {
    // Cowboy rejects these methods in its request-line parser, before
    // routing, CORS, height reads, or handler initialization.
    let line = bytes
        .split_inclusive(|byte| *byte == b'\n')
        .find(|line| *line != b"\r\n");
    if line.is_some_and(|line| {
        line.ends_with(b"\n") && (line.starts_with(b"CONNECT ") || line.starts_with(b"TRACE "))
    }) {
        return Err(501);
    }
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut request = httparse::Request::new(&mut headers);
    match request.parse(bytes) {
        Ok(httparse::Status::Complete(end)) => {
            if end > config.header_bytes {
                return Err(431);
            }
            let mut fields = Headers::new();
            for header in request.headers.iter() {
                insert_field(&mut fields, header)?;
            }
            finish_head(&request, fields, end, config)
        }
        Ok(httparse::Status::Partial) if bytes.len() >= config.header_bytes => Err(431),
        Ok(httparse::Status::Partial) => Ok(None),
        Err(httparse::Error::TooManyHeaders) => parse_many_fields(bytes, config),
        Err(_) => Err(400),
    }
}

// Cowboy checks the current number of distinct field names before each
// line. Repeated fields can therefore exceed the parser's stack capacity.
const MAX_FIELD_NAMES: usize = 100;

fn insert_field(fields: &mut Headers, header: &httparse::Header<'_>) -> Result<(), u16> {
    if fields.len() >= MAX_FIELD_NAMES {
        return Err(431);
    }
    let key = header.name.to_ascii_lowercase();
    let value = std::str::from_utf8(header.value).map_err(|_| 400u16)?;
    if let Some(previous) = fields.get_mut(&key) {
        if matches!(
            key.as_str(),
            "host" | "content-length" | "transfer-encoding"
        ) {
            return Err(400);
        }
        previous.push_str(", ");
        previous.push_str(value);
    } else {
        fields.insert(key, value.to_owned());
    }
    Ok(())
}

// Keep the normal request path on the stack. For a larger field list use
// one reusable line buffer and the same httparse grammar and field rules.
// Stop at the original terminator so body and pipeline offsets stay intact.
fn parse_many_fields(bytes: &[u8], config: &Config) -> Result<Option<Head>, u16> {
    let bounded = &bytes[..bytes.len().min(config.header_bytes)];
    let mut lines = bounded.split_inclusive(|b| *b == b'\n');
    let blank = |line: &[u8]| line == b"\r\n" || line == b"\n";
    let mut end = 0usize;
    let Some(start) = lines.find(|line| {
        end += line.len();
        !blank(line)
    }) else {
        return Err(400);
    };
    // Wait for the full head before allocating or folding any fields.
    if !lines.clone().any(blank) {
        return if bytes.len() >= config.header_bytes {
            Err(431)
        } else {
            Ok(None)
        };
    }
    let mut start = start.to_vec();
    start.extend_from_slice(b"\r\n");
    let mut request = httparse::Request::new(&mut []);
    if !request.parse(&start).map_err(|_| 400u16)?.is_complete() {
        return Err(400);
    }
    let mut fields = Headers::new();
    let mut scratch = Vec::new();
    for line in lines {
        end += line.len();
        if blank(line) {
            return finish_head(&request, fields, end, config);
        }
        scratch.clear();
        scratch.extend_from_slice(line);
        scratch.extend_from_slice(b"\r\n");
        let mut slot = [httparse::EMPTY_HEADER; 1];
        let Ok(httparse::Status::Complete((used, [field]))) =
            httparse::parse_headers(&scratch, &mut slot)
        else {
            return Err(400);
        };
        if used != scratch.len() {
            return Err(400);
        }
        insert_field(&mut fields, field)?;
    }
    Err(400)
}

fn finish_head(
    request: &httparse::Request<'_, '_>,
    fields: Headers,
    end: usize,
    config: &Config,
) -> Result<Option<Head>, u16> {
    let method = request.method.ok_or(400u16)?.to_owned();
    if matches!(method.as_str(), "CONNECT" | "TRACE") {
        return Err(501);
    }
    let uri = request.path.ok_or(400u16)?;
    if request.version == Some(1) && fields.get("host").is_none_or(String::is_empty) {
        return Err(400);
    }
    let (path, query) = target::split(&method, uri, fields.get("host").map(String::as_str))?;
    if fields.contains_key("transfer-encoding") {
        if fields.contains_key("content-length") {
            return Err(400);
        }
        if !fields["transfer-encoding"].eq_ignore_ascii_case("chunked") {
            return Err(400);
        }
    }
    let length = if let Some(length) = fields.get("content-length") {
        if length.is_empty() || !length.bytes().all(|b| b.is_ascii_digit()) {
            return Err(400);
        }
        let length = length.parse::<u64>().map_err(|_| 413u16)?;
        if length > config.body_bytes as u64 {
            return Err(413);
        }
        length as usize
    } else {
        0
    };
    let http11 = request.version == Some(1);
    let next = if persistent(&fields, http11)? && !fields.contains_key("transfer-encoding") {
        end.checked_add(length)
    } else {
        None
    };
    Ok(Some(Head {
        request: Request {
            method,
            path: path.into(),
            query: query.into(),
            headers: fields,
        },
        end,
        http11,
        next,
    }))
}

#[derive(Default)]
struct Pipeline {
    ready: std::collections::VecDeque<Head>,
    pending: Vec<u8>,
    wait_for_data: bool,
}
impl Pipeline {
    // Cowboy parses a receive buffer before processing stream replies. Keep
    // the parsed heads in order, but leave all bodies with their own handlers.
    fn parse_buffer(&mut self, mut bytes: &[u8], config: &Config, limit: usize) -> Result<(), u16> {
        while !bytes.is_empty() && self.ready.len() < limit {
            let Some(head) = parse_head(bytes, config)? else {
                break;
            };
            let rest = head.next.and_then(|offset| bytes.get(offset..));
            self.ready.push_back(head);
            let Some(rest) = rest else { break };
            bytes = rest;
        }
        Ok(())
    }
    async fn read(
        &mut self,
        stream: &mut Socket,
        config: &Config,
        limit: usize,
    ) -> Result<Option<Read>, u16> {
        let deadline = tokio::time::Instant::now() + config.protocol.request_timeout;
        let mut bytes = std::mem::take(&mut self.pending);
        let mut waiting = std::mem::take(&mut self.wait_for_data);
        loop {
            if !waiting {
                if self.ready.is_empty() {
                    self.parse_buffer(&bytes, config, limit)?;
                }
                if let Some(head) = self.ready.pop_front() {
                    bytes.drain(..head.end);
                    return Ok(Some(Read {
                        request: head.request,
                        http11: head.http11,
                        prefetched: bytes,
                    }));
                }
            }
            if !waiting && bytes.len() >= config.header_bytes {
                return Err(431);
            }
            let mut chunk = [0; 2048];
            let count = config
                .header_bytes
                .saturating_sub(bytes.len())
                .clamp(1, chunk.len());
            let n = match tokio::time::timeout_at(deadline, stream.read(&mut chunk[..count])).await
            {
                Ok(Ok(0)) | Err(_) if waiting => return Ok(None),
                Ok(Ok(0)) => return if bytes.is_empty() { Ok(None) } else { Err(400) },
                Ok(Ok(n)) => n,
                Ok(Err(_)) => return Ok(None),
                Err(_) => {
                    return if bytes.windows(2).any(|w| w == b"\r\n") {
                        Err(408)
                    } else {
                        Ok(None)
                    };
                }
            };
            waiting = false;
            bytes.extend_from_slice(&chunk[..n]);
        }
    }
}
fn persistent(headers: &Headers, http11: bool) -> Result<bool, u16> {
    let Some(value) = headers.get("connection") else {
        return Ok(http11);
    };
    let mut tokens = vec![];
    for part in value.split(',') {
        let part = part.trim_matches([' ', '\t']);
        if part.is_empty() {
            continue;
        }
        if !part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        {
            return Err(400);
        }
        tokens.push(part);
    }
    if tokens.is_empty() {
        return Err(400);
    }
    Ok(if http11 {
        !tokens.iter().any(|t| t.eq_ignore_ascii_case("close"))
    } else {
        tokens.iter().any(|t| t.eq_ignore_ascii_case("keep-alive"))
    })
}
pub(super) fn path_segments(path: &str) -> Option<Vec<Vec<u8>>> {
    // Cowboy splits before percent-decoding: an encoded slash remains inside
    // one binding. A trailing separator is ignored, interior empty segments
    // remain, and decoded dot segments are removed before route matching.
    let mut raw: Vec<_> = path.strip_prefix('/')?.split('/').collect();
    if raw.last() == Some(&"") {
        raw.pop();
    }
    let mut parts = Vec::new();
    for segment in raw {
        let bytes = decode_bytes(segment, false)?;
        match bytes.as_slice() {
            b"." => (),
            b".." => {
                parts.pop();
            }
            // Preserve bindings exactly; JSON cleaning belongs at emission.
            _ => parts.push(bytes),
        }
    }
    Some(parts)
}
fn decode_bytes(value: &str, query: bool) -> Option<Vec<u8>> {
    let mut decoded = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'%' => {
                let high = char::from(bytes.next()?).to_digit(16)?;
                let low = char::from(bytes.next()?).to_digit(16)?;
                decoded.push((high * 16 + low) as u8);
            }
            b'+' if query => decoded.push(b' '),
            // cow_uri:urldecode only accepts literal path characters from
            // RFC 3986 pchar. Escapes above can carry arbitrary bytes, and
            // cow_qs handles the query separately.
            b if query || b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@".contains(&b) => {
                decoded.push(b)
            }
            _ => return None,
        }
    }
    Some(decoded)
}
pub(super) fn strings(query: &str) -> Result<bool, Response> {
    match query_value(query, b"int-as-string")? {
        None => Ok(false),
        Some(None) => Ok(true),
        Some(Some(value)) if value.eq_ignore_ascii_case(b"true") => Ok(true),
        Some(Some(value)) if value.eq_ignore_ascii_case(b"false") => Ok(false),
        Some(Some(_)) => Err(Response::stream_error(500)),
    }
}
pub(super) fn query_value(query: &str, name: &[u8]) -> Result<Option<Option<Vec<u8>>>, Response> {
    let mut selected = None;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair
            .split_once('=')
            .map_or((pair, None), |(k, v)| (k, Some(v)));
        if key.is_empty() {
            return Err(Response::stream_error(400));
        }
        let key = decode_bytes(key, true).ok_or_else(|| Response::stream_error(400))?;
        let value = match value {
            Some(v) => Some(decode_bytes(v, true).ok_or_else(|| Response::stream_error(400))?),
            None => None,
        };
        if key == name && selected.is_none() {
            selected = Some(value);
        }
    }
    Ok(selected)
}
async fn selected(
    parent: &runtime::Handle,
    config: &Config,
    captured: Option<&Arc<chain::Importer>>,
) -> Result<Current, Response> {
    if !parent.status().ready {
        return Err(Response::unavailable(false));
    }
    let importer = captured.ok_or_else(|| Response::unavailable(false))?;
    let read = async {
        let value = importer.current()?.wait().await?;
        if !parent.status().ready
            || parent
                .importer()
                .is_none_or(|live| !Arc::ptr_eq(&live, importer))
        {
            return Err(chain::Error::Stale);
        }
        Ok(value)
    };
    match tokio::time::timeout(config.timeout, read).await {
        Ok(Ok(current)) => Ok(current),
        Ok(Err(error)) => Err(failure(error)),
        Err(_) => Err(failure(chain::Error::Timeout)),
    }
}
// Keep queueing and execution within one HTTP deadline. The callback only
// reserves capacity. Decode parameters and submit the operation exactly once.
pub(super) async fn admit_read<T>(
    parent: &runtime::Handle,
    config: &Config,
    importer: &Arc<chain::Importer>,
    reserve: impl Fn() -> Result<T, chain::Error>,
) -> Result<(T, std::time::Duration), Response> {
    let start = tokio::time::Instant::now();
    let permit = importer
        .admit_read(config.timeout, reserve)
        .await
        .map_err(failure)?;
    if !parent.status().ready
        || parent
            .importer()
            .is_none_or(|live| !Arc::ptr_eq(&live, importer))
    {
        return Err(Response::unavailable(false));
    }
    Ok((permit, config.timeout.saturating_sub(start.elapsed())))
}

pub(super) fn failure(error: chain::Error) -> Response {
    match error {
        chain::Error::Busy => Response::unavailable(true),
        chain::Error::Storage(_) => Response::json(500, json!({"reason":"Internal server error"})),
        _ => Response::unavailable(false),
    }
}
#[cfg(test)]
fn plan(request: &Request, config: &Config) -> Result<(Operation, bool), Response> {
    plan_checked(request, config, || Ok(()))
}
fn route_checked(
    request: &Request,
    config: &Config,
    authorize_internal: impl FnOnce() -> Result<(), Response>,
) -> Result<(Operation, bool), Response> {
    if request.method == "OPTIONS" {
        return Err(Response::empty(200));
    }
    if path_segments(&request.path).is_none() {
        return Err(Response::empty(400));
    }
    let Some((v3, operation)) = response::route(&request.path, config) else {
        return Err(Response::empty(404));
    };
    if !matches!(operation, Operation::Specification) {
        negotiate(request, &operation, authorize_internal)?;
    }
    Ok((operation, v3))
}
#[cfg(test)]
fn plan_checked(
    request: &Request,
    config: &Config,
    authorize_internal: impl FnOnce() -> Result<(), Response>,
) -> Result<(Operation, bool), Response> {
    let (operation, v3) = route_checked(request, config, authorize_internal)?;
    validate_plan(request, v3, operation)
}
#[cfg(test)]
fn plan_routed(
    request: &Request,
    v3: bool,
    operation: Operation,
) -> Result<(Operation, bool), Response> {
    plan_routed_checked(request, v3, operation, || Ok(()))
}
#[cfg(test)]
fn plan_routed_checked(
    request: &Request,
    v3: bool,
    operation: Operation,
    authorize_internal: impl FnOnce() -> Result<(), Response>,
) -> Result<(Operation, bool), Response> {
    negotiate(request, &operation, authorize_internal)?;
    validate_plan(request, v3, operation)
}
fn negotiate(
    request: &Request,
    operation: &Operation,
    authorize_internal: impl FnOnce() -> Result<(), Response>,
) -> Result<(), Response> {
    let method = if matches!(operation, Operation::DeleteTransaction(_)) {
        "DELETE"
    } else if matches!(
        operation,
        Operation::Rosetta(_)
            | Operation::PostTransaction { .. }
            | Operation::PostKeyBlock { .. }
            | Operation::DryRun { .. }
            | Operation::Construction { .. }
    ) {
        "POST"
    } else {
        "GET"
    };
    if !matches!(
        request.method.as_str(),
        "GET" | "HEAD" | "POST" | "PUT" | "DELETE" | "CONNECT" | "OPTIONS" | "TRACE" | "PATCH"
    ) {
        return Err(Response::empty(501));
    }
    if request.method != method {
        let mut response = Response::empty(405);
        response.headers.insert("allow".into(), method.into());
        return Err(response);
    }
    if matches!(
        operation,
        Operation::DryRun {
            profile: super::dry_run::Profile::Internal,
            ..
        } | Operation::Construction { .. }
            | Operation::CheckTransaction { .. }
            | Operation::TokenSupply { .. }
    ) || matches!(operation, Operation::Internal { operation, .. } if operation.debug())
    {
        authorize_internal()?;
    }
    super::specification::negotiate_json(&request.headers)
}
fn validate_plan(
    request: &Request,
    v3: bool,
    mut operation: Operation,
) -> Result<(Operation, bool), Response> {
    if matches!(
        operation,
        Operation::Rosetta(_)
            | Operation::PostTransaction { .. }
            | Operation::PostKeyBlock { .. }
            | Operation::DryRun { .. }
            | Operation::Construction { .. }
    ) {
        body::validate_headers(&request.headers)?;
    }
    let strings = if v3
        && !matches!(
            operation,
            Operation::DeleteTransaction(_)
                | Operation::SyncStatus { .. }
                | Operation::Hyperchain(_)
                | Operation::PostTransaction { .. }
                | Operation::PostKeyBlock { .. }
                | Operation::DryRun { .. }
                | Operation::Construction { .. }
                | Operation::Internal {
                    operation: super::internal::Operation::Commitment
                        | super::internal::Operation::Beneficiary
                        | super::internal::Operation::ChannelCount,
                    ..
                }
        ) {
        strings(&request.query)?
    } else {
        false
    };
    if let Operation::Blocks { operation, v3 } = &operation {
        operation.validate_path(*v3)?;
    }
    if let Operation::Transactions { operation, .. } = &operation {
        operation.validate_path()?;
    }
    if let Operation::Accounts { operation, v3 } = &mut operation {
        operation.validate(*v3, &request.query)?;
    }
    if let Operation::Oracles { operation, .. } = &mut operation {
        operation.validate(&request.query)?;
    }
    if let Operation::TokenSupply { height, v3 } = &operation {
        super::supply::parse_height(height, *v3)?;
    }
    Ok((operation, strings))
}
pub(super) fn dispatch(
    plan: Result<(Operation, bool), Response>,
    result: Result<serde_json::Value, Response>,
) -> Response {
    match (plan, result) {
        (Ok((Operation::Rosetta(op), _)), Ok(body)) => {
            super::rosetta::finish(op, 200, body, Default::default())
        }
        (Ok((Operation::TokenSupply { v3, .. }, strings)), result) => super::supply::finish(
            result.map(|b| Response::json(200, b)).unwrap_or_else(|r| r),
            v3,
            strings,
        ),
        (Ok((Operation::CheckTransaction { v3, .. }, strings)), result) => {
            super::check_transaction::finish(
                result
                    .map(|body| Response::json(200, body))
                    .unwrap_or_else(|r| r),
                v3,
                strings,
            )
        }
        (Ok((Operation::DeleteTransaction(_), _)), result) => super::delete_transaction::finish(
            result
                .map(|body| Response::json(200, body))
                .unwrap_or_else(|r| r),
        ),
        (Ok((Operation::Internal { operation, v3 }, strings)), result) => {
            let response = result
                .map(|body| Response::json(200, body))
                .unwrap_or_else(|response| response);
            super::internal::finish(operation, v3, strings, response)
        }
        (Ok((Operation::Hyperchain(operation), _)), Ok(body)) => {
            super::hyperchain::finish(operation, body)
        }
        (Ok((Operation::GasPrices { v3 }, strings)), Ok(body)) => {
            super::gas::finish(body, v3, strings)
        }
        (Ok((Operation::GasPrices { .. }, _)), Err(response)) if response.status == 404 => {
            Response::invalid_response()
        }
        (Ok((Operation::ChainEnds { v3 }, strings)), Ok(body)) => {
            super::ends::finish(body, v3, strings)
        }
        (Ok((Operation::Parameters, strings)), Ok(body)) => {
            super::parameters::finish(body, strings)
        }
        (Ok((Operation::Settings, strings)), Ok(body)) => super::settings::finish(body, strings),
        (Ok((Operation::Currency, strings)), Ok(body)) => super::currency::finish(body, strings),
        (Ok((Operation::Channels { operation, v3 }, strings)), Ok(body)) => {
            super::channels::finish(&operation, body, v3, strings)
        }
        (Ok((Operation::Names { operation, v3 }, strings)), Ok(body)) => {
            super::names::finish(&operation, body, v3, strings)
        }
        (Ok((Operation::Oracles { operation, v3 }, strings)), Ok(body)) => {
            super::oracles::finish(&operation, body, v3, strings)
        }
        (Ok((Operation::Contracts { operation, v3 }, strings)), Ok(body)) => {
            super::contracts::finish(&operation, body, v3, strings)
        }
        (Ok((Operation::Accounts { operation, v3 }, strings)), Ok(body)) => {
            super::accounts::finish(&operation, body, v3, strings)
        }
        (Err(response), _) | (_, Err(response)) => response,
        (Ok((Operation::Transactions { operation, v3 }, strings)), Ok(body)) => {
            super::transactions::finish(&operation, body, v3, strings)
        }
        (Ok((Operation::SyncStatus { v3 }, _)), Ok(body)) => {
            if super::sync::valid_response(&body, v3) {
                Response::json(200, body)
            } else {
                Response::invalid_response()
            }
        }
        (Ok((Operation::Status { v3 }, strings)), Ok(mut body)) => {
            if strings {
                response::integers_as_strings(&mut body);
            }
            if super::status::valid_response(&body, v3) {
                Response::json(200, body)
            } else {
                Response::invalid_response()
            }
        }
        (
            Ok((
                Operation::Current { .. }
                | Operation::PeerPublicKey
                | Operation::Blocks { .. }
                | Operation::PendingKey
                | Operation::PostKeyBlock { .. }
                | Operation::PostTransaction { .. },
                // Dry-run normally returns its already validated raw body.
                strings,
            )),
            Ok(mut body),
        ) => {
            if strings {
                response::integers_as_strings(&mut body);
            }
            Response::json(200, body)
        }
        (
            Ok((
                Operation::Specification
                | Operation::DryRun { .. }
                | Operation::Construction { .. },
                _,
            )),
            Ok(_),
        ) => Response::internal(),
    }
}
pub(super) async fn exchange(
    stream: TcpStream,
    parent: runtime::Handle,
    config: Arc<Config>,
    posts: super::post::Service,
    dry_service: Option<super::dry_run::service::Service>,
    read_jobs: super::jobs::Handle,
) {
    let services = Services {
        parent: &parent,
        config: &config,
        posts: &posts,
        dry_service: dry_service.as_ref(),
        read_jobs: &read_jobs,
    };
    connection(stream, &config, &services).await;
}
trait Handler: Sync {
    fn response<'a>(
        &'a self,
        stream: &'a mut Socket,
        request: Result<Read, u16>,
        input: &'a mut body::Input,
        close: bool,
    ) -> impl Future<Output = bool> + Send + 'a;
}
impl Handler for Services<'_> {
    fn response<'a>(
        &'a self,
        stream: &'a mut Socket,
        request: Result<Read, u16>,
        input: &'a mut body::Input,
        close: bool,
    ) -> impl Future<Output = bool> + Send + 'a {
        respond(stream, self, request, input, close)
    }
}
async fn connection(stream: TcpStream, config: &Config, handler: &impl Handler) {
    let mut stream = Socket::new(stream);
    let mut pipeline = Pipeline::default();
    for number in 1..=config.protocol.max_keepalive {
        let mut request = match pipeline
            .read(
                &mut stream,
                config,
                config.protocol.max_keepalive - number + 1,
            )
            .await
        {
            Ok(Some(request)) => Ok(request),
            Ok(None) => break,
            Err(status) => {
                let _ = tokio::time::timeout(
                    config.timeout,
                    write(&mut stream, Response::stream_error(status), true, false),
                )
                .await;
                break;
            }
        };
        let close = number == config.protocol.max_keepalive
            || request.as_ref().map_or(true, |r| {
                !persistent(&r.request.headers, r.http11).unwrap_or(false)
            });
        let mut input = match &mut request {
            Ok(r) => body::Input::new(&r.request.headers, std::mem::take(&mut r.prefetched)),
            Err(_) => body::Input::new(&Headers::new(), vec![]),
        };
        let inactivity = stream.inactivity(config.protocol.idle_timeout);
        let again = tokio::select! {
            biased;
            _ = inactivity => false,
            again = handler.response(&mut stream, request, &mut input, close) => again,
        };
        if !again {
            break;
        }
        pipeline.wait_for_data = input.wait_for_data;
        pipeline.pending = input.leftover();
    }
    // Half-close before bounded draining so an unread request does not reset
    // a response already written. This never extends the reusable-body limit.
    let _ = tokio::time::timeout(config.timeout, stream.shutdown()).await;
    let _ = tokio::time::timeout(std::time::Duration::from_millis(100), async {
        let mut remaining = config.header_bytes + config.body_bytes;
        let mut buffer = [0; 2048];
        while remaining > 0 {
            let count = remaining.min(buffer.len());
            match stream.read(&mut buffer[..count]).await {
                Ok(0) | Err(_) => break,
                Ok(n) => remaining -= n,
            }
        }
    })
    .await;
}
struct Services<'a> {
    parent: &'a runtime::Handle,
    config: &'a Config,
    posts: &'a super::post::Service,
    dry_service: Option<&'a super::dry_run::service::Service>,
    read_jobs: &'a super::jobs::Handle,
}
fn specification_response(cache: &super::specification::Cache, request: &Request) -> Response {
    cache
        .snapshot()
        .map(|snapshot| snapshot.respond(&request.method, &request.headers))
        .unwrap_or_else(|_| Response::stream_error(500))
}
async fn respond(
    stream: &mut Socket,
    services: &Services<'_>,
    request: Result<Read, u16>,
    input: &mut body::Input,
    mut close: bool,
) -> bool {
    let Services {
        parent,
        config,
        posts,
        dry_service,
        read_jobs,
    } = *services;
    // Capture one owner before the header marker. Cached height does not need
    // a read-work slot, so preflight and overload responses keep their marker.
    let captured = parent.importer().filter(|_| parent.status().ready);
    let mut height = captured.as_ref().and_then(|i| i.cached_height());
    // Capture the installed CORS and debug getters from a single revision.
    // Direct services retain their own listener and bound settings.
    let origin = request
        .as_ref()
        .is_ok_and(|read| read.request.headers.contains_key("origin"));
    let live = parent
        .information
        .configuration
        .as_ref()
        .filter(|_| origin || config.target == super::Target::Internal)
        .map(|client| client.http_request_policy());
    let (mut preplan, request, http11) = match request {
        Ok(Read {
            request, http11, ..
        }) => (
            route_checked(&request, config, || match &live {
                Some(Ok(policy)) => super::dry_run::service::check_internal(policy.debug.clone()),
                Some(Err(_)) => Err(Response::unavailable(false)),
                None => parent.information.dry_run.authorize_internal(),
            }),
            request,
            http11,
        ),
        Err(status) => (
            Err(Response::empty(status)),
            Request {
                method: String::new(),
                path: String::new(),
                query: String::new(),
                headers: Headers::new(),
            },
            false,
        ),
    };
    let cors = match (origin, &live) {
        (false, _) => None,
        (true, None) => Some(&config.cors),
        (true, Some(policy)) => {
            let selected = policy.as_ref().ok().and_then(|p| p.cors.as_deref().ok());
            if selected.is_none() {
                preplan = Err(Response::unavailable(false));
            }
            selected
        }
    };
    if height.is_none() {
        // This is only the pre-handler height marker, not the Current payload.
        // A queued Current request must read its payload after admission.
        height = selected(parent, config, captured.as_ref())
            .await
            .ok()
            .map(|s| s.height);
    }
    let mut cache_credits = None;
    let mut cache_headers = Headers::new();
    let mut plan = match preplan {
        Ok((Operation::Specification, _)) => Err(specification_response(
            &parent.information.http_specification,
            &request,
        )),
        Ok((operation, v3)) => {
            let outcome = tokio::select! {
                result = super::cache::evaluate(parent, config, captured.as_ref(), &operation, &request.method, &request.headers) => result,
                _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
            };
            match outcome {
                Ok((super::cache::Outcome::Continue(headers), credits)) => {
                    debug_assert!(credits.is_none());
                    cache_headers = headers;
                    validate_plan(&request, v3, operation)
                }
                Ok((super::cache::Outcome::Terminal(response), credits)) => {
                    cache_credits = credits;
                    Err(response)
                }
                Err(response) => Err(response),
            }
        }
        Err(response) => Err(response),
    };
    let mut read_lease = None;
    if plan.as_ref().is_ok_and(|(operation, _)| {
        super::jobs::is_read(operation) && !matches!(operation, Operation::Rosetta(_))
    }) {
        let admitted = tokio::select! {
            result = super::jobs::admit(read_jobs, parent, config) => result,
            _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
        };
        match admitted {
            Ok(lease) => read_lease = Some(lease),
            Err(response) => plan = Err(response),
        }
    }
    let selected = if matches!(plan, Ok((Operation::Current { .. }, _))) {
        selected(parent, config, captured.as_ref()).await
    } else {
        Err(Response::unavailable(false))
    };
    let mut update_lease = None;
    if plan
        .as_ref()
        .is_ok_and(|(operation, _)| super::jobs::update::in_transport(operation))
    {
        let deadline = tokio::time::Instant::now() + config.timeout;
        let admission = posts.dispatch();
        let admitted = tokio::select! {
            result = admission.acquire(|| {
                if parent.status().ready && tokio::time::Instant::now() < deadline {
                    Ok(())
                } else { Err(Response::unavailable(false)) }
            }) => result,
            _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
        };
        match admitted {
            Ok(lease) => update_lease = Some(lease),
            Err(response) => plan = Err(response),
        }
    }
    let mut validators = super::cache::Validators::Captured(cache_headers);
    let headers = request.headers;
    let query = request.query;
    let mut retained = None;
    let mut rendered = None;
    let mut post_credits = None;
    let mut dry_receipt = None;
    let mut pending_candidate = None;
    let mut account_pool_credits = None;
    let mut construction_pool_credits = None;
    let mut rosetta_pool_credits = None;
    let mut rosetta_block_receipt = None;
    let mut internal_update = None;
    let result = match &plan {
        Ok((Operation::TokenSupply { height, v3 }, strings)) => {
            let result = tokio::select! {
                result=super::supply::query(parent,config,posts,captured.as_ref(),height,(*v3,*strings))=>result,
                _=input.monitor(stream,config.header_bytes)=>Err(Response::empty(400)),
            };
            match result {
                Ok((reply, update)) => {
                    retained = Some(reply.credits);
                    internal_update = Some(update);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::CheckTransaction { hash, v3 }, strings)) => {
            let result = tokio::select! {
                result=super::check_transaction::query(parent,config,posts,dry_service,hash.clone(),*v3,*strings)=>result,
                _=input.monitor(stream,config.header_bytes)=>Err(Response::empty(400)),
            };
            match result {
                Ok((reply, receipt)) => {
                    internal_update = reply.update;
                    post_credits = reply.credits;
                    dry_receipt = receipt;
                    rendered = Some(reply.response);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::DeleteTransaction(hash), _)) => {
            match super::delete_transaction::query(parent, config, posts, hash.clone()).await {
                Ok(reply) => {
                    internal_update = reply.update;
                    post_credits = reply.credits;
                    rendered = Some(reply.response);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Internal { operation, v3 }, strings)) => {
            match super::internal::query(parent, config, posts, *operation, *v3, *strings, query)
                .await
            {
                Ok(reply) => {
                    internal_update = reply.update;
                    post_credits = reply.credits;
                    rendered = Some(reply.response);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Rosetta(operation), _)) => {
            let request = super::rosetta::Request {
                operation: *operation,
                body: super::post::Body::Complete(Vec::new()),
                importer: captured.clone(),
                replay: dry_service.cloned(),
                read_jobs: read_jobs.clone(),
            };
            match rosetta(
                stream,
                &headers,
                input,
                posts,
                parent.clone(),
                config,
                (request, http11),
            )
            .await
            {
                Ok(reply) => {
                    post_credits = Some(reply.credits);
                    rosetta_pool_credits = reply.value.pool_credits;
                    dry_receipt = reply.value.replay;
                    rosetta_block_receipt = reply.value.block;
                    rendered = Some(reply.value.response);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Construction { endpoint, v3 }, _)) => {
            let request = super::construction::service::Request {
                endpoint: *endpoint,
                v3: *v3,
                query,
                body: super::post::Body::Complete(Vec::new()),
                importer: captured.clone(),
            };
            match construct(
                stream,
                &headers,
                input,
                posts,
                parent.clone(),
                config,
                (request, http11),
            )
            .await
            {
                Ok(reply) => {
                    post_credits = Some(reply.credits);
                    construction_pool_credits = reply.value.pool_credits;
                    rendered = Some(reply.value.response);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Hyperchain(operation), _)) => {
            match super::hyperchain::query(parent, config, captured.as_ref(), *operation).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::DryRun { v3, profile }, _)) => {
            match dry_service.as_ref().filter(|_| captured.is_some()) {
                None => Err(Response::unavailable(false)),
                Some(service) => match dry_run(
                    stream,
                    &headers,
                    input,
                    service,
                    config,
                    (*v3, *profile, query, http11),
                    (posts.dispatch(), parent.clone()),
                )
                .await
                {
                    Ok(mut held) => {
                        rendered = Some(super::dry_run::service::response(&mut held));
                        dry_receipt = Some(held);
                        Err(Response::unavailable(false))
                    }
                    Err(response) => Err(response),
                },
            }
        }
        Ok((Operation::GasPrices { v3 }, strings)) => {
            match super::gas::query(parent, config, captured.as_ref(), *v3, *strings).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::ChainEnds { v3 }, strings)) => {
            match super::ends::query(parent, config, captured.as_ref(), *v3, *strings).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Parameters, strings)) => {
            match super::parameters::query(parent, config, captured.as_ref(), *strings).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Settings, strings)) => {
            match super::settings::query(parent, config, captured.as_ref(), *strings).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    account_pool_credits = Some(reply.value.pool_credits);
                    rendered = Some(reply.value.response);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Currency, strings)) => {
            match super::currency::query(parent, config, captured.as_ref(), *strings).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Channels { operation, v3 }, strings)) => {
            match super::channels::query(
                parent,
                config,
                captured.as_ref(),
                operation,
                *v3,
                *strings,
            )
            .await
            {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Names { operation, v3 }, strings)) => {
            match super::names::query(parent, config, captured.as_ref(), operation, *v3, *strings)
                .await
            {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Oracles { operation, v3 }, strings)) => {
            match super::oracles::query(parent, config, captured.as_ref(), operation, *v3, *strings)
                .await
            {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Contracts { operation, v3 }, strings)) => {
            match super::contracts::query(
                parent,
                config,
                captured.as_ref(),
                operation,
                *v3,
                *strings,
            )
            .await
            {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Accounts { operation, v3 }, strings)) => {
            match super::accounts::query(
                parent,
                config,
                captured.as_ref(),
                operation,
                *v3,
                *strings,
            )
            .await
            {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    account_pool_credits = reply.value.pool_credits;
                    rendered = Some(reply.value.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::PendingKey, _)) => {
            match super::pending::query(parent, config, captured.as_ref()).await {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    pending_candidate = Some(reply.candidate);
                    Ok(reply.value)
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::PostKeyBlock { v3 }, _)) => {
            let request = super::key_block::service::Submission {
                v3: *v3,
                query,
                importer: captured.clone(),
                body: super::post::Body::Complete(Vec::new()),
            };
            match post_key_block(
                stream,
                &headers,
                input,
                posts,
                parent.clone(),
                config,
                (request, http11),
            )
            .await
            {
                Ok(reply) => {
                    post_credits = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::PostTransaction { v3 }, _)) => {
            match post(
                stream,
                &headers,
                input,
                posts,
                parent.clone(),
                config,
                (*v3, query, http11),
            )
            .await
            {
                Ok(reply) => {
                    post_credits = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Transactions { operation, v3 }, strings)) => {
            match super::transactions::query(
                parent,
                config,
                captured.as_ref(),
                operation,
                *v3,
                *strings,
                &mut validators,
            )
            .await
            {
                Ok(reply) => {
                    retained = Some(reply.credits);
                    rendered = Some(reply.value);
                    Err(Response::unavailable(false))
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Current { height }, _)) => selected.map(|s| response::current(s, *height)),
        Ok((Operation::SyncStatus { .. }, _)) => super::sync::query(parent, config).await,
        Ok((Operation::PeerPublicKey, _)) => super::key::query(parent, config).await,
        Ok((Operation::Status { .. }, _)) => super::status::query(parent, config).await,
        Ok((Operation::Blocks { operation, v3 }, _)) => {
            match super::blocks::query(
                parent,
                config,
                captured.as_ref(),
                operation,
                *v3,
                &mut validators,
            )
            .await
            {
                Ok(reply) => {
                    // Keep the reader credits through hash encoding and output,
                    // independently of the dispatcher's HTTP queue lease.
                    retained = Some(reply.credits);
                    super::blocks::body(operation, reply.value)
                }
                Err(response) => Err(response),
            }
        }
        Ok((Operation::Specification, _)) => Err(Response::internal()),
        Err(_) => Err(Response::unavailable(false)),
    };
    // The native job ends with the dispatcher callback, not the HTTP writer.
    // Query/render credits below retain their independent existing lifetime.
    drop(read_lease);
    drop(update_lease);
    let mut response = rendered.unwrap_or_else(|| dispatch(plan, result));
    validators.apply(&headers, &mut response);
    response.stamp_cors(cors, &headers, height);
    close |= response.status == 408;
    let written = matches!(
        tokio::time::timeout(config.timeout, async {
            #[cfg(feature = "test-support")]
            config.output_probe.before_write(response.status).await;
            write(stream, response, close, http11).await
        })
        .await,
        Ok(Ok(()))
    );
    drop(cache_credits);
    drop(retained);
    drop(post_credits);
    drop(dry_receipt);
    drop(pending_candidate);
    drop(account_pool_credits);
    drop(construction_pool_credits);
    drop(rosetta_pool_credits);
    drop(rosetta_block_receipt);
    drop(internal_update);
    written && !close && input.finish(stream, config).await
}

async fn construct(
    stream: &mut Socket,
    headers: &Headers,
    input: &mut body::Input,
    posts: &super::post::Service,
    parent: runtime::Handle,
    config: &Config,
    options: (super::construction::service::Request, bool),
) -> Result<ae_sync::blocking::Retained<super::construction::service::Completed>, Response> {
    let (mut request, http11) = options;
    let reservation = posts.reserve_construction(config)?;
    if http11
        && headers
            .get("expect")
            .is_some_and(|e| e.eq_ignore_ascii_case("100-continue"))
    {
        tokio::time::timeout(
            config.timeout,
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n"),
        )
        .await
        .map_err(|_| Response::empty(408))?
        .map_err(|_| Response::empty(400))?;
    }
    request.body = body::read(stream, input, config).await?;
    tokio::select! {
        result = super::construction::service::submit(posts, reservation, parent, config, request) => result,
        _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
    }
}
async fn rosetta(
    stream: &mut Socket,
    headers: &Headers,
    input: &mut body::Input,
    posts: &super::post::Service,
    parent: runtime::Handle,
    config: &Config,
    options: (super::rosetta::Request, bool),
) -> Result<ae_sync::blocking::Retained<super::rosetta::Completed>, Response> {
    let (mut request, http11) = options;
    let reservation = if matches!(
        request.operation,
        super::rosetta::Operation::Metadata
            | super::rosetta::Operation::NetworkStatus
            | super::rosetta::Operation::AccountBalance
            | super::rosetta::Operation::Block
            | super::rosetta::Operation::BlockTransaction
            | super::rosetta::Operation::MempoolTransaction
    ) {
        posts.reserve_construction(config)?
    } else {
        posts.reserve(config)?
    };
    if http11
        && headers
            .get("expect")
            .is_some_and(|e| e.eq_ignore_ascii_case("100-continue"))
    {
        tokio::time::timeout(
            config.timeout,
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n"),
        )
        .await
        .map_err(|_| Response::empty(408))?
        .map_err(|_| Response::empty(400))?;
    }
    request.body = body::read(stream, input, config).await?;
    tokio::select! {
        result = super::rosetta::submit(posts, reservation, parent, config, request) => result,
        _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
    }
}
async fn post_key_block(
    stream: &mut Socket,
    headers: &Headers,
    input: &mut body::Input,
    posts: &super::post::Service,
    parent: runtime::Handle,
    config: &Config,
    options: (super::key_block::service::Submission, bool),
) -> Result<ae_sync::blocking::Retained<Response>, Response> {
    let (mut request, http11) = options;
    let reservation = posts.reserve(config)?;
    if http11
        && headers
            .get("expect")
            .is_some_and(|e| e.eq_ignore_ascii_case("100-continue"))
    {
        tokio::time::timeout(
            config.timeout,
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n"),
        )
        .await
        .map_err(|_| Response::empty(408))?
        .map_err(|_| Response::empty(400))?;
    }
    request.body = body::read(stream, input, config).await?;
    tokio::select! {
        result = super::key_block::service::submit(posts, reservation, parent, config, request) => result,
        _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
    }
}
async fn post(
    stream: &mut Socket,
    headers: &Headers,
    input: &mut body::Input,
    posts: &super::post::Service,
    parent: runtime::Handle,
    config: &Config,
    options: (bool, String, bool),
) -> Result<ae_sync::blocking::Retained<Response>, Response> {
    let (v3, query, http11) = options;
    let reservation = posts.reserve(config)?;
    if http11
        && headers
            .get("expect")
            .is_some_and(|e| e.eq_ignore_ascii_case("100-continue"))
    {
        tokio::time::timeout(
            config.timeout,
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n"),
        )
        .await
        .map_err(|_| Response::empty(408))?
        .map_err(|_| Response::empty(400))?;
    }
    let body = body::read(stream, input, config).await?;
    super::post::submit(posts, reservation, parent, config, body, (v3, query)).await
}
async fn dry_run(
    stream: &mut Socket,
    headers: &Headers,
    input: &mut body::Input,
    service: &super::dry_run::service::Service,
    config: &Config,
    options: (bool, super::dry_run::Profile, String, bool),
    dispatch: (super::jobs::update::Admission, runtime::Handle),
) -> Result<super::dry_run::service::Receipt, Response> {
    let (v3, profile, query, http11) = options;
    let reservation = service.reserve(config.timeout)?;
    if http11
        && headers
            .get("expect")
            .is_some_and(|e| e.eq_ignore_ascii_case("100-continue"))
    {
        tokio::time::timeout(
            config.timeout,
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n"),
        )
        .await
        .map_err(|_| Response::empty(408))?
        .map_err(|_| Response::empty(400))?;
    }
    let body = body::read(stream, input, config).await?;
    let (body, more) = match body {
        super::post::Body::Complete(b) => (b, false),
        super::post::Body::More(b) => (b, true),
    };
    let ticket = service.submit(
        reservation,
        crate::dry_run_worker::pipeline::Request {
            body,
            more,
            query,
            v3,
            profile,
        },
        dispatch,
    )?;
    tokio::select! {
        result = ticket.wait_retained() => result.map_err(super::dry_run::service::admission_error),
        _ = input.monitor(stream, config.header_bytes) => Err(Response::empty(400)),
    }
}
// cow_http:response/3 uses the same HTTP/1.1 status line for both request versions.
fn status_line(status: u16) -> String {
    let phrase = match status {
        200 => "OK",
        304 => "Not Modified",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        408 => "Request Timeout",
        410 => "Gone",
        412 => "Precondition Failed",
        413 => "Request Entity Too Large",
        414 => "Request-URI Too Long",
        415 => "Unsupported Media Type",
        417 => "Expectation Failed",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "Error",
    };
    format!("HTTP/1.1 {status} {phrase}\r\n")
}

async fn write(
    stream: &mut Socket,
    mut response: Response,
    close: bool,
    http11: bool,
) -> std::io::Result<()> {
    if close {
        response.headers.insert("connection".into(), "close".into());
    } else if !http11 {
        response
            .headers
            .insert("connection".into(), "keep-alive".into());
    }
    response.stamp_standard()?;
    if response.status == 304 {
        response.headers.remove("content-length");
        response.body.clear();
    } else {
        response
            .headers
            .insert("content-length".into(), response.body.len().to_string());
    }
    let mut header = status_line(response.status);
    for (name, value) in response.headers {
        header.push_str(&format!("{name}: {value}\r\n"));
    }
    header.push_str("\r\n");
    stream
        .write_response(header.as_bytes(), &response.body)
        .await
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod persistence;

#[cfg(test)]
mod specification_tests;
