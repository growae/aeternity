// aehttp_spec / aehttp_spec_handler at aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::response::{Headers, Response};
use sha1::{Digest, Sha1};
use std::sync::{Arc, Mutex};

mod negotiation;
#[cfg(test)]
mod tests;

const VERSION_BYTES: usize = 1024;
const DOCUMENT_BYTES: usize = 2 << 20;
const VERSION_TOKEN: &[u8] = b"\"__AETERNITY_BUILD_VERSION__\"";

// Both REST handlers offer only application/json to Cowboy.
pub(super) fn negotiate_json(headers: &Headers) -> Result<(), Response> {
    match negotiation::accepts_json(headers.get("accept").map(String::as_str)) {
        Ok(true) => Ok(()),
        Ok(false) => Err(Response::empty(406)),
        Err(()) => Err(Response::empty(400)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Error {
    Limit,
    Version,
    Asset,
    Cache,
    Unprepared,
}

// The application prewarms this successful-only cache before opening any
// ordinary HTTP listener. Request handlers only acquire the captured value.
#[derive(Debug, Default)]
pub(crate) struct Cache {
    value: Mutex<Option<Arc<Snapshot>>>,
}
impl Cache {
    pub(crate) fn prepare(&self, version: &[u8]) -> Result<Arc<Snapshot>, Error> {
        self.prepare_with(|| Snapshot::new(include_bytes!("specification/oas3.json"), version))
    }
    fn prepare_with(
        &self,
        initialize: impl FnOnce() -> Result<Snapshot, Error>,
    ) -> Result<Arc<Snapshot>, Error> {
        let mut value = self.value.lock().map_err(|_| Error::Cache)?;
        if let Some(snapshot) = value.as_ref() {
            return Ok(snapshot.clone());
        }
        let snapshot = Arc::new(initialize()?);
        *value = Some(snapshot.clone());
        Ok(snapshot)
    }
    pub(crate) fn snapshot(&self) -> Result<Arc<Snapshot>, Error> {
        self.value
            .lock()
            .map_err(|_| Error::Cache)?
            .clone()
            .ok_or(Error::Unprepared)
    }
}

#[derive(Debug)]
pub(crate) struct Snapshot {
    body: Box<[u8]>,
    tag: String,
}
impl Snapshot {
    fn new(template: &[u8], version: &[u8]) -> Result<Self, Error> {
        let body = render(template, version)?;
        let tag = hex::encode_upper(Sha1::digest(&body));
        Ok(Self {
            body: body.into_boxed_slice(),
            tag,
        })
    }
    pub(crate) fn body(&self) -> &[u8] {
        &self.body
    }
    pub(crate) fn tag(&self) -> &str {
        &self.tag
    }
    pub(super) fn respond(&self, method: &str, headers: &Headers) -> Response {
        if !matches!(
            method,
            "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
        ) {
            return Response::empty(501);
        }
        if method != "GET" {
            let mut response = Response::empty(405);
            response.headers.insert("allow".into(), "GET".into());
            return response;
        }
        if let Err(error) = negotiate_json(headers) {
            return error;
        }
        // Cowboy selects the media type before resource preconditions, then
        // its terminal respond removes Content-Type when no body was set.
        if let Some(value) = headers.get("if-match") {
            match negotiation::tags(value, self.tag()) {
                Ok(matched) if matched.any || matched.strong => (),
                Ok(_) => return Response::empty(412),
                Err(()) => return Response::stream_error(400),
            }
        }
        if let Some(value) = headers.get("if-none-match") {
            match negotiation::tags(value, self.tag()) {
                Ok(matched) if matched.any || matched.weak => {
                    let mut response = Response::empty(304);
                    self.stamp_tag(&mut response);
                    return response;
                }
                Ok(_) => (),
                Err(()) => return Response::stream_error(400),
            }
        }
        // No last_modified, expires or ranges callbacks are exported. Their
        // request headers do not synthesize metadata or partial responses.
        let mut response = Response::raw_json(200, self.body().to_vec());
        self.stamp_tag(&mut response);
        response
    }
    fn stamp_tag(&self, response: &mut Response) {
        response
            .headers
            .insert("etag".into(), format!("\"{}\"", self.tag()));
    }
}

fn render(template: &[u8], version: &[u8]) -> Result<Vec<u8>, Error> {
    if template.len() > DOCUMENT_BYTES || version.len() > VERSION_BYTES {
        return Err(Error::Limit);
    }
    let version = std::str::from_utf8(version).map_err(|_| Error::Version)?;
    let mut positions = template
        .windows(VERSION_TOKEN.len())
        .enumerate()
        .filter_map(|(i, bytes)| (bytes == VERSION_TOKEN).then_some(i));
    let position = positions.next().ok_or(Error::Asset)?;
    if positions.next().is_some() {
        return Err(Error::Asset);
    }
    // The fixed asset is independently captured and checked to place the sole
    // token at info.version. Every other byte, including whitespace, survives.
    let encoded = version.chars().try_fold(2usize, |bytes, ch| {
        bytes.checked_add(escaped_len(ch)).ok_or(Error::Limit)
    })?;
    let total = template
        .len()
        .checked_sub(VERSION_TOKEN.len())
        .and_then(|n| n.checked_add(encoded))
        .filter(|n| *n <= DOCUMENT_BYTES)
        .ok_or(Error::Limit)?;
    let mut output = Vec::with_capacity(total);
    output.extend_from_slice(&template[..position]);
    output.push(b'"');
    for ch in version.chars() {
        escape(ch, &mut output);
    }
    output.push(b'"');
    output.extend_from_slice(&template[position + VERSION_TOKEN.len()..]);
    debug_assert_eq!(output.len(), total);
    Ok(output)
}
fn escaped_len(ch: char) -> usize {
    match ch {
        '\u{8}' | '\t' | '\n' | '\u{c}' | '\r' | '"' | '\\' => 2,
        '\u{0}'..='\u{1f}' | '\u{2028}' | '\u{2029}' => 6,
        _ => ch.len_utf8(),
    }
}
fn escape(ch: char, output: &mut Vec<u8>) {
    let short = match ch {
        '\u{8}' => Some(b'b'),
        '\t' => Some(b't'),
        '\n' => Some(b'n'),
        '\u{c}' => Some(b'f'),
        '\r' => Some(b'r'),
        '"' => Some(b'"'),
        '\\' => Some(b'\\'),
        _ => None,
    };
    if let Some(byte) = short {
        output.extend_from_slice(&[b'\\', byte]);
    } else if ch <= '\u{1f}' || matches!(ch, '\u{2028}' | '\u{2029}') {
        const HEX: &[u8] = b"0123456789abcdef";
        let point = ch as usize;
        output.extend_from_slice(&[
            b'\\',
            b'u',
            HEX[(point >> 12) & 15],
            HEX[(point >> 8) & 15],
            HEX[(point >> 4) & 15],
            HEX[point & 15],
        ]);
    } else {
        output.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
    }
}
