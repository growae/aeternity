// aehttp_cors_middleware and aehttp_dispatch_ext, aeternity fa2a6d7.
// Copyright (c) 2018-2026, Aeternity Anstalt. ISC: repository LICENSE.
use super::{Config, Target};
use ae_codec::api::{self, ApiType};
use ae_sync::chain::query::Current;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Write},
};

pub(super) type Headers = BTreeMap<String, String>;
#[derive(Debug, Clone)]
pub struct Cors {
    pub domains: Vec<String>,
    pub methods: String,
    pub headers: Option<String>,
    pub max_age: num_bigint::BigInt,
}
impl Default for Cors {
    fn default() -> Self {
        Self {
            domains: vec!["*".into()],
            methods: "DELETE, GET, HEAD, OPTIONS, PATCH, POST, PUT".into(),
            headers: None,
            max_age: 1800.into(),
        }
    }
}
impl Cors {
    pub(crate) fn valid(&self) -> bool {
        // Bound conversion before allocating decimal response text.
        if self.max_age.bits() > 4096 {
            return false;
        }
        let values = self
            .domains
            .iter()
            .chain(std::iter::once(&self.methods))
            .chain(self.headers.iter());
        // Use the same byte budget for all configured origins. Charge empty
        // entries too, so a list of empty values still bounds traversal work.
        let mut size = self.max_age.to_string().len();
        for value in values {
            size = size.saturating_add(value.len().max(1));
            if size > 16 << 10 || !value.bytes().all(|b| b == b'\t' || (32..127).contains(&b)) {
                return false;
            }
        }
        true
    }
    pub(crate) fn apply(&self, request: &Headers, response: &mut Headers) {
        let Some(origin) = request.get("origin") else {
            return;
        };
        if !self.domains.iter().any(|d| d == "*" || d == origin) {
            return;
        }
        for (key, value) in [
            ("vary", "origin".into()),
            ("access-control-allow-origin", origin.clone()),
            ("access-control-allow-methods", self.methods.clone()),
            ("access-control-allow-credentials", "true".into()),
            (
                "access-control-expose-headers",
                "retry-after, x-ae-height".into(),
            ),
            ("access-control-max-age", self.max_age.to_string()),
        ] {
            response.insert(key.into(), value);
        }
        if let Some(requested) = request.get("access-control-request-headers") {
            response.insert(
                "access-control-allow-headers".into(),
                self.headers.as_ref().unwrap_or(requested).clone(),
            );
        }
    }
}
#[derive(Debug)]
pub(super) struct Response {
    pub status: u16,
    pub headers: Headers,
    pub body: Vec<u8>,
    application_headers: bool,
}
pub(super) fn escape_separators(mut encoded: String) -> String {
    // JSX escapes Unicode line and paragraph separators even in UTF-8
    // text. Keep the response on one line for clients that split records
    // at those characters. Literal backslash escapes are already quoted.
    if !encoded.is_ascii() {
        for (separator, escape) in [('\u{2028}', r"\u2028"), ('\u{2029}', r"\u2029")] {
            if encoded.contains(separator) {
                encoded = encoded.replace(separator, escape);
            }
        }
    }
    encoded
}

// Reserve once. Append only initialized bytes, without zeroing an entire
// large response up front or allowing serde to grow the allocation.
pub(super) struct PageOutput {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for PageOutput {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.bytes.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        if buf.is_ascii() {
            self.bytes.extend_from_slice(buf);
            return Ok(buf.len());
        }
        // Escape JSX line and paragraph separators while writing. Inspect
        // the output suffix so a UTF-8 character can span several writes.
        // Already escaped ASCII (including literal backslashes) is unchanged.
        for (i, &byte) in buf.iter().enumerate() {
            let separator = matches!(byte, 0xa8 | 0xa9) && self.bytes.ends_with(&[0xe2, 0x80]);
            let required = if separator { 4 } else { 1 };
            if required > self.limit - self.bytes.len() {
                return if i == 0 {
                    Err(io::ErrorKind::WriteZero.into())
                } else {
                    Ok(i)
                };
            }
            if separator {
                self.bytes.truncate(self.bytes.len() - 2);
                self.bytes
                    .extend_from_slice(if byte == 0xa8 { br"\u2028" } else { br"\u2029" });
            } else {
                self.bytes.push(byte);
            }
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl PageOutput {
    pub(super) fn new(limit: usize) -> Option<Self> {
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(limit).ok()?;
        Some(Self { bytes, limit })
    }

    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl Response {
    pub(super) fn cache_headers(&mut self, headers: Headers) {
        if self.application_headers {
            // Handler-supplied headers still supersede earlier REST metadata.
            for (key, value) in headers {
                self.headers.entry(key).or_insert(value);
            }
        }
    }
    pub fn internal() -> Self {
        Self::json(500, json!({"reason":"Internal server error"}))
    }
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Headers::new(),
            body: vec![],
            application_headers: true,
        }
    }
    pub(super) fn parameter_error(parameter: &str, error: &str, data: Value) -> Self {
        // Match the JSX atom-key order of the parameter wrapper and its
        // nested info object. Each field still uses normal JSON escaping.
        let encoded = format!(
            r#"{{"info":{{"error":{},"data":{}}},"reason":"validation_error","parameter":{}}}"#,
            json!(error),
            data,
            json!(parameter)
        );
        Self::raw_json(400, escape_separators(encoded).into_bytes())
    }
    pub fn json(status: u16, body: Value) -> Self {
        // The external dispatcher uses atom keys for this pair. JSX writes
        // reason first, whereas serde_json sorts object keys alphabetically.
        let encoded = match &body {
            Value::Object(fields)
                if status >= 400
                    && fields.len() == 2
                    && fields.contains_key("reason")
                    && fields.contains_key("error_code") =>
            {
                format!(
                    r#"{{"reason":{},"error_code":{}}}"#,
                    fields["reason"], fields["error_code"]
                )
            }
            _ => serde_json::to_string(&body).expect("JSON value"),
        };
        Self::raw_json(status, escape_separators(encoded).into_bytes())
    }
    pub fn raw_json(status: u16, body: Vec<u8>) -> Self {
        Self {
            status,
            headers: Headers::from([("content-type".into(), "application/json".into())]),
            body,
            application_headers: true,
        }
    }
    pub fn invalid_response() -> Self {
        Self::stream_error(500)
    }
    pub fn stream_error(status: u16) -> Self {
        // Cowboy's request-process error response has no application body,
        // CORS headers, or cached height marker.
        let mut response = Self::empty(status);
        response.application_headers = false;
        response
    }
    pub fn unavailable(overload: bool) -> Self {
        let mut response = Self::json(
            503,
            json!({"reason":if overload {"Temporary overload"} else {"Not yet started"}}),
        );
        response.headers.insert(
            "retry-after".into(),
            if overload { "3" } else { "30" }.into(),
        );
        response
    }
    #[cfg(test)]
    pub fn stamp(&mut self, config: &Config, request: &Headers, height: Option<u64>) {
        self.stamp_cors(Some(&config.cors), request, height);
    }
    pub(super) fn stamp_cors(
        &mut self,
        cors: Option<&Cors>,
        request: &Headers,
        height: Option<u64>,
    ) {
        if !self.application_headers {
            return;
        }
        if let Some(height) = height {
            self.headers
                .insert("x-ae-height".into(), height.to_string());
        }
        if let Some(cors) = cors {
            cors.apply(request, &mut self.headers);
        }
    }
    pub(super) fn stamp_standard(&mut self) -> std::io::Result<()> {
        if self.application_headers {
            super::cache::stamp(&mut self.headers)?;
        }
        Ok(())
    }
}
pub(super) fn integers_as_strings(value: &mut Value) {
    match value {
        // arbitrary_precision retains decimal text. Inspect it in place so
        // floats need no allocation and each integer is copied only once.
        Value::Number(n) if !n.as_str().contains(['.', 'e', 'E']) => {
            *value = Value::String(n.as_str().to_owned())
        }
        Value::Array(values) => {
            for value in values {
                integers_as_strings(value);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                integers_as_strings(value);
            }
        }
        _ => (),
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Operation {
    Specification,
    Rosetta(super::rosetta::Operation),
    TokenSupply {
        height: Vec<u8>,
        v3: bool,
    },
    PostKeyBlock {
        v3: bool,
    },
    DeleteTransaction(Vec<u8>),
    CheckTransaction {
        hash: Vec<u8>,
        v3: bool,
    },
    Internal {
        operation: super::internal::Operation,
        v3: bool,
    },
    Construction {
        endpoint: super::construction::schema::Endpoint,
        v3: bool,
    },
    DryRun {
        v3: bool,
        profile: super::dry_run::Profile,
    },
    GasPrices {
        v3: bool,
    },
    ChainEnds {
        v3: bool,
    },
    Parameters,
    Settings,
    Currency,
    Hyperchain(super::hyperchain::Operation),
    Channels {
        operation: super::channels::Operation,
        v3: bool,
    },
    Names {
        operation: super::names::Operation,
        v3: bool,
    },
    Oracles {
        operation: super::oracles::Operation,
        v3: bool,
    },
    Contracts {
        operation: super::contracts::Operation,
        v3: bool,
    },
    Accounts {
        operation: super::accounts::Operation,
        v3: bool,
    },
    PendingKey,
    PostTransaction {
        v3: bool,
    },
    Current {
        height: bool,
    },
    SyncStatus {
        v3: bool,
    },
    PeerPublicKey,
    Status {
        v3: bool,
    },
    Blocks {
        operation: super::blocks::Operation,
        v3: bool,
    },
    Transactions {
        operation: super::transactions::Operation,
        v3: bool,
    },
}
pub(super) fn route(path: &str, config: &Config) -> Option<(bool, Operation)> {
    let enabled = |group: &str| config.groups.contains(group) || config.groups.contains("external");
    let segments = super::transport::path_segments(path)?;
    if config.target != Target::Channel && segments.len() == 1 && segments[0] == b"api" {
        return Some((false, Operation::Specification));
    }
    if matches!(config.target, Target::Rosetta | Target::RosettaOffline) {
        return super::rosetta::Operation::ALL
            .into_iter()
            .find(|op| {
                op.path()
                    .split('/')
                    .skip(1)
                    .map(str::as_bytes)
                    .eq(segments.iter().map(Vec::as_slice))
                    && op.tags().iter().any(|tag| config.groups.contains(tag))
            })
            .map(|op| (false, Operation::Rosetta(op)));
    }
    let (version, suffix) = segments.split_first()?;
    let v3 = match version.as_slice() {
        b"v3" => true,
        b"v2" => false,
        _ => return None,
    };
    let suffix: Vec<_> = suffix.iter().map(Vec::as_slice).collect();
    if config.target == Target::Internal
        && (config.groups.contains("internal") || config.groups.contains("debug"))
        && let [b"debug", b"check-tx", b"pool", hash] = suffix.as_slice()
    {
        return Some((
            v3,
            Operation::CheckTransaction {
                hash: hash.to_vec(),
                v3,
            },
        ));
    }
    let dry_run = match (config.target, suffix.as_slice()) {
        (Target::External, [b"dry-run"]) if enabled("dry-run") => {
            Some(super::dry_run::Profile::Public)
        }
        (Target::Internal, [b"debug", b"transactions", b"dry-run"])
            if config.groups.contains("debug") || config.groups.contains("internal") =>
        {
            Some(super::dry_run::Profile::Internal)
        }
        _ => None,
    };
    if let Some(profile) = dry_run {
        return Some((v3, Operation::DryRun { v3, profile }));
    }
    if config.target == Target::Internal {
        if let [b"debug", b"token-supply", b"height", height] = suffix.as_slice()
            && ["internal", "debug"]
                .iter()
                .any(|tag| config.groups.contains(*tag))
        {
            return Some((
                v3,
                Operation::TokenSupply {
                    height: height.to_vec(),
                    v3,
                },
            ));
        }
        if suffix.as_slice() == [b"key-blocks".as_slice()]
            && ["internal", "chain"]
                .iter()
                .any(|tag| config.groups.contains(*tag))
        {
            return Some((v3, Operation::PostKeyBlock { v3 }));
        }
        if let (true, [b"node", b"operator", b"mempool", b"hash", hash]) = (v3, suffix.as_slice())
            && ["internal", "node-operator"]
                .iter()
                .any(|tag| config.groups.contains(*tag))
        {
            return Some((true, Operation::DeleteTransaction(hash.to_vec())));
        }
        for operation in super::internal::Operation::ALL {
            if operation.available(v3)
                && operation
                    .path()
                    .split('/')
                    .skip(1)
                    .map(str::as_bytes)
                    .eq(suffix.iter().copied())
                && operation
                    .tags()
                    .iter()
                    .any(|tag| config.groups.contains(*tag))
            {
                return Some((v3, Operation::Internal { operation, v3 }));
            }
        }
        for endpoint in super::construction::Operation::ALL
            .into_iter()
            .map(super::construction::schema::Endpoint::Transaction)
            .chain([super::construction::schema::Endpoint::PayingFor])
        {
            if endpoint
                .path(v3)
                .split('/')
                .skip(1)
                .map(str::as_bytes)
                .eq(suffix.iter().copied())
                && endpoint
                    .tags(v3)
                    .iter()
                    .any(|tag| config.groups.contains(tag))
            {
                return Some((v3, Operation::Construction { endpoint, v3 }));
            }
        }
    }
    if config.target != Target::External {
        return None;
    }
    if let Some(operation) = super::channels::route(&suffix) {
        return enabled("channel").then_some((v3, Operation::Channels { operation, v3 }));
    }
    if let Some(operation) = super::names::route(v3, &suffix) {
        return enabled("name_service").then_some((v3, Operation::Names { operation, v3 }));
    }
    if let Some(operation) = super::oracles::route(&suffix) {
        return enabled("oracle").then_some((v3, Operation::Oracles { operation, v3 }));
    }
    if let Some(operation) = super::contracts::route(&suffix) {
        return enabled("contract").then_some((v3, Operation::Contracts { operation, v3 }));
    }
    if let Some(operation) = super::accounts::route(&suffix) {
        return enabled("account").then_some((v3, Operation::Accounts { operation, v3 }));
    }
    if suffix.as_slice() == [b"transactions".as_slice()] {
        return enabled("transaction").then_some((v3, Operation::PostTransaction { v3 }));
    }
    if let Some(operation) = super::transactions::route(&suffix) {
        return enabled(operation.group())
            .then_some((v3, Operation::Transactions { operation, v3 }));
    }
    let (operation, group) = match suffix.as_slice() {
        [b"recent-gas-prices"] => (Operation::GasPrices { v3 }, "transaction"),
        [b"status", b"chain-ends"] => (Operation::ChainEnds { v3 }, "chain"),
        [b"protocol-parameters"] if v3 => (Operation::Parameters, "node_info"),
        [b"node-settings"] if v3 => (Operation::Settings, "node_settings"),
        [b"currency"] if v3 => (Operation::Currency, "node_info"),
        [b"hyperchain", b"pin-tx"] if v3 => (
            Operation::Hyperchain(super::hyperchain::Operation::Pin),
            "hyperchain",
        ),
        [b"hyperchain", b"contracts"] if v3 => (
            Operation::Hyperchain(super::hyperchain::Operation::Contracts),
            "hyperchain",
        ),
        [b"key-blocks", b"pending"] => (Operation::PendingKey, "chain"),
        [b"key-blocks", b"current", b"height"] => (Operation::Current { height: true }, "chain"),
        [b"key-blocks", b"current", b"hash"] => (Operation::Current { height: false }, "chain"),
        [b"sync-status"] => (Operation::SyncStatus { v3 }, "node_info"),
        [b"peers", b"pubkey"] => (Operation::PeerPublicKey, "node_info"),
        [b"status"] => (Operation::Status { v3 }, "node_info"),
        _ => (
            Operation::Blocks {
                operation: super::blocks::route(v3, &suffix)?,
                v3,
            },
            "chain",
        ),
    };
    enabled(group).then_some((v3, operation))
}
pub(super) fn current(current: Current, height: bool) -> Value {
    if height {
        json!({"height":current.height})
    } else {
        json!({"hash":api::encode(ApiType::KeyBlockHash, current.key.as_ref())})
    }
}

#[cfg(test)]
mod tests;
