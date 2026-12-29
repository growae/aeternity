// aesc_fsm report/options/history behavior, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::{cache, noise::Role};
use ae_codec::rlp::{self, Rlp};
use std::collections::BTreeMap;
pub mod early;
pub mod window;

pub const TAGS: [&str; 9] = [
    "conflict",
    "debug",
    "error",
    "info",
    "leave",
    "message",
    "min_depth",
    "on_chain_tx",
    "update",
];
pub const MAXIMUM_KEEP: usize = 4096;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Malformed,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Flags(BTreeMap<String, bool>);
pub enum Overrides {
    Absent,
    Invalid,
    Map(BTreeMap<String, Option<bool>>),
}
impl Default for Flags {
    fn default() -> Self {
        Self(
            TAGS.into_iter()
                .map(|tag| (tag.into(), tag != "debug"))
                .collect(),
        )
    }
}
impl Flags {
    pub fn normalize(input: Overrides, legacy_info: Option<bool>) -> Self {
        let mut flags = Self::default();
        match input {
            Overrides::Absent => {
                if let Some(value) = legacy_info {
                    flags.0.insert("info".into(), value);
                }
            }
            Overrides::Map(values) => {
                for (tag, value) in values {
                    if let (Some(slot), Some(value)) = (flags.0.get_mut(&tag), value) {
                        *slot = value;
                    }
                }
            }
            Overrides::Invalid => (),
        }
        flags
    }
    pub fn enabled(&self, tag: &str) -> bool {
        self.0.get(tag).copied().unwrap_or(false)
    }
    pub fn set(&mut self, tag: &str, value: bool) -> Result<(), Error> {
        *self.0.get_mut(tag).ok_or(Error::Malformed)? = value;
        Ok(())
    }
    pub fn iter(&self) -> impl Iterator<Item = (&str, bool)> {
        self.0.iter().map(|(k, v)| (k.as_str(), *v))
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    pub flags: Flags,
    pub log_keep: usize,
    pub keep_running: Option<bool>,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            flags: Flags::default(),
            log_keep: 10,
            keep_running: None,
        }
    }
}
impl Policy {
    pub fn normalize(
        role: Role,
        flags: Flags,
        log_keep: Option<usize>,
        keep_running: Option<bool>,
    ) -> Result<Self, Error> {
        let log_keep = log_keep.unwrap_or(10);
        if log_keep > MAXIMUM_KEEP {
            return Err(Error::Capacity);
        }
        Ok(Self {
            flags,
            log_keep,
            keep_running: if role == Role::Responder {
                keep_running
            } else {
                None
            },
        })
    }
    // Versioned Rust operational values inside the existing opaque cache map.
    // This is neither a new client wire format nor an Erlang/Mnesia decoder.
    pub fn write_cache(&self, options: &mut cache::Options) -> Result<(), Error> {
        if self.log_keep > MAXIMUM_KEEP {
            return Err(Error::Capacity);
        }
        let bits: Vec<_> = TAGS
            .iter()
            .map(|tag| u8::from(self.flags.enabled(tag)))
            .collect();
        options.insert(
            "report".into(),
            rlp::encode(&Rlp::List(vec![Rlp::Bytes(&[1]), Rlp::Bytes(&bits)])),
        );
        options.insert(
            "log_keep".into(),
            rlp::encode(&Rlp::List(vec![
                Rlp::Bytes(&[1]),
                Rlp::Bytes(&(self.log_keep as u64).to_be_bytes()),
            ])),
        );
        if let Some(value) = self.keep_running {
            options.insert("keep_running".into(), vec![1, u8::from(value)]);
        } else {
            options.remove("keep_running");
        }
        Ok(())
    }
    pub fn from_cache(options: &cache::Options, role: Role) -> Result<Self, Error> {
        fn bytes(raw: &[u8]) -> Result<Vec<u8>, Error> {
            let value = rlp::decode_with_limits(
                raw,
                rlp::DecodeLimits {
                    max_input_bytes: 64,
                    max_items: 4,
                    max_depth: 2,
                },
            )
            .map_err(|_| Error::Malformed)?;
            let Rlp::List(items) = value else {
                return Err(Error::Malformed);
            };
            let [Rlp::Bytes([1]), Rlp::Bytes(bytes)] = items.as_slice() else {
                return Err(Error::Malformed);
            };
            Ok(bytes.to_vec())
        }
        let mut policy = Self::default();
        if let Some(value) = options.get("report") {
            let bits = bytes(value)?;
            if bits.len() != TAGS.len() || bits.iter().any(|b| *b > 1) {
                return Err(Error::Malformed);
            }
            for (tag, bit) in TAGS.into_iter().zip(bits) {
                policy.flags.set(tag, bit == 1)?;
            }
        }
        if let Some(value) = options.get("log_keep") {
            let count = u64::from_be_bytes(bytes(value)?.try_into().map_err(|_| Error::Malformed)?);
            policy.log_keep = usize::try_from(count).map_err(|_| Error::Capacity)?;
        }
        if let Some(value) = options.get("keep_running") {
            policy.keep_running = match value.as_slice() {
                [1, 0] => Some(false),
                [1, 1] => Some(true),
                _ => return Err(Error::Malformed),
            };
        }
        Self::normalize(
            role,
            policy.flags,
            Some(policy.log_keep),
            policy.keep_running,
        )
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Report,
    Sign,
}
#[derive(Debug, Clone)]
pub struct Message<T> {
    pub kind: Kind,
    pub tag: String,
    pub info: T,
    pub notice: Option<String>,
    pub channel: Option<[u8; 32]>,
    pub fsm_id: Option<cache::Token>,
}
pub type Report<T> = Message<T>;
impl<T: PartialEq> PartialEq for Report<T> {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.tag == other.tag
            && self.info == other.info
            && self.notice == other.notice
            && self.channel == other.channel
            && match (&self.fsm_id, &other.fsm_id) {
                (None, None) => true,
                (Some(a), Some(b)) => a.matches(b),
                _ => false,
            }
    }
}
impl<T: Eq> Eq for Report<T> {}
impl<T> Report<T> {
    pub fn signing(tag: String, info: T, channel: Option<[u8; 32]>) -> Self {
        Self {
            kind: Kind::Sign,
            tag,
            info,
            notice: None,
            channel,
            fsm_id: None,
        }
    }
    pub fn decorate(
        tag: String,
        info: T,
        notice: Option<String>,
        channel: Option<[u8; 32]>,
        funding_notice: bool,
        token: Option<&cache::Token>,
    ) -> Self {
        Self {
            kind: Kind::Report,
            tag,
            info,
            notice,
            channel,
            fsm_id: if channel.is_some() && funding_notice {
                token.cloned()
            } else {
                None
            },
        }
    }
}
pub struct Prepared<T> {
    pub report: Option<Report<T>>,
    pub send: bool,
}
pub fn prepare<T>(enabled: bool, connected: bool, report: Report<T>) -> Prepared<T> {
    Prepared {
        report: enabled.then_some(report),
        send: enabled && connected,
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry<T> {
    pub operation: String,
    pub tag: String,
    pub timestamp: (u64, u32, u32),
    pub value: T,
}
pub fn history<'a, T>(
    log: &'a window::Window<Entry<T>>,
    n: i64,
    operations: Option<&[String]>,
    tags: Option<&[String]>,
) -> Vec<&'a Entry<T>> {
    history_by(log, n, operations, tags, |entry| entry)
}

/// Apply the same history query to direct entries and to the node's retained
/// entries, which also carry their memory charge.
pub fn history_by<'a, T, U>(
    log: &'a window::Window<T>,
    n: i64,
    operations: Option<&[String]>,
    tags: Option<&[String]>,
    entry: impl Fn(&T) -> &Entry<U>,
) -> Vec<&'a T> {
    use std::ops::ControlFlow;
    // Nonpositive counts return one match. A large positive count still
    // covers the whole window when usize is narrower than i64.
    let maximum = usize::try_from(n.max(1)).unwrap_or(usize::MAX);
    log.fold_until(Vec::new(), |mut found, item| {
        let e = entry(item);
        if operations.is_none_or(|v| v.contains(&e.operation))
            && tags.is_none_or(|v| v.contains(&e.tag))
        {
            found.push(item);
            if found.len() == maximum {
                return ControlFlow::Break(found);
            }
        }
        ControlFlow::Continue(found)
    })
}

#[cfg(test)]
mod tests;
