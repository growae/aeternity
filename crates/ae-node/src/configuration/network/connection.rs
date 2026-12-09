use super::*;
use ae_p2p::connection_policy::{Error as ReadError, Timeout};
use ae_types::Unsigned;

mod input;
use input::Input;

#[cfg(test)]
mod tests;

const FIELDS: [(&[&str], &str, u64); 7] = [
    (&["sync", "connect_timeout"], "sync_connect_timeout", 1000),
    (&["sync", "noise_hs_timeout"], "sync_noise_hs_timeout", 5000),
    (
        &["sync", "first_ping_timeout"],
        "sync_first_ping_timeout",
        30000,
    ),
    (&["sync", "close_timeout"], "sync_close_timeout", 3000),
    (
        &["sync", "gossiped_peers_count"],
        "gossiped_peers_count",
        32,
    ),
    (
        &["sync", "ping", "peer_percentage"],
        "sync_ping_connected_peer_percentage",
        10,
    ),
    (
        &["sync", "log_peer_connection_count_interval"],
        "log_peer_connection_count_interval",
        300000,
    ),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    input: [Input; 7],
    timeouts: [Result<Duration, ReadError>; 5],
    share: Result<Unsigned, ReadError>,
    percent: Result<u8, ReadError>,
}
impl Policy {
    pub fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        let mut values = Vec::with_capacity(FIELDS.len());
        for (path, key, fallback) in FIELDS {
            // Keep the existing user/embedding path and its error precedence.
            let value = if r.get(path)?.is_some() || r.raw_application("aecore", key).is_some() {
                Input::Json(r.user_or_application(path, "aecore", key, &json!(fallback))?)
            } else if let Some((environment, expanded)) = r.captured_connection(key) {
                Input::captured(environment, key, expanded)
            } else {
                Input::Json(json!(fallback))
            };
            values.push(value);
        }
        Ok(Self::new(values.try_into().expect("seven fields")))
    }
    fn new(input: [Input; 7]) -> Self {
        let timeouts = std::array::from_fn(|i| {
            let value = input[if i == 4 { 6 } else { i }].u64()?;
            // The pinned OTP26 runtime exposes this maximum lifetime in ms.
            // Its exact moving end-of-VM boundary remains a clock-profile limit.
            let maximum = if i == 1 {
                u64::from(u32::MAX)
            } else {
                9_223_372_035_000
            };
            if value > maximum {
                return Err(ReadError::Value);
            }
            Ok(Duration::from_millis(value))
        });
        let share = input[4].unsigned();
        let percent = input[5].u64().and_then(|n| {
            if n <= 100 {
                Ok(n as u8)
            } else {
                Err(ReadError::Value)
            }
        });
        Self {
            input,
            timeouts,
            share,
            percent,
        }
    }
    pub fn timeout(&self, which: Timeout) -> Result<Duration, ReadError> {
        self.timeouts[match which {
            Timeout::Connect => 0,
            Timeout::Handshake => 1,
            Timeout::FirstPing => 2,
            Timeout::Close => 3,
            Timeout::PeerCount => 4,
        }]
    }
    pub fn share(&self) -> Result<Unsigned, ReadError> {
        self.share.clone()
    }
    pub fn percent(&self) -> Result<u8, ReadError> {
        self.percent
    }
    pub fn file_changes(before: &Self, after: &Self, current: &Self) -> Self {
        Self::new(std::array::from_fn(|i| {
            if before.input[i] != after.input[i] {
                after.input[i].clone()
            } else {
                current.input[i].clone()
            }
        }))
    }
    pub fn reflect(
        &self,
        configuration: super::super::Configuration,
        context: &resolution::Context,
    ) -> Result<super::super::Configuration, super::super::updates::CacheError> {
        use super::super::updates::{CacheError, PublishError};
        let resolved = configuration
            .resolve(context)
            .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
        let before = Self::resolve(&resolved)
            .map_err(|e| CacheError::Publication(PublishError::Network(e)))?;
        let mut raw = configuration.user_map().clone();
        for (i, (path, _, _)) in FIELDS.iter().enumerate() {
            if before.input[i] == self.input[i] {
                continue;
            }
            let value = self.input[i]
                .reflected()
                .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
            let mut cursor = &mut raw;
            for key in &path[..path.len() - 1] {
                cursor = cursor
                    .as_object_mut()
                    .expect("schema object")
                    .entry(*key)
                    .or_insert_with(|| json!({}));
            }
            cursor
                .as_object_mut()
                .expect("schema object")
                .insert(path[path.len() - 1].to_string(), value);
        }
        // Raw application terms that cannot be represented by schema-valid user
        // values require a coherent context replacement, not silent coercion.
        super::super::Configuration::from_value(raw).map_err(CacheError::Configuration)
    }
}
