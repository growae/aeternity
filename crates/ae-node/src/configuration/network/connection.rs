use super::*;
use ae_p2p::connection_policy::{Error as ReadError, Timeout, Wait};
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

// Share one selected-input path without constructing unused fields in eager
// Network resolution. Live Policy continues to cache each expansion separately.
fn select(
    r: &Resolved<'_>,
    path: &[&str],
    key: &'static str,
    fallback: u64,
) -> Result<Input, Error> {
    if r.get(path)?.is_some() || r.raw_application("aecore", key).is_some() {
        Ok(Input::Json(r.user_or_application(
            path,
            "aecore",
            key,
            &json!(fallback),
        )?))
    } else if let Some((environment, expanded)) = r.captured_connection(key) {
        Ok(Input::captured(environment, key, expanded))
    } else {
        Ok(Input::Json(json!(fallback)))
    }
}
pub(super) fn eager_wait(r: &Resolved<'_>, which: Timeout) -> Result<Wait, Error> {
    let i = match which {
        Timeout::Connect => 0,
        Timeout::Handshake => 1,
        _ => unreachable!("only socket waits use the additive domain"),
    };
    let (path, key, fallback) = FIELDS[i];
    select(r, path, key, fallback)?.eager_wait(path[1])
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    input: [Input; 7],
    pool_start: Option<std::sync::Arc<PoolStart>>,
    timeouts: [Result<Wait, ReadError>; 5],
    share: Result<Unsigned, ReadError>,
    percent: Result<u8, ReadError>,
}
impl Policy {
    pub fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        let mut values = Vec::with_capacity(FIELDS.len());
        for (path, key, fallback) in FIELDS {
            let value = select(r, path, key, fallback)?;
            values.push(value);
        }
        Ok(Self::new(
            values.try_into().expect("seven fields"),
            PoolStart::resolve(r)?,
        ))
    }
    fn new(input: [Input; 7], pool_start: Option<std::sync::Arc<PoolStart>>) -> Self {
        let timeouts = std::array::from_fn(|i| {
            let selected = &input[if i == 4 { 6 } else { i }];
            let wait = if i < 2 {
                selected.socket_wait()?
            } else {
                Wait::Finite(Duration::from_millis(selected.u64()?))
            };
            let Wait::Finite(duration) = wait else {
                return Ok(Wait::Infinity);
            };
            // The pinned OTP26 runtime exposes this maximum lifetime in ms.
            // Its exact moving end-of-VM boundary remains a clock-profile limit.
            let maximum = if i == 1 {
                u64::from(u32::MAX)
            } else {
                9_223_372_035_000
            };
            if duration.as_millis() > u128::from(maximum) {
                return Err(ReadError::Value);
            }
            Ok(wait)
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
            pool_start,
            timeouts,
            share,
            percent,
        }
    }
    pub fn timeout(&self, which: Timeout) -> Result<Duration, ReadError> {
        self.wait(which)?.finite()
    }
    pub fn wait(&self, which: Timeout) -> Result<Wait, ReadError> {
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
    pub fn pool_sync_start(&self) -> Option<i128> {
        self.pool_start.as_ref().map(|s| s.height)
    }
    pub fn file_changes(before: &Self, after: &Self, current: &Self) -> Self {
        Self::new(
            std::array::from_fn(|i| {
                if before.input[i] != after.input[i] {
                    after.input[i].clone()
                } else {
                    current.input[i].clone()
                }
            }),
            if before.pool_start != after.pool_start {
                after.pool_start.clone()
            } else {
                current.pool_start.clone()
            },
        )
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
        if before.pool_start != self.pool_start {
            if let Some(start) = &self.pool_start {
                raw["mempool"]["sync_start"] = Value::Number(start.raw.clone());
            } else if let Some(pool) = raw.get_mut("mempool").and_then(Value::as_object_mut) {
                pool.remove("sync_start");
            }
        }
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
