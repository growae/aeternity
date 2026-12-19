// Native configuration consumers at aeternity fa2a6d7. Resolution is pure;
// socket/worker activation belongs to the existing connection owner.
use super::resolution::{self, Resolved, Strategy};
use ae_p2p::{
    connection_policy::{Timeout, Wait},
    listener, ping,
};
use ae_sync::{registry::startup, runtime::connection as sync_connection};
use serde_json::{Value, json};
use std::{
    net::{IpAddr, SocketAddrV4},
    time::Duration,
};
pub(crate) mod connection;
pub(crate) mod interval;
mod optional;
pub(crate) mod registry;
pub use optional::Optional;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Resolution(resolution::Error),
    Field(&'static str),
    Range(&'static str),
    Address,
    UnsupportedAddress,
    Family,
}
impl From<resolution::Error> for Error {
    fn from(value: resolution::Error) -> Self {
        Self::Resolution(value)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "network configuration error: {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transport {
    pub connect_timeout: Wait,
    pub first_ping_timeout: Duration,
    pub noise_handshake_timeout: Wait,
    pub close_timeout: Duration,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peers {
    pub ping_interval: u64,
    pub unblock_interval: ae_p2p::registry::unblock::Interval,
    pub maximum_inbound: ae_p2p::registry::limit::Limit,
    pub maximum_outbound: ae_p2p::registry::limit::Limit,
    pub maximum_probes: ae_p2p::registry::limit::Limit,
    pub single_outbound_per_group: bool,
    pub resolver_retries: u64,
    pub resolver_backoff: Vec<u64>,
}
// Absolute heights and distances are compared to u64 heights. Preserve the
// original integer for reflection and project once, outside the ping path.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PoolStart {
    raw: serde_json::Number,
    height: i128,
}
impl PoolStart {
    fn resolve(r: &Resolved<'_>) -> Result<Option<std::sync::Arc<Self>>, Error> {
        let Some(input) = r.get(&["mempool", "sync_start"])? else {
            return Ok(None);
        };
        let raw = input
            .as_number()
            .ok_or(Error::Field("mempool.sync_start"))?;
        let height = raw.as_str().parse::<i128>().map_or_else(
            |e| match e.kind() {
                std::num::IntErrorKind::NegOverflow => Ok(i128::MIN),
                std::num::IntErrorKind::PosOverflow => Ok(i128::MAX),
                _ => Err(Error::Range("mempool.sync_start")),
            },
            Ok,
        )?;
        Ok(Some(std::sync::Arc::new(Self {
            raw: raw.clone(),
            height,
        })))
    }
}
#[derive(Debug, Clone)]
pub struct Network {
    listen: SocketAddrV4,
    advertised_port: u16,
    listener: listener::Config,
    transport: Transport,
    peers: Peers,
    user_limits: ae_sync::analytics::NetworkLimits,
    ping: ping::Config,
    pool_start: Option<std::sync::Arc<PoolStart>>,
    minimum_ping: serde_json::Number,
    share_node_info: bool,
    pool_sync_ms: u64,
    interval: interval::Policy,
    peer_count_interval: Duration,
    startup: startup::Configuration,
}
fn number(value: &Value, name: &'static str) -> Result<u64, Error> {
    value.as_u64().ok_or(Error::Range(name))
}
fn limit(value: &Value, name: &'static str) -> Result<ae_p2p::registry::limit::Limit, Error> {
    ae_sync::registry::limit::from_json(value).map_err(|_| Error::Range(name))
}
fn size(value: &Value, name: &'static str) -> Result<usize, Error> {
    usize::try_from(number(value, name)?).map_err(|_| Error::Range(name))
}
fn port(value: &Value, name: &'static str) -> Result<u16, Error> {
    u16::try_from(number(value, name)?).map_err(|_| Error::Range(name))
}
fn flag(value: &Value, name: &'static str) -> Result<bool, Error> {
    value.as_bool().ok_or(Error::Field(name))
}
fn schema(r: &Resolved<'_>, path: &[&str]) -> Result<Value, Error> {
    r.find(path, &[Strategy::User, Strategy::SchemaDefault])?
        .ok_or(Error::Field("schema default"))
}
fn user_limits(r: &Resolved<'_>) -> Result<ae_sync::analytics::NetworkLimits, Error> {
    let read = |name| r.get(&["sync", name])?.map(|v| limit(v, name)).transpose();
    Ok(ae_sync::analytics::NetworkLimits {
        inbound: read("max_inbound")?,
        outbound: read("max_outbound")?,
    })
}
fn registry_limit(
    r: &Resolved<'_>,
    name: &'static str,
    application: &str,
    fallback: u64,
) -> Result<ae_p2p::registry::limit::Limit, Error> {
    // Keep the existing JSON/embedding path and its error classification.
    if r.get(&["sync", name])?.is_some() || r.raw_application("aecore", application).is_some() {
        return limit(
            &r.user_or_application(&["sync", name], "aecore", application, &json!(fallback))?,
            name,
        );
    }
    Ok(r.captured_registry_maximum(application)?
        .unwrap_or_else(|| fallback.into()))
}
fn peers(r: &Resolved<'_>) -> Result<Peers, Error> {
    let read = |name, application, fallback| {
        r.user_or_application(&["sync", name], "aecore", application, &fallback)
    };
    let backoff = read(
        "resolver_backoff_times",
        "sync_resolver_backoff_times",
        json!([5000, 15000, 30000, 60000, 120000, 300000, 600000]),
    )?;
    let resolver_backoff = backoff
        .as_array()
        .ok_or(Error::Field("resolver_backoff_times"))?
        .iter()
        .map(|v| number(v, "resolver_backoff_times"))
        .collect::<Result<Vec<_>, _>>()?;
    if resolver_backoff.is_empty() || resolver_backoff.len() > 1024 || resolver_backoff.contains(&0)
    {
        return Err(Error::Range("resolver_backoff_times"));
    }
    let unblock = r
        .raw_application("aecore", "peer_unblock_interval")
        .map_or_else(
            || {
                registry::captured_unblock(
                    r.operator_environment()
                        .and_then(|env| env.get("aecore", "peer_unblock_interval")),
                )
            },
            registry::unblock,
        );
    let peers = Peers {
        ping_interval: number(
            &read("ping_interval", "ping_interval", json!(120000))?,
            "ping_interval",
        )?,
        unblock_interval: unblock,
        maximum_inbound: registry_limit(r, "max_inbound", "sync_max_inbound", 100)?,
        maximum_outbound: registry_limit(r, "max_outbound", "sync_max_outbound", 10)?,
        maximum_probes: registry_limit(r, "max_tcp_probes", "sync_max_tcp_probes", 100)?,
        single_outbound_per_group: flag(
            &read(
                "single_outbound_per_group",
                "sync_single_outbound_per_group",
                json!(true),
            )?,
            "single_outbound_per_group",
        )?,
        resolver_retries: number(
            &read(
                "resolver_max_retries",
                "sync_resolver_max_retries",
                json!(7),
            )?,
            "resolver_max_retries",
        )?,
        resolver_backoff,
    };
    if peers.ping_interval == 0 || peers.ping_interval.checked_mul(3).is_none() {
        return Err(Error::Range("ping_interval"));
    }
    Ok(peers)
}
impl Network {
    pub fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        Self::resolve_mode(r, false)
    }
    /// Resolve explicit default-peer input for a known chain identity.
    /// Missing captured keys preserve packaged defaults. Embedded callers with
    /// their own startup.defaults should retain them and skip this selection.
    pub fn resolve_for_network(r: &Resolved<'_>, network: &[u8]) -> Result<Self, Error> {
        Self::resolve_for_network_mode(r, network, false)
    }
    pub(crate) fn resolve_live_for_network(
        r: &Resolved<'_>,
        network: &[u8],
    ) -> Result<Self, Error> {
        Self::resolve_for_network_mode(r, network, true)
    }
    fn resolve_for_network_mode(
        r: &Resolved<'_>,
        network: &[u8],
        live: bool,
    ) -> Result<Self, Error> {
        // Native selects and expands defaults before looking up blocked peers.
        // Callers retaining their own defaults use the unselected path instead.
        let defaults = r.default_peer_inputs(network)?;
        let mut value = Self::resolve_mode(r, live)?;
        value.startup.defaults = defaults;
        Ok(value)
    }
    pub(crate) fn resolve_live(r: &Resolved<'_>) -> Result<Self, Error> {
        Self::resolve_mode(r, true)
    }
    fn resolve_mode(r: &Resolved<'_>, live: bool) -> Result<Self, Error> {
        let read = |name, application, fallback| {
            r.user_or_application(&["sync", name], "aecore", application, &fallback)
        };
        let listening_port = port(&read("port", "sync_port", json!(3015))?, "port")?;
        // ext_sync_port/0 calls sync_port/0 for its fallback; the schema's
        // unrelated default must not overwrite a configured listening port.
        let advertised_port = port(
            &read("external_port", "ext_sync_port", json!(listening_port))?,
            "external_port",
        )?;
        let address = read("listen_address", "sync_listen_address", json!("0.0.0.0"))?;
        let address: IpAddr = address
            .as_str()
            .ok_or(Error::Field("listen_address"))?
            .parse()
            .map_err(|_| Error::Address)?;
        let IpAddr::V4(address) = address else {
            return Err(Error::UnsupportedAddress);
        };
        let listener = listener::Config {
            acceptors: size(
                &read("acceptors", "sync_acceptors", json!(10))?,
                "acceptors",
            )?,
            maximum_connections: r.listener_maximum()?,
        };
        listener.validate().map_err(|_| Error::Range("acceptors"))?;
        let duration = |name, application, fallback| -> Result<Duration, Error> {
            let millis = if live {
                fallback
            } else {
                number(&read(name, application, json!(fallback))?, name)?
            };
            Ok(Duration::from_millis(millis))
        };
        let transport = Transport {
            connect_timeout: if live {
                Duration::from_millis(1000).into()
            } else {
                connection::eager_wait(r, Timeout::Connect)?
            },
            first_ping_timeout: duration("first_ping_timeout", "sync_first_ping_timeout", 30000)?,
            noise_handshake_timeout: if live {
                Duration::from_millis(5000).into()
            } else {
                connection::eager_wait(r, Timeout::Handshake)?
            },
            close_timeout: duration("close_timeout", "sync_close_timeout", 3000)?,
        };
        let peers = peers(r)?;
        let share = if live {
            32
        } else {
            number(
                &read("gossiped_peers_count", "gossiped_peers_count", json!(32))?,
                "gossiped_peers_count",
            )?
        };
        let percent = if live {
            10
        } else {
            number(
                &r.user_or_application(
                    &["sync", "ping", "peer_percentage"],
                    "aecore",
                    "sync_ping_connected_peer_percentage",
                    &json!(10),
                )?,
                "peer_percentage",
            )?
        };
        // Managed applications retain the caller's threshold as the fallback
        // when a later file removes an explicit value from the live reader.
        let pool_start = if live { None } else { PoolStart::resolve(r)? };
        let mut ping = ping::Config {
            share,
            connected_percent: u8::try_from(percent)
                .map_err(|_| Error::Range("peer_percentage"))?,
            ..Default::default()
        };
        if let Some(start) = &pool_start {
            ping.sync_start = start
                .height
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX))
                as i64;
        }
        ping.validate().map_err(|_| Error::Range("ping"))?;
        let Value::Number(minimum_ping) = schema(r, &["sync", "minimum_ping_version"])? else {
            return Err(Error::Field("minimum_ping_version"));
        };
        let share_node_info = flag(
            &schema(r, &["sync", "provide_node_info"])?,
            "provide_node_info",
        )?;
        let interval = interval::Policy::resolve(r)?;
        // Public eager resolution exposes the selected scalar. Live resolution
        // always pairs this unused fallback with the retained source below.
        let pool_sync_ms = if live {
            interval.legacy().unwrap_or(1_800_000)
        } else {
            interval.eager_ms()?
        };
        Ok(Self {
            listen: SocketAddrV4::new(address, listening_port),
            advertised_port,
            listener,
            transport,
            peers,
            ping,
            pool_start,
            minimum_ping,
            share_node_info,
            pool_sync_ms,
            interval,
            peer_count_interval: duration(
                "log_peer_connection_count_interval",
                "log_peer_connection_count_interval",
                300000,
            )?,
            startup: r.peers()?,
            user_limits: user_limits(r)?,
        })
    }
    pub fn listen(&self) -> SocketAddrV4 {
        self.listen
    }
    pub fn advertised_port(&self) -> u16 {
        self.advertised_port
    }
    pub fn listener(&self) -> listener::Config {
        self.listener.clone()
    }
    pub fn transport(&self) -> Transport {
        self.transport
    }
    pub fn peers(&self) -> &Peers {
        &self.peers
    }
    /// Legacy ping fields. The i64 start is saturated for wider user values.
    pub fn ping(&self) -> ping::Config {
        self.ping
    }
    pub fn configured_pool_sync_start(&self) -> Option<&serde_json::Number> {
        self.pool_start.as_ref().map(|s| &s.raw)
    }
    pub fn configured_minimum_ping(&self) -> &serde_json::Number {
        &self.minimum_ping
    }
    // Preserve the full schema integer above. The connection needs only its
    // ordering against 1 and 2 and whether it can itself be sent. Saturation
    // keeps both out-of-range cases unsendable, without wrapping to 1 or 2.
    pub fn minimum_ping(&self) -> u16 {
        let value = self.minimum_ping.as_str();
        if value.starts_with('-') {
            0
        } else {
            value.parse().unwrap_or(u16::MAX)
        }
    }
    pub fn share_node_info(&self) -> bool {
        self.share_node_info
    }
    pub fn pool_sync_ms(&self) -> u64 {
        self.pool_sync_ms
    }
    pub fn peer_count_interval(&self) -> Duration {
        self.peer_count_interval
    }

    pub fn apply(&self, config: &mut sync_connection::Config) {
        config.analytics_limits = self.user_limits.clone();
        let network = &mut config.network;
        network.listen = Some(self.listen);
        network.listener = self.listener.clone();
        let transport = &mut network.transport;
        transport.connect_timeout = self.transport.connect_timeout;
        transport.first_ping_timeout = self.transport.first_ping_timeout;
        transport.runtime.handshake_timeout = self.transport.noise_handshake_timeout;
        transport.runtime.close_timeout = self.transport.close_timeout;
        transport.runtime.minimum_ping = self.minimum_ping();
        let policy = &mut network.registry.policy;
        policy.ping_interval = self.peers.ping_interval;
        policy.unblock_interval = self.peers.unblock_interval.clone();
        policy.maximum_inbound = self.peers.maximum_inbound.clone();
        policy.maximum_outbound = self.peers.maximum_outbound.clone();
        policy.maximum_probes = self.peers.maximum_probes.clone();
        policy.single_outbound_per_group = self.peers.single_outbound_per_group;
        policy.resolver_retries = self.peers.resolver_retries;
        policy
            .resolver_backoff
            .clone_from(&self.peers.resolver_backoff);
        network.pool.session.resync_ms = self.pool_sync_ms;
        network.pool_interval = Some(ae_sync::pool::interval::Reader::new(self.interval.clone()));
        network.startup.peers.clone_from(&self.startup.peers);
        network
            .startup
            .blocked_peers
            .clone_from(&self.startup.blocked_peers);
        network.startup.include_default_peers = self.startup.include_default_peers;
        if network.startup.defaults.is_none() {
            network.startup.defaults.clone_from(&self.startup.defaults);
        }
        config.peer.port = self.advertised_port;
        config.peer.ping.share = self.ping.share;
        config.peer.ping.connected_percent = self.ping.connected_percent;
        if self.pool_start.is_some() {
            config.peer.ping.sync_start = self.ping.sync_start;
        }
        ae_p2p::connection_policy::Reader::apply_pool_sync_start(
            &mut config.peer.connection_policy,
            config.peer.ping,
            self.pool_start.as_ref().map(|s| s.height),
        );
        if self.share_node_info {
            config
                .peer
                .node_info
                .get_or_insert_with(ae_sync::peer::info::Metadata::current);
        } else {
            config.peer.node_info = None;
        }
        config.observer.peer_count_interval = Some(self.peer_count_interval);
    }
}
