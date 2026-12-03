use super::*;
use crate::channels::{funding_service, initialization, service};
use ae_channels::{funding, listener::manager, noise::session::Budget, opening, routing};
use num_traits::ToPrimitive;
use rand::RngCore;
use std::net::{IpAddr, SocketAddr};

// Shared application services and local resource budgets. Native query options
// override the corresponding FSM policies; operational budgets stay separate.
pub struct Settings {
    pub configuration: Option<crate::configuration::channels::Live>,
    pub ports: Ports,
    pub admission: admission::Admission,
    pub listeners: manager::Handle,
    pub router: routing::Router,
    pub budget: Budget,
    pub bind: IpAddr,
    pub transport: opening::Config,
    pub service: service::Config,
}
#[derive(Debug)]
pub enum StartError {
    Admission(AdmissionError),
    Options(options::Error),
    Malformed(&'static str),
    Opening(opening::Error),
    Service(service::Error),
    Actor(Arc<service::Error>),
    Registry(registry::Error),
    Unavailable,
    Timeout,
    Random,
}
pub struct Started {
    pub actor: registry::Resident,
    pub client: client::Receiver,
    // Retain raw startup defaults for subsequent frontend commands. Creation
    // ignores ttl; later methods must interpret it at their own native stage.
    pub options: options::Map,
    pub local_addr: Option<SocketAddr>,
}
struct StopOnDrop(Option<registry::Resident>);
impl Drop for StopOnDrop {
    fn drop(&mut self) {
        if let Some(actor) = &self.0 {
            actor.stop();
        }
    }
}

impl<L: Send + 'static> Prepared<L> {
    pub async fn start_fresh(
        self,
        settings: &Settings,
        deadline: Instant,
    ) -> Result<Started, StartError> {
        self.admit_fresh_configured(
            &settings.ports,
            &settings.admission,
            settings.service.funding.inputs,
            deadline,
            settings.configuration.as_ref(),
        )
        .await
        .map_err(StartError::Admission)?
        .start(settings, deadline)
        .await
    }
}
impl<L: Send + 'static> Admitted<L> {
    pub async fn start(
        self,
        settings: &Settings,
        deadline: Instant,
    ) -> Result<Started, StartError> {
        let Self {
            startup,
            mut options,
            admission,
        } = self;
        if !startup.is_current() {
            return Err(StartError::Unavailable);
        }
        if deadline <= Instant::now() {
            return Err(StartError::Timeout);
        }
        let handler = &startup.parsed.handler;
        let mut top = options::Map::from([("port".into(), handler.port.clone())]);
        if let Some(host) = &handler.host {
            top.insert("host".into(), host.clone());
        }
        let connection =
            options::Connection::normalize(&top, &options).map_err(StartError::Options)?;
        options.insert("connection".into(), options::term_map(&connection.terms()));
        let cached = options::Cached::from_terms(&options).map_err(StartError::Options)?;
        let parent = startup.parent.clone().without_http();
        let expected = startup.importer.clone();
        let setup = setup(
            &options,
            &cached,
            parent.information.channel_watches.identity.genesis.0,
        )?;
        let config = configure(&options, &cached, settings.service.clone())?;
        let (request, local_addr) = match cached.role {
            Role::Initiator => {
                let host = host(
                    connection
                        .host
                        .as_ref()
                        .ok_or(StartError::Malformed("host"))?,
                )?;
                let port = integer(
                    connection
                        .port
                        .as_ref()
                        .ok_or(StartError::Malformed("port"))?,
                    "port",
                )?
                .clone();
                let connecting = opening::Connecting::from_admitted(
                    setup,
                    admission,
                    settings.transport.clone(),
                )
                .map_err(StartError::Opening)?;
                let mut temporary = [0; 32];
                rand::rngs::OsRng
                    .try_fill_bytes(&mut temporary)
                    .map_err(|_| StartError::Random)?;
                (
                    funding_service::opening::Request::FreshConnect(Box::new(
                        funding_service::opening::FreshConnect {
                            host,
                            port,
                            connection,
                            temporary,
                            connecting,
                            budget: settings.budget.clone(),
                        },
                    )),
                    None,
                )
            }
            Role::Responder => {
                let port = integer(
                    connection
                        .port
                        .as_ref()
                        .ok_or(StartError::Malformed("port"))?,
                    "port",
                )?
                .to_u16()
                .ok_or(StartError::Malformed("listen_port"))?;
                let responder = opening::Responder::listen_admitted(
                    SocketAddr::new(settings.bind, port),
                    cached.initiator,
                    setup,
                    admission,
                    &settings.listeners,
                    &settings.router,
                    settings.transport.clone(),
                )
                .map_err(StartError::Opening)?
                .with_connection_options(connection)
                .map_err(StartError::Opening)?;
                let local = responder.local_addr();
                (
                    funding_service::opening::Request::Accept(Box::new(responder)),
                    Some(local),
                )
            }
        };
        // Check the exact runtime generation again immediately before spawning.
        if !startup.is_current() {
            return Err(StartError::Unavailable);
        }
        if deadline <= Instant::now() {
            return Err(StartError::Timeout);
        }
        let (activate, activation) = tokio::sync::oneshot::channel();
        let (mut running, client) = parent
            .start_channel_service_with_startup(
                request,
                config,
                Some((activation, Box::new(startup))),
            )
            .map_err(StartError::Service)?;
        let mut receipt = running
            .initialization
            .take()
            .expect("fresh initialization receipt");
        let mut running = Some(running);
        let actor = match parent.retain_channel_service(&mut running) {
            Ok(actor) => actor,
            Err(error) => {
                drop(activate);
                drop(client);
                let mut running = running.expect("failed retention preserves owner");
                running.stop();
                let _ = running.join().await;
                return Err(StartError::Registry(error));
            }
        };
        let mut guard = StopOnDrop(Some(actor.clone()));
        let _ = activate.send(());
        let initialized = receipt.wait(deadline).await;
        match initialized {
            Ok(()) if current(&parent, &expected).is_some() => {
                guard.0.take();
                Ok(Started {
                    actor,
                    client,
                    options,
                    local_addr,
                })
            }
            result => {
                drop(client);
                actor.stop();
                let mut actor = actor;
                loop {
                    match actor.status() {
                        registry::Status::Failed(error)
                            if matches!(result, Err(initialization::Error::Failed)) =>
                        {
                            return Err(StartError::Actor(error));
                        }
                        registry::Status::Running | registry::Status::Handoff => {
                            // The runtime retains and joins the task even if this
                            // waiting caller is cancelled during retirement.
                            if actor
                                .changed(Instant::now() + std::time::Duration::from_secs(30))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
                Err(match result {
                    Err(initialization::Error::Timeout) => StartError::Timeout,
                    _ => StartError::Unavailable,
                })
            }
        }
    }
}

fn integer<'a>(value: &'a Value, field: &'static str) -> Result<&'a BigInt, StartError> {
    match value {
        Value::Integer(n) => Ok(n),
        _ => Err(StartError::Malformed(field)),
    }
}
fn unsigned(value: &Value, field: &'static str) -> Result<Unsigned, StartError> {
    let n = integer(value, field)?;
    if n.sign() == Sign::Minus {
        return Err(StartError::Malformed(field));
    }
    Unsigned::from_field_bytes(&n.to_bytes_be().1).map_err(|_| StartError::Malformed(field))
}
fn setup(
    values: &options::Map,
    cached: &options::Cached,
    chain_hash: [u8; 32],
) -> Result<opening::Setup, StartError> {
    let get = |name: &'static str| values.get(name).ok_or(StartError::Malformed(name));
    Ok(opening::Setup {
        chain_hash,
        terms: opening::Terms {
            initiator: match cached.initiator {
                routing::Initiator::Exact(key) => key,
                routing::Initiator::Any => [0; 32],
            },
            responder: cached.responder,
            initiator_amount: unsigned(get("initiator_amount")?, "initiator_amount")?,
            responder_amount: integer(get("responder_amount")?, "responder_amount")?.clone(),
            push_amount: unsigned(get("push_amount")?, "push_amount")?,
            channel_reserve: unsigned(get("channel_reserve")?, "channel_reserve")?,
            lock_period: cached.lock_period.clone(),
        },
        minimum_depth: opening::Preference {
            strategy: match values.get("minimum_depth_strategy") {
                None => None,
                Some(Value::Atom(s)) if s == "plain" => Some(opening::Strategy::Plain),
                Some(Value::Atom(s)) if s == "txfee" => Some(opening::Strategy::TxFee),
                _ => return Err(StartError::Malformed("minimum_depth_strategy")),
            },
            value: cached.minimum_depth.clone(),
        },
    })
}
fn configure(
    values: &options::Map,
    cached: &options::Cached,
    mut config: service::Config,
) -> Result<service::Config, StartError> {
    config.funding.reports = cached.report.clone();
    config.funding.timeouts = cached.timeouts.clone();
    let raw = |field: &'static str| {
        values
            .get(field)
            .map(|v| integer(v, field).cloned())
            .transpose()
    };
    config.funding.create = funding::RawOptions {
        nonce: raw("nonce")?,
        fee: raw("fee")?,
        gas_price: raw("gas_price")?,
    };
    let Some(Value::Tuple(delta)) = values.get("block_hash_delta") else {
        return Err(StartError::Malformed("block_hash_delta"));
    };
    let [Value::Atom(tag), older, newer, pick] = delta.as_slice() else {
        return Err(StartError::Malformed("block_hash_delta"));
    };
    if tag != "bh_delta" {
        return Err(StartError::Malformed("block_hash_delta"));
    }
    let pin = funding::pin::Policy {
        not_older_than: unsigned(older, "not_older_than")?,
        not_newer_than: unsigned(newer, "not_newer_than")?,
        pick: integer(pick, "pick")?.clone(),
    };
    config.funding.pin = pin.clone();
    config.updates.updates.pin = pin;
    config.updates.message_forwarding = values.get("msg_forwarding") == Some(&Value::atom("true"));
    Ok(config)
}
fn host(value: &Value) -> Result<String, StartError> {
    let Value::List(chars) = value else {
        return Err(StartError::Malformed("host"));
    };
    chars
        .iter()
        .map(|n| {
            integer(n, "host")?
                .to_u32()
                .and_then(char::from_u32)
                .ok_or(StartError::Malformed("host"))
        })
        .collect()
}
