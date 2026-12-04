// sc_ws_handler:maybe_reestablish and aesc_fsm:init, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use crate::channels::{reconnect, service};
use ae_channels::{admission, opening::reconnect as transport, options, startup::init};
use num_traits::ToPrimitive;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[derive(Debug)]
pub enum Error {
    Use(UseError),
    Admission(admission::Error),
    Normalize(init::Error),
    Startup(fresh::StartError),
    Random,
}
impl From<fresh::StartError> for Error {
    fn from(value: fresh::StartError) -> Self {
        Self::Startup(value)
    }
}
impl<L: Send + 'static> Prepared<L> {
    pub async fn start_cached(
        self,
        settings: &fresh::Settings,
        deadline: Instant,
    ) -> Result<fresh::Started, Error> {
        let (mut restored, client) = self.restore(deadline).await.map_err(Error::Use)?;
        let admitted = settings
            .admission
            .admit_returning()
            .map_err(Error::Admission)?;
        let mut options = init::normalize(
            &restored
                .options
                .expanded()
                .map_err(fresh::StartError::Options)?,
        )
        .map_err(Error::Normalize)?;
        let connection = restored.options.connection.clone();
        options.insert("connection".into(), options::term_map(&connection.terms()));
        restored.options =
            options::Cached::from_terms(&options).map_err(fresh::StartError::Options)?;
        let configured =
            fresh::start::configure(&options, &restored.options, settings.service.clone())?;
        let binding = transport::Binding {
            chain: self.parent.information.channel_watches.identity.genesis.0,
            channel: restored.owner.id().channel,
        };
        let port = match &connection.port {
            Some(Value::Integer(n)) => n.clone(),
            _ => return Err(fresh::StartError::Malformed("port").into()),
        };
        let (peer, local_addr) = match restored.options.role {
            Role::Initiator => (
                reconnect::Peer::ConnectConfigured(Box::new(reconnect::Connect {
                    transport: transport::Connecting::from_admitted(
                        binding,
                        admitted,
                        settings.transport.clone(),
                    )
                    .map_err(fresh::StartError::Opening)?,
                    host: host(
                        connection
                            .host
                            .as_ref()
                            .ok_or(fresh::StartError::Malformed("host"))?,
                    )?,
                    port,
                    options: connection,
                    budget: settings.budget.clone(),
                })),
                None,
            ),
            Role::Responder => {
                let port = port
                    .to_u16()
                    .ok_or(fresh::StartError::Malformed("listen_port"))?;
                let listener = transport::Listener::listen_admitted_until(
                    SocketAddr::new(settings.bind, port),
                    binding,
                    admitted,
                    &settings.listeners,
                    &settings.router,
                    deadline,
                )
                .await
                .and_then(|l| l.with_connection_options(connection))
                .map_err(fresh::StartError::Opening)?;
                let address = listener.local_addr();
                (reconnect::Peer::Accept(listener), Some(address))
            }
        };
        if !self.is_current() {
            return Err(fresh::StartError::Unavailable.into());
        }
        if deadline <= Instant::now() {
            return Err(fresh::StartError::Timeout.into());
        }
        let config = service::restored::Config {
            recovery: crate::channels::recovery::Config {
                execution: configured.funding.execution,
                ..Default::default()
            },
            reconnect: reconnect::Config {
                forwarding: configured.updates.message_forwarding,
                ..Default::default()
            },
            updates: configured.updates,
        };
        let mut request = Some(service::restored::Request {
            restored,
            peer,
            token: cache::Token::generate().map_err(|_| Error::Random)?,
        });
        let parent = self.parent.clone().without_http();
        let expected = self.importer.clone();
        let (activate, activation) = tokio::sync::oneshot::channel();
        let running = parent
            .start_restored_channel_service_with_startup(
                &mut request,
                config,
                Some((activation, Box::new(self))),
            )
            .map_err(fresh::StartError::Service)?;
        super::ownership::Pending {
            running,
            client,
            options,
            local_addr,
            activate,
        }
        .start(parent, expected, deadline)
        .await
        .map_err(Error::Startup)
    }
}
fn host(value: &Value) -> Result<String, fresh::StartError> {
    let bad = || fresh::StartError::Malformed("host");
    let integer = |n: &Value| match n {
        Value::Integer(n) => n.to_u32().ok_or_else(bad),
        _ => Err(bad()),
    };
    match value {
        Value::List(chars) => chars
            .iter()
            .map(|c| integer(c).and_then(|c| char::from_u32(c).ok_or_else(bad)))
            .collect(),
        Value::Tuple(parts) if parts.len() == 4 => {
            let parts: Vec<u8> = parts
                .iter()
                .map(|p| integer(p).and_then(|p| u8::try_from(p).map_err(|_| bad())))
                .collect::<Result<_, _>>()?;
            Ok(IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(parts).unwrap())).to_string())
        }
        Value::Tuple(parts) if parts.len() == 8 => {
            let parts: Vec<u16> = parts
                .iter()
                .map(|p| integer(p).and_then(|p| u16::try_from(p).map_err(|_| bad())))
                .collect::<Result<_, _>>()?;
            Ok(IpAddr::V6(Ipv6Addr::from(<[u16; 8]>::try_from(parts).unwrap())).to_string())
        }
        _ => Err(bad()),
    }
}
