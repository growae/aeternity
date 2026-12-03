// sc_ws_handler/sc_ws_api socket lifecycle, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{client, startup};
use crate::runtime;
use ae_channels::{jsonrpc, startup as core};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{self, Message},
};

mod commands;
mod handshake;
pub mod jobs;
mod reports;

// Operational limits are separate from the native channel options. The caller
// owns the TCP listener, shared Noise services and jobs admission policy.
#[derive(Clone, Debug)]
pub struct Config {
    pub header_bytes: usize,
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub query_bytes: usize,
    pub handshake_timeout: Duration,
    pub operation_timeout: Duration,
    pub idle_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            header_bytes: 16 << 10,
            input_bytes: 1 << 20,
            output_bytes: 16 << 20,
            query_bytes: 1 << 20,
            handshake_timeout: Duration::from_secs(5),
            operation_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(60),
        }
    }
}
impl Config {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !(1024..=1 << 20).contains(&self.header_bytes)
            || !(1024..=16 << 20).contains(&self.input_bytes)
            || !(1024..=64 << 20).contains(&self.output_bytes)
            || !(1024..=8 << 20).contains(&self.query_bytes)
            || self.query_bytes > self.output_bytes
            || [
                self.handshake_timeout,
                self.operation_timeout,
                self.idle_timeout,
            ]
            .into_iter()
            .any(|d| d.is_zero() || Instant::now().checked_add(d).is_none())
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}
#[derive(Debug)]
pub enum Error {
    Configuration,
    Transport(Box<tungstenite::Error>),
    Timeout,
    Capacity,
    Startup,
    NativeStartup(core::Failure),
    Fresh(Box<startup::fresh::StartError>),
    ReturningChannel,
    Unsupported(jsonrpc::Method),
    ChannelChanged,
    Report,
}
impl From<tungstenite::Error> for Error {
    fn from(value: tungstenite::Error) -> Self {
        Self::Transport(Box::new(value))
    }
}
type Socket = WebSocketStream<handshake::Stream>;

// The application owns the queue. The job lease follows the existing startup
// guard through actor acknowledgement, including rejected and cancelled starts.
pub async fn serve_queued(
    stream: TcpStream,
    parent: runtime::Handle,
    settings: Arc<startup::fresh::Settings>,
    config: Config,
    jobs: jobs::Handle,
) -> Result<(), Error> {
    serve_fresh(stream, parent, settings, config, || async move {
        jobs.ask().await.map(Some)
    })
    .await
}

// Run on the listener's owned connection task. No detached socket/actor work is
// spawned here. Cancellation drops the client receiver; the retained actor's
// native keep_running policy decides its lifetime. The startup lease is held
// until the FSM acknowledgement by start_fresh, including cancellation races.
// Returning channels require the frontend recovery/takeover coordinator and are
// rejected here without restoring, stopping or replacing an existing actor.
pub async fn serve_fresh<A, F, L, E>(
    stream: TcpStream,
    parent: runtime::Handle,
    settings: Arc<startup::fresh::Settings>,
    config: Config,
    ask: A,
) -> Result<(), Error>
where
    A: FnOnce() -> F + Send,
    F: Future<Output = Result<Option<L>, E>> + Send,
    L: Send + 'static,
    E: Send,
{
    config.validate()?;
    let (mut socket, query) = handshake::accept(stream, &config).await?;
    let params = core::Params::parse(
        &query,
        core::Limits {
            query_bytes: config.header_bytes,
            pairs: 128,
        },
    )
    .map_err(Error::NativeStartup)?;
    let deadline = Instant::now() + config.operation_timeout;
    let prepared = match parent.prepare_channel_startup(&params, ask, deadline).await {
        Ok(prepared) => prepared,
        Err(core::PrepareError::Native(core::Failure::Rejected(error))) => {
            // Only these parser errors are rendered by native init. Other
            // failures terminate the upgraded connection without a response.
            if matches!(&error, jsonrpc::Error::Atom(a) if a == "invalid_fsm_id")
                || matches!(&error, jsonrpc::Error::Field { name, reason }
                    if name == "existing_fsm_id" && reason == "missing")
            {
                startup_error(&mut socket, error.clone(), &config).await?;
            }
            return Err(Error::NativeStartup(core::Failure::Rejected(error)));
        }
        Err(core::PrepareError::Native(error)) => return Err(Error::NativeStartup(error)),
        Err(_) => return Err(Error::Startup),
    };
    if !matches!(prepared.target(), startup::Target::Fresh) {
        return Err(Error::ReturningChannel);
    }
    let started = match prepared.start_fresh(&settings, deadline).await {
        Ok(started) => started,
        Err(error) => {
            if let Some(error) = commands::startup_error(&error) {
                startup_error(&mut socket, error, &config).await?;
            }
            return Err(Error::Fresh(Box::new(error)));
        }
    };
    let mut session = commands::Session::new(started, config.output_bytes, config.query_bytes);
    let mut idle = Instant::now() + config.idle_timeout;
    loop {
        tokio::select! {
            incoming = socket.next() => {
                idle = Instant::now() + config.idle_timeout;
                match incoming {
                    None => return Ok(()),
                    Some(Err(tungstenite::Error::ConnectionClosed)) => return Ok(()),
                    Some(Err(error)) => return Err(error.into()),
                    Some(Ok(Message::Text(text))) => {
                        let reply = session.frame(text.as_bytes(), &config).await?;
                        if let Some(value) = reply { send(&mut socket, value, &config).await?; }
                    }
                    Some(Ok(Message::Close(_))) => {
                        flush(&mut socket, &config).await?;
                        return Ok(());
                    }
                    Some(Ok(Message::Ping(_))) => { flush(&mut socket, &config).await?; }
                    // Cowboy consumes control frames and ignores binary input.
                    Some(Ok(_)) => (),
                }
            }
            report = session.client.recv(Instant::now() + config.idle_timeout) => {
                match report {
                    Ok(report) => {
                        if let Some(value) = session.report(&report.message)? {
                            send(&mut socket, value, &config).await?;
                        }
                    }
                    Err(client::Error::Timeout) => (),
                    Err(_) => { let _ = timeout_at(Instant::now()+config.operation_timeout, socket.close(None)).await; return Ok(()); }
                }
            }
            _ = tokio::time::sleep_until(idle) => {
                // Cowboy resets on incoming TCP bytes, including partial
                // frames; outbound reports do not extend the idle deadline.
                idle = socket.get_ref().last_read() + config.idle_timeout;
                if idle <= Instant::now() { return Err(Error::Timeout); }
            },
        }
    }
}
async fn startup_error(
    socket: &mut Socket,
    error: jsonrpc::Error,
    config: &Config,
) -> Result<(), Error> {
    if let Some(value) = jsonrpc::error_response(&error, Some(&Default::default()), None) {
        send(socket, value, config).await?;
    }
    Ok(())
}
async fn send(socket: &mut Socket, value: Value, config: &Config) -> Result<(), Error> {
    let text = serde_json::to_string(&value).map_err(|_| Error::Report)?;
    if text.len() > config.output_bytes {
        return Err(Error::Capacity);
    }
    timeout_at(
        Instant::now() + config.operation_timeout,
        socket.send(Message::text(text)),
    )
    .await
    .map_err(|_| Error::Timeout)??;
    Ok(())
}
async fn flush(socket: &mut Socket, config: &Config) -> Result<(), Error> {
    timeout_at(Instant::now() + config.operation_timeout, socket.flush())
        .await
        .map_err(|_| Error::Timeout)??;
    Ok(())
}
