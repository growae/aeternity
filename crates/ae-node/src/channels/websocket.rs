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
    tungstenite::{
        self, Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

pub(crate) mod clients;
mod commands;
mod handshake;
pub mod jobs;
mod observation;
mod reports;
mod returning;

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
    Returning(Box<startup::returning::Error>),
    Reconnect(Box<super::update_service::CommandError>),
    StartupUse(Box<startup::UseError>),
    ReturningChannel,
    Unsupported(jsonrpc::Method),
    ChannelChanged,
    OwnerClosed,
    OwnerException(&'static str),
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
// Live reattachment retains its job through frontend termination instead.
pub async fn serve_queued(
    stream: TcpStream,
    parent: runtime::Handle,
    settings: Arc<startup::fresh::Settings>,
    config: Config,
    jobs: jobs::Handle,
) -> Result<(), Error> {
    serve(
        stream,
        parent,
        settings,
        config,
        || async move {
            match jobs.ask().await {
                Ok(lease) => Ok(Some(lease)),
                // A native queue refusal still evaluates the channel options.
                Err(jobs::Error::Rejected | jobs::Error::Timeout) => Ok(None),
                Err(error) => Err(error),
            }
        },
        true,
    )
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
    serve(stream, parent, settings, config, ask, false).await
}
async fn serve<A, F, L, E>(
    stream: TcpStream,
    parent: runtime::Handle,
    settings: Arc<startup::fresh::Settings>,
    config: Config,
    ask: A,
    queued: bool,
) -> Result<(), Error>
where
    A: FnOnce() -> F + Send,
    F: Future<Output = Result<Option<L>, E>> + Send,
    L: Send + 'static,
    E: Send,
{
    let mut observation = observation::Scope::new(&parent);
    let observer = &observation.observer;
    let result = async {
        config.validate()?;
        let handshake::Upgrade { mut socket, query_bytes, params } =
            handshake::accept(stream, &config, observer).await?;
        // Cowboy starts the idle timer at takeover. Its timeout message
        // waits for websocket_init to return, even when jobs:ask blocks.
        let mut idle = Instant::now() + config.idle_timeout;
        observer.event("upgraded", || serde_json::json!({"query_bytes":query_bytes}));
        let params = params.map_err(Error::NativeStartup)?;
        let timing = if queued {
            startup::StartupDeadline::AfterQueue(config.operation_timeout)
        } else {
            startup::StartupDeadline::Fixed(Instant::now() + config.operation_timeout)
        };
        // sc_ws_handler keeps the job through terminate/3 if startup fails.
        // The actor must also retain it across cancellation before acknowledgement.
        // Share ownership without requiring the caller's lease to be Sync.
        let mut pending = None;
        let held = &mut pending;
        let ask = || async move {
            Ok::<_, E>(ask().await?.map(|lease| {
                let job = Arc::new(std::sync::Mutex::new(lease));
                *held = Some(job.clone());
                job
            }))
        };
        let (mut prepared, deadline) = match parent.prepare_channel_startup_timed(&params, ask, timing).await {
            Ok(prepared) => prepared,
            Err(core::PrepareError::Native(core::Failure::Rejected(error))) => {
                // handler_parsing_error/3 renders only these two errors.
                // Keep the internal wrapper name for the caller.
                let reply = match &error {
                    jsonrpc::Error::Atom(a) if a == "invalid_fsm_id" => Some(error.clone()),
                    jsonrpc::Error::Field { name, reason }
                        if name == "existing_fsm_id_wrapper" && reason == "missing" =>
                    {
                        Some(jsonrpc::Error::field("existing_fsm_id", "missing"))
                    }
                    _ => None,
                };
                if let Some(reply) = reply {
                    startup_error(&mut socket, reply, &config, observer, idle).await?;
                } else {
                    close(&mut socket, &config, Some(CloseCode::Normal)).await;
                    if queued && matches!(&error, jsonrpc::Error::Atom(a) if a == "too_many_ws_sockets") {
                        return Err(Error::Startup);
                    }
                }
                return Err(Error::NativeStartup(core::Failure::Rejected(error)));
            }
            Err(core::PrepareError::Native(
                error @ (core::Failure::InvalidProtocol | core::Failure::LookupRole(_)),
            )) => {
                // These exceptions escape websocket_init before Cowboy can process idle.
                close(&mut socket, &config, Some(CloseCode::Error)).await;
                return Err(Error::NativeStartup(error));
            }
            Err(core::PrepareError::Native(error)) => return Err(Error::NativeStartup(error)),
            Err(_) => return Err(Error::Startup),
        };
        if !queued && !matches!(prepared.target(), startup::Target::Fresh) {
            return Err(Error::ReturningChannel);
        }
        // returning::start refreshes each lookup, including its first one.
        // Keep any owner loss inside the reconnect error handling below.
        let clients = parent.information.channel_services.clients();
        let (started, lease) = if !matches!(prepared.target(), startup::Target::Fresh) {
            match returning::start(prepared, &settings, &clients, deadline).await {
                Ok(started) => started,
                Err(error) => {
                    match returning::rejection(&error) {
                        returning::Rejection::Reply(response) => {
                            startup_error(&mut socket, response, &config, observer, idle).await?;
                        }
                        returning::Rejection::Stop => {
                            close(&mut socket, &config, Some(CloseCode::Normal)).await;
                        }
                        returning::Rejection::Exception => {
                            close(&mut socket, &config, Some(CloseCode::Error)).await;
                        }
                        returning::Rejection::Abort => (),
                    }
                    return Err(error);
                }
            }
        } else {
            prepared
                .refresh_returning()
                .map_err(|e| Error::StartupUse(Box::new(e)))?;
            let started = match prepared.start_fresh(&settings, deadline).await {
                Ok(started) => started,
                Err(error) => {
                    if let Some(error) = commands::startup_error(&error) {
                        startup_error(&mut socket, error, &config, observer, idle).await?;
                    } else if startup_stops_without_reply(&error) {
                        close(&mut socket, &config, Some(CloseCode::Normal)).await;
                    }
                    return Err(Error::Fresh(Box::new(error)));
                }
            };
            (started, None)
        };
        // Fresh and cached starts have acknowledged. A live reattachment
        // keeps its own reference in the active frontend until termination.
        drop(pending);
        let registration = clients.register(started.client.id())?;
        observer.event("attached", || serde_json::json!({"owner":started.actor.id().trace_id()}));
        // Fields retire in declaration order: close the client receiver and release
        // the job before publishing frontend completion to an authenticated takeover.
        struct Active {
            session: commands::Session,
            _lease: Option<Box<dyn Send>>,
            registration: clients::Registration,
        }
        let mut active = Active {
            session: commands::Session::new(started, config.output_bytes, config.query_bytes),
            _lease: lease,
            registration,
        };
        let session = &mut active.session;
        let registration = &active.registration;
        let run = async {
            if idle <= Instant::now() {
                close(&mut socket, &config, Some(CloseCode::Normal)).await;
                return Err(Error::Timeout);
            }
            loop {
                tokio::select! {
                    incoming = socket.next() => {
                        idle = Instant::now() + config.idle_timeout;
                        match incoming {
                            None => return Ok(()),
                            Some(Err(tungstenite::Error::ConnectionClosed)) => return Ok(()),
                            Some(Err(error)) => return Err(error.into()),
                            Some(Ok(Message::Text(text))) => {
                                registration.dispatched();
                                let trace = observer.receive(text.as_str());
                                let result = session.frame(text.as_bytes(), &config, trace.as_deref()).await;
                                let reply = finish_request(&mut socket, &config, result).await?;
                                if let Some(value) = reply { send(&mut socket, value, &config, observer).await?; }
                            }
                            Some(Ok(Message::Close(frame))) => {
                                return acknowledge_close(socket, frame, &config).await;
                            }
                            Some(Ok(Message::Ping(_))) => {
                                registration.dispatched();
                                flush(&mut socket, &config).await?;
                            }
                            Some(Ok(Message::Binary(_) | Message::Pong(_))) => registration.dispatched(),
                            // Cowboy forwards ping/pong and binary frames to the
                            // handler, which records dispatch before ignoring them.
                            Some(Ok(_)) => (),
                        }
                    }
                    report = session.client.recv(Instant::now() + config.idle_timeout) => {
                        match report {
                            Ok(report) => {
                                if let Some(value) = session.report(&report.message,observer)? {
                                    send(&mut socket, value, &config, observer).await?;
                                }
                            }
                            Err(client::Error::Timeout) => (),
                            Err(error) => {
                                let code = matches!(error, client::Error::Closed).then_some(CloseCode::Normal);
                                close(&mut socket, &config, code).await;
                                return Ok(());
                            }
                        }
                    }
                    _ = tokio::time::sleep_until(idle) => {
                        // Cowboy resets on incoming TCP bytes, including partial
                        // frames; outbound reports do not extend the idle deadline.
                        idle = socket.get_ref().last_read() + config.idle_timeout;
                        if idle <= Instant::now() {
                            close(&mut socket, &config, Some(CloseCode::Normal)).await;
                            return Err(Error::Timeout);
                        }
                    },
                }
            }
        };
        tokio::select! { biased; _ = registration.stopped() => Ok(()), result = run => result }
    }.await;
    observation.returned(&result);
    result
}
// An exit during a synchronous gen_statem call escapes sc_ws_api:try_seq.
// Cowboy sends 1011 before terminating, even if earlier batch items replied.
// Ordinary owner shutdown still uses the separate client-receive path.
async fn finish_request(
    socket: &mut Socket,
    config: &Config,
    result: Result<Option<Value>, Error>,
) -> Result<Option<Value>, Error> {
    if matches!(result, Err(Error::OwnerClosed | Error::OwnerException(_))) {
        close(socket, config, Some(CloseCode::Error)).await;
    }
    result
}

// sc_ws_handler:handler_init_error stops without JSON for an invalid
// FSM option or a responder listen port outside the TCP range. The
// supervisor returns an error to the handler in both cases.
fn startup_stops_without_reply(error: &startup::fresh::StartError) -> bool {
    use startup::fresh::{AdmissionError, StartError};
    matches!(
        error,
        StartError::Admission(AdmissionError::Normalization(
            core::init::Error::Invalid { .. }
        )) | StartError::Malformed("listen_port")
    )
}

async fn startup_error(
    socket: &mut Socket,
    error: jsonrpc::Error,
    config: &Config,
    observer: &super::recording::Observer,
    idle: Instant,
) -> Result<(), Error> {
    // An idle message already queued during init precedes the handler's
    // newly scheduled JSON reply. Escaping callback exceptions bypass this path.
    if idle <= Instant::now() {
        close(socket, config, Some(CloseCode::Normal)).await;
        return Ok(());
    }
    if let Some(value) = jsonrpc::error_response(&error, Some(&Default::default()), None) {
        // Native init schedules the text immediately and stop one millisecond
        // later. Cowboy sends a normal close on stop, without awaiting a reply.
        let stop = Instant::now() + Duration::from_millis(1);
        send(socket, value, config, observer).await?;
        tokio::time::sleep_until(stop).await;
        close(socket, config, Some(CloseCode::Normal)).await;
    }
    Ok(())
}
async fn acknowledge_close(
    mut socket: Socket,
    frame: Option<CloseFrame>,
    config: &Config,
) -> Result<(), Error> {
    use tokio::io::AsyncWriteExt;
    use tungstenite::protocol::frame::Frame;

    let Some(mut frame) = frame.filter(|f| !f.reason.is_empty()) else {
        return flush(&mut socket, config).await;
    };

    // Cowboy acknowledges a remote close with the code alone. Tungstenite
    // has queued an echo including the reason and cannot replace it after
    // receiving Close. Earlier replies and pongs were flushed individually.
    // Consume the socket so the queued echo can never be sent afterwards.
    frame.reason = Default::default();
    let mut bytes = Vec::with_capacity(4);
    Frame::close(Some(frame)).format(&mut bytes)?;
    let mut stream = socket.into_inner();
    timeout_at(Instant::now() + config.operation_timeout, async {
        stream.write_all(&bytes).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| Error::Timeout)?
    .map_err(tungstenite::Error::Io)?;
    Ok(())
}

async fn close(socket: &mut Socket, config: &Config, code: Option<CloseCode>) {
    let frame = code.map(|code| CloseFrame {
        code,
        reason: Default::default(),
    });
    let _ = timeout_at(
        Instant::now() + config.operation_timeout,
        socket.close(frame),
    )
    .await;
}
async fn send(
    socket: &mut Socket,
    value: Value,
    config: &Config,
    observer: &super::recording::Observer,
) -> Result<(), Error> {
    let text = serde_json::to_string(&value).map_err(|_| Error::Report)?;
    if text.len() > config.output_bytes {
        return Err(Error::Capacity);
    }
    // Admission to the local send attempt, not a remote delivery receipt.
    observer.text("send_admitted", &text);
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
