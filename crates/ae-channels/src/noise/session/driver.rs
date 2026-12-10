use super::*;
use std::{
    future::{Future, pending},
    pin::Pin,
};

mod output;
use output::Output;
mod lifecycle;
use lifecycle::Lifecycle;

type CreditWait =
    Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, tokio::sync::AcquireError>> + Send>>;

#[derive(Default)]
struct Input {
    prefix: [u8; 2],
    prefix_used: usize,
    expected: usize,
    body: Vec<u8>,
    used: usize,
    waiting: Option<CreditWait>,
    credits: Option<OwnedSemaphorePermit>,
    pending: Option<Received>,
    deadline: Option<Instant>,
}
impl Input {
    fn readable(&self) -> bool {
        self.pending.is_none()
            && (self.prefix_used < 2 || (!self.body.is_empty() && self.used < self.body.len()))
    }
}

struct Terminal {
    shared: Arc<Shared>,
    reason: Error,
}
impl Drop for Terminal {
    fn drop(&mut self) {
        self.shared.live.store(false, Ordering::Release);
        self.shared.logical.send_if_modified(|state| {
            if state.is_none() {
                *state = Some(LogicalExit::from_error(self.reason));
                true
            } else {
                false
            }
        });
        self.shared.terminal.send_replace(Some(self.reason));
    }
}

pub(super) struct Driver {
    socket: super::super::socket::Socket,
    crypto: Option<Transport>,
    input: Input,
    output: Output,
    commands_done: bool,
    failure: Option<Error>,
    commands: Option<mpsc::Receiver<Command>>,
    events: Option<mpsc::Sender<Received>>,
    lifecycle: Lifecycle,
    requested: bool,
    stopping: watch::Receiver<Stop>,
    drain_deadline: Option<Instant>,
    drain_input_closed: bool,
    shared: Arc<Shared>,
    budget: Budget,
    config: Config,
    limits: Limits,
    // Listener intake leases retire after socket, crypto and worker allocations.
    _retained: Option<Box<dyn Send>>,
    // Publish terminal status only after dropping socket, crypto and worker-owned
    // queues/credits, including abort before run() is ever polled.
    terminal: Option<Terminal>,
}
impl Driver {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        socket: super::super::socket::Socket,
        crypto: Transport,
        commands: mpsc::Receiver<Command>,
        events: mpsc::Sender<Received>,
        stopping: watch::Receiver<Stop>,
        shared: Arc<Shared>,
        budget: Budget,
        config: Config,
        limits: Limits,
        retained: Option<Box<dyn Send>>,
        watermarks: crate::noise::watermarks::Watermarks,
    ) -> Self {
        let lifecycle = Lifecycle::new(socket.close);
        Self {
            socket,
            crypto: Some(crypto),
            input: Input::default(),
            output: Output::new(watermarks),
            commands_done: false,
            failure: None,
            commands: Some(commands),
            events: Some(events),
            lifecycle,
            requested: false,
            stopping,
            drain_deadline: None,
            drain_input_closed: false,
            shared: shared.clone(),
            budget,
            config,
            limits,
            _retained: retained,
            terminal: Some(Terminal {
                shared,
                reason: Error::Aborted,
            }),
        }
    }
    pub(super) async fn run(mut self) -> Error {
        let result = self.run_inner().await;
        let mut reason = self.failure.unwrap_or(result);
        // Native close ignores an already closed enoise connection, and native
        // casts do not turn a gen_tcp send error into a failed close call. A
        // peer completing its close therefore also completes our requested
        // shutdown. Pending tickets still drop as Closed, never as successful
        // writes. Errors before drain starts and explicit deadlines remain errors.
        if self.drain_deadline.is_some()
            && matches!(
                reason,
                Error::PeerClosed
                    | Error::Io(
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                    )
            )
        {
            reason = Error::Requested;
        }
        self.shared.live.store(false, Ordering::Release);
        self.commands = None;
        self.terminal.as_mut().expect("terminal owner").reason = reason;
        reason
    }
    async fn run_inner(&mut self) -> Error {
        let cancellation = self.shared.cancellation.clone();
        loop {
            let stop = *self.stopping.borrow_and_update();
            match stop {
                Stop::Abort => return Error::Requested,
                Stop::Drain {
                    deadline,
                    started,
                    kind,
                } if !self.requested => {
                    self.requested = true;
                    if let Some(commands) = &mut self.commands {
                        commands.close();
                    }
                    self.drain_deadline =
                        Some(self.drain_deadline.map_or(deadline, |d| d.min(deadline)));
                    self.lifecycle.request(kind, started);
                    // Shutdown owns the receiver. Its unread input must not
                    // prevent flushing earlier output or retain input credits.
                    self.input = Input::default();
                }
                _ => {}
            }
            let now = Instant::now();
            let resource_deadline = [
                self.input.deadline,
                self.output.deadline(),
                self.drain_deadline,
            ]
            .into_iter()
            .flatten()
            .min();
            if resource_deadline.is_some_and(|d| d <= now) {
                return Error::Timeout;
            }
            let step = self.lifecycle.tick(
                now,
                self.output.pending(),
                !self.output.can_accept(),
                self.commands_done,
            );
            if let Some(error) = step.failure {
                self.failure = Some(error);
                self.stop_commands();
            }
            if let Some(reason) = step.exit {
                self.stop_commands();
                // Publish before receive closure, while retaining ciphertext,
                // credits, socket, worker and intake custody until final join.
                self.shared.logical.send_replace(Some(reason));
                self.events = None;
                if self.socket.close.discard {
                    // inet_drv's requested-zero flag discards its remaining
                    // output on port closure, including forced logical exit.
                    self.output = Output::new(Default::default());
                    return Error::Requested;
                }
                let end = now + Duration::from_secs(180);
                self.drain_deadline = Some(self.drain_deadline.map_or(end, |d| d.min(end)));
            }
            if self.commands_done && self.output.is_empty() {
                return if self.drain_deadline.is_some() || self.failure.is_some() {
                    Error::Requested
                } else {
                    Error::Closed
                };
            }
            let deadline = [
                resource_deadline,
                self.drain_deadline,
                self.lifecycle.deadline(),
            ]
            .into_iter()
            .flatten()
            .min();
            let retiring = self.drain_deadline.is_some() || self.failure.is_some();
            let readable = if retiring {
                !self.drain_input_closed
            } else {
                self.input.readable()
            };
            let waiting = self.input.waiting.is_some();
            let delivering = self.input.pending.is_some();
            let writing = !self.output.is_empty();
            let accepting = !self.commands_done && self.output.can_accept();
            let events = self.events.clone();
            tokio::select! {
                changed=self.stopping.changed()=>{if changed.is_err() {return Error::Requested;}}
                _=async {events.as_ref().expect("live events").closed().await},if events.is_some()=>{return Error::Closed;}
                _=async {if let Some(d)=deadline {tokio::time::sleep_until(d).await;}else{pending::<()>().await;}}=>{}
                _=cancellation.notified()=>{
                    if self.output.cancelled() {return Error::Cancelled;}
                }
                command=async {self.commands.as_mut().expect("command intake").recv().await},if accepting=>{
                    match command {
                        None => {
                            self.commands_done = true;
                            self.commands = None;
                        }
                        Some(command) => if let Err(error)=self.start_write(command) {
                            // Previously accepted driver output precedes this
                            // application failure. Retain it while rejecting and
                            // releasing later application commands.
                            self.failure = Some(error);
                            self.lifecycle.fail(error, Instant::now());
                            self.stop_commands();
                        }
                    }
                }
                credit=async {self.input.waiting.as_mut().expect("pending credit").as_mut().await},if waiting=>{
                    self.input.waiting=None;
                    let Ok(credit)=credit else{return Error::Closed;};self.input.credits=Some(credit);
                    if self.input.body.try_reserve_exact(self.input.expected).is_err() {return Error::Capacity;}
                    self.input.body.resize(self.input.expected,0);
                }
                permit=async {events.clone().expect("live events").reserve_owned().await},if delivering=>{
                    let Ok(permit)=permit else{return Error::Closed;};
                    if self.input.deadline.is_some_and(|d| d<=Instant::now()) {return Error::Timeout;}
                    permit.send(self.input.pending.take().expect("complete message"));self.input=Input::default();
                }
                ready=self.socket.readable(),if readable=>{
                    if let Err(e)=ready {return Error::Io(e.kind());}
                    let result = if retiring {
                        self.discard_input()
                    } else {
                        self.read()
                    };
                    if let Err(e)=result {return e;}
                }
                ready=self.socket.writable(),if writing=>{
                    if let Err(e)=ready {return Error::Io(e.kind());}
                    if let Err(e)=self.output.write(&self.socket) {return e;}
                }
            }
        }
    }
    fn stop_commands(&mut self) {
        self.shared.live.store(false, Ordering::Release);
        // Drop the receiver too: outstanding queue reservations must not keep
        // later application messages alive after logical session termination.
        self.commands = None;
        self.commands_done = true;
        self.input = Input::default();
    }
    fn discard_input(&mut self) -> Result<(), Error> {
        // The closing owner no longer consumes events. Continue reading without
        // allocating frames: stopping TCP input can deadlock two draining peers.
        // One bounded read per turn leaves writes and the close deadline runnable.
        let mut bytes = [0; 16 * 1024];
        match self.socket.try_read(&mut bytes) {
            Ok(0) => self.drain_input_closed = true,
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) => {}
            Err(e) => return Err(Error::Io(e.kind())),
        }
        Ok(())
    }
    fn start_write(&mut self, command: Command) -> Result<(), Error> {
        if command
            .reply
            .as_ref()
            .is_some_and(oneshot::Sender::is_closed)
        {
            return Ok(());
        }
        if command.deadline <= Instant::now() {
            let Command {
                reply,
                bytes,
                _credits,
                ..
            } = command;
            drop(bytes);
            drop(_credits);
            if let Some(reply) = reply {
                let _ = reply.send(Err(Error::Timeout));
                return Ok(());
            }
            return Err(Error::Timeout);
        }
        let started = Instant::now();
        let bytes = self
            .crypto
            .as_mut()
            .expect("owned crypto")
            .seal(&command.bytes?)?;
        self.output.push(
            &self.socket,
            bytes,
            command.deadline,
            command.reply,
            command._credits,
        )?;
        self.lifecycle.sent(started, !self.output.can_accept());
        Ok(())
    }
    fn read(&mut self) -> Result<(), Error> {
        let i = &mut self.input;
        let header = i.prefix_used < 2;
        let buffer = if header {
            &mut i.prefix[i.prefix_used..]
        } else {
            &mut i.body[i.used..]
        };
        let n = match self.socket.try_read(buffer) {
            Ok(0) => return Err(Error::PeerClosed),
            Ok(n) => n,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(());
            }
            Err(e) => return Err(Error::Io(e.kind())),
        };
        if i.deadline.is_none() {
            i.deadline = Some(
                Instant::now()
                    .checked_add(self.config.frame_timeout)
                    .ok_or(Error::Configuration)?,
            );
        }
        if header {
            i.prefix_used += n;
            if i.prefix_used == 2 {
                i.expected = usize::from(u16::from_be_bytes(i.prefix));
                if i.expected < 16 {
                    return Err(Error::Noise(NoiseError::InvalidRecord));
                }
                if i.expected > self.limits.message_bytes + 16 {
                    return Err(Error::Capacity);
                }
                let cost = incoming_cost(i.expected, self.limits);
                if cost > self.budget.incoming_size {
                    return Err(Error::Capacity);
                }
                i.waiting = Some(Box::pin(
                    self.budget.incoming.clone().acquire_many_owned(cost as u32),
                ));
            }
        } else {
            i.used += n;
            if i.used == i.expected {
                let bytes = self.crypto.as_mut().expect("owned crypto").open(&i.body)?;
                let frame = Frame::from_bytes(bytes, self.limits)?;
                // Skip the display decode/allocation when diagnostics are disabled.
                if let Some(output) = &self.shared.diagnostics
                    && output.enabled()
                    && let Ok(message) = frame.message()
                {
                    output.record(crate::diagnostics::Direction::Incoming, &message);
                }
                i.body = Vec::new();
                i.pending = Some(Received {
                    frame,
                    generation: self.shared.generation.clone(),
                    _credits: i.credits.take().expect("reserved frame"),
                });
            }
        }
        Ok(())
    }
}
impl Drop for Driver {
    fn drop(&mut self) {
        if !self.socket.managed() {
            return;
        }
        let reason = self.terminal.as_ref().expect("terminal owner").reason;
        self.shared.live.store(false, Ordering::Release);
        self.shared.logical.send_if_modified(|state| {
            if state.is_none() {
                *state = Some(LogicalExit::from_error(reason));
                true
            } else {
                false
            }
        });
        self.commands = None;
        if self.socket.close.discard {
            self.output = Output::new(Default::default());
        }
        // A cancelled driver cannot publish final cleanup or release retained
        // intake/output allocations merely because its async task has stopped.
        // The pool drops this capsule only after the final descriptor closes.
        self.socket.retain(Box::new((
            self.crypto.take(),
            std::mem::take(&mut self.input),
            std::mem::replace(&mut self.output, Output::new(Default::default())),
            self._retained.take(),
            self.terminal.take(),
        )));
    }
}
