use super::*;
use std::{
    future::{Future, pending},
    io::IoSlice,
    pin::Pin,
};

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
struct Writing {
    header: [u8; 2],
    bytes: Vec<u8>,
    used: usize,
    deadline: Instant,
    reply: Option<oneshot::Sender<Result<(), Error>>>,
    credits: OwnedSemaphorePermit,
}
impl Writing {
    fn cancelled(&self) -> bool {
        self.reply.as_ref().is_some_and(oneshot::Sender::is_closed)
    }
    async fn cancellation(&mut self) {
        if let Some(reply) = &mut self.reply {
            reply.closed().await;
        } else {
            pending::<()>().await;
        }
    }
}

struct Terminal {
    shared: Arc<Shared>,
    reason: Error,
}
impl Drop for Terminal {
    fn drop(&mut self) {
        self.shared.live.store(false, Ordering::Release);
        self.shared.terminal.send_replace(Some(self.reason));
    }
}

pub(super) struct Driver {
    socket: TcpStream,
    crypto: Transport,
    input: Input,
    writing: Option<Writing>,
    commands: mpsc::Receiver<Command>,
    events: mpsc::Sender<Received>,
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
    terminal: Terminal,
}
impl Driver {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        socket: TcpStream,
        crypto: Transport,
        commands: mpsc::Receiver<Command>,
        events: mpsc::Sender<Received>,
        stopping: watch::Receiver<Stop>,
        shared: Arc<Shared>,
        budget: Budget,
        config: Config,
        limits: Limits,
        retained: Option<Box<dyn Send>>,
    ) -> Self {
        Self {
            socket,
            crypto,
            input: Input::default(),
            writing: None,
            commands,
            events,
            stopping,
            drain_deadline: None,
            drain_input_closed: false,
            shared: shared.clone(),
            budget,
            config,
            limits,
            _retained: retained,
            terminal: Terminal {
                shared,
                reason: Error::Aborted,
            },
        }
    }
    pub(super) async fn run(mut self) -> Error {
        let mut reason = self.run_inner().await;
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
        self.commands.close();
        self.terminal.reason = reason;
        reason
    }
    async fn run_inner(&mut self) -> Error {
        loop {
            let stop = *self.stopping.borrow_and_update();
            match stop {
                Stop::Abort => return Error::Requested,
                Stop::Drain(deadline) if self.drain_deadline.is_none() => {
                    self.commands.close();
                    self.drain_deadline = Some(deadline);
                    // Shutdown owns the receiver. Its unread input must not
                    // prevent flushing earlier output or retain input credits.
                    self.input = Input::default();
                }
                _ => {}
            }
            let now = Instant::now();
            let deadline = [
                self.input.deadline,
                self.writing.as_ref().map(|w| w.deadline),
                self.drain_deadline,
            ]
            .into_iter()
            .flatten()
            .min();
            if deadline.is_some_and(|d| d <= now) {
                return Error::Timeout;
            }
            if self.writing.as_ref().is_some_and(Writing::cancelled) {
                return Error::Cancelled;
            }
            let readable = if self.drain_deadline.is_some() {
                !self.drain_input_closed
            } else {
                self.input.readable()
            };
            let waiting = self.input.waiting.is_some();
            let delivering = self.input.pending.is_some();
            let writing = self.writing.is_some();
            tokio::select! {
                changed=self.stopping.changed()=>{if changed.is_err() {return Error::Requested;}}
                _=self.events.closed()=>{return Error::Closed;}
                _=async {if let Some(d)=deadline {tokio::time::sleep_until(d).await;}else{pending::<()>().await;}}=>{return Error::Timeout;}
                _=async {self.writing.as_mut().expect("pending write").cancellation().await;},if writing=>{return Error::Cancelled;}
                command=self.commands.recv(),if !writing=>{
                    let Some(command)=command else {
                        return if self.drain_deadline.is_some() {Error::Requested} else {Error::Closed};
                    };
                    if let Err(e)=self.start_write(command) {return e;}
                }
                credit=async {self.input.waiting.as_mut().expect("pending credit").as_mut().await},if waiting=>{
                    self.input.waiting=None;
                    let Ok(credit)=credit else{return Error::Closed;};self.input.credits=Some(credit);
                    if self.input.body.try_reserve_exact(self.input.expected).is_err() {return Error::Capacity;}
                    self.input.body.resize(self.input.expected,0);
                }
                permit=self.events.clone().reserve_owned(),if delivering=>{
                    let Ok(permit)=permit else{return Error::Closed;};
                    if self.input.deadline.is_some_and(|d| d<=Instant::now()) {return Error::Timeout;}
                    permit.send(self.input.pending.take().expect("complete message"));self.input=Input::default();
                }
                ready=self.socket.readable(),if readable=>{
                    if let Err(e)=ready {return Error::Io(e.kind());}
                    let result = if self.drain_deadline.is_some() {
                        self.discard_input()
                    } else {
                        self.read()
                    };
                    if let Err(e)=result {return e;}
                }
                ready=self.socket.writable(),if writing=>{
                    if let Err(e)=ready {return Error::Io(e.kind());}
                    if let Err(e)=self.write() {return e;}
                }
            }
        }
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
        let bytes = self.crypto.seal(&command.bytes?)?;
        self.writing = Some(Writing {
            header: (bytes.len() as u16).to_be_bytes(),
            bytes,
            used: 0,
            deadline: command.deadline,
            reply: command.reply,
            credits: command._credits,
        });
        Ok(())
    }
    fn write(&mut self) -> Result<(), Error> {
        let w = self.writing.as_mut().expect("pending write");
        let written = if w.used < 2 {
            self.socket
                .try_write_vectored(&[IoSlice::new(&w.header[w.used..]), IoSlice::new(&w.bytes)])
        } else {
            self.socket.try_write(&w.bytes[w.used - 2..])
        };
        match written {
            Ok(0) => return Err(Error::PeerClosed),
            Ok(n) => w.used += n,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(());
            }
            Err(e) => return Err(Error::Io(e.kind())),
        }
        if Instant::now() >= w.deadline {
            return Err(Error::Timeout);
        }
        if w.used == w.bytes.len() + 2 {
            let Writing {
                reply,
                bytes,
                credits,
                ..
            } = self.writing.take().expect("finished write");
            drop(bytes);
            drop(credits);
            if let Some(reply) = reply {
                let _ = reply.send(Ok(()));
            }
        }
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
                let bytes = self.crypto.open(&i.body)?;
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
