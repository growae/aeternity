//! Process-level release controls, independent of runtime generations.
use std::{
    ffi::OsString,
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::{Server, execute};
#[cfg(not(unix))]
mod unsupported;
#[cfg(not(unix))]
pub use unsupported::{Server, execute};

#[cfg(unix)]
pub(crate) trait Endpoint: Clone + Send + Sync + 'static {
    fn request(&self, action: Action) -> impl Future<Output = serde_json::Value> + Send;
}
#[cfg(unix)]
impl Endpoint for Handle {
    async fn request(&self, action: Action) -> serde_json::Value {
        self.request(action).await
    }
}
#[cfg(unix)]
pub(crate) use unix::exchange;

pub const USAGE: &str = "ae-node ping|pid|stop|restart|reboot|reload --socket PATH [-t MILLISECONDS]\nEnable the private control socket with --control-socket PATH. Reload validates changed files while the current runtime serves, then replaces services over retained storage; it waits for readiness or recovery. Restart joins the current runtime and opens a fresh generation in the same process. Stop waits for process exit, including the supervisor when present. Reboot requests shutdown without waiting; relaunch requires a supervisor (supervise or start --supervise true). The default timeout is 60000 ms. A timed-out or disconnected mutation may still take effect; do not retry automatically.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Ping,
    Pid,
    Stop,
    Restart,
    Reboot,
    Reload,
}
impl Action {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "ping" => Some(Self::Ping),
            "pid" => Some(Self::Pid),
            "stop" => Some(Self::Stop),
            "restart" => Some(Self::Restart),
            "reboot" => Some(Self::Reboot),
            "reload" => Some(Self::Reload),
            _ => None,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Ping => "ping",
            Self::Pid => "pid",
            Self::Stop => "stop",
            Self::Restart => "restart",
            Self::Reboot => "reboot",
            Self::Reload => "reload",
        }
    }
    fn mutates(self) -> bool {
        matches!(
            self,
            Self::Stop | Self::Restart | Self::Reboot | Self::Reload
        )
    }
}
#[derive(Debug)]
pub struct Arguments {
    pub action: Action,
    pub socket: PathBuf,
    pub timeout: Duration,
}
pub(super) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
impl Arguments {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        let action = args
            .next()
            .and_then(|s| s.to_str().and_then(Action::parse))
            .ok_or_else(|| invalid("invalid release command"))?;
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--socket")) {
            return Err(invalid("release command requires --socket PATH"));
        }
        let socket = args
            .next()
            .filter(|p| !p.is_empty())
            .ok_or_else(|| invalid("missing control socket"))?
            .into();
        let timeout = match args.next() {
            None => 60_000,
            Some(option) if option == "-t" => {
                let value = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or_else(|| invalid("missing release timeout"))?;
                if value.is_empty() || value.len() > 5 || !value.bytes().all(|b| b.is_ascii_digit())
                {
                    return Err(invalid("invalid release timeout"));
                }
                value
                    .parse::<u64>()
                    .map_err(|_| invalid("invalid release timeout"))?
            }
            _ => return Err(invalid("invalid release option")),
        };
        if timeout > 60_000 || args.next().is_some() {
            return Err(invalid("invalid release options"));
        }
        Ok(Self {
            action,
            socket,
            timeout: Duration::from_millis(timeout),
        })
    }
}

struct State {
    admission: Option<Arc<()>>,
    phase: &'static str,
    generation: u64,
    busy: bool,
    stopping: bool,
}
impl State {
    fn reply(&self, ok: bool) -> serde_json::Value {
        serde_json::json!({"version":1,"ok":ok,"pid":std::process::id(),"generation":self.generation,"phase":self.phase})
    }
}
struct Request {
    action: Action,
    reply: oneshot::Sender<serde_json::Value>,
}
#[derive(Clone)]
pub struct Handle {
    state: Arc<Mutex<State>>,
    sender: mpsc::Sender<Request>,
    stops: mpsc::Sender<Request>,
}
impl Handle {
    #[cfg(unix)]
    async fn request(&self, action: Action) -> serde_json::Value {
        let receive = {
            let mut state = self.state.lock().unwrap();
            if state.phase == "closed" {
                return state.reply(false);
            }
            if !action.mutates() {
                return state.reply(true);
            }
            if state.stopping
                || (action != Action::Stop
                    && (state.busy || (action == Action::Reload && state.phase != "ready")))
            {
                return state.reply(false);
            }
            let (reply, receive) = oneshot::channel();
            let sender = if action == Action::Stop {
                &self.stops
            } else {
                &self.sender
            };
            if sender.try_send(Request { action, reply }).is_err() {
                return state.reply(false);
            }
            state.busy = true;
            if action == Action::Stop {
                state.stopping = true;
            }
            receive
        };
        receive
            .await
            .unwrap_or_else(|_| self.state.lock().unwrap().reply(false))
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadResult {
    Applied,
    Rejected,
    Recovered,
    Stopped,
}
impl ReloadResult {
    fn name(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Rejected => "rejected",
            Self::Recovered => "recovered",
            Self::Stopped => "stopped",
        }
    }
}
/// A single admission decision for a joined rollback. A stop submitted on
/// the control socket and the decision to write share the same lock.
pub struct RollbackAdmission {
    id: Arc<()>,
    state: Arc<Mutex<State>>,
}
impl RollbackAdmission {
    pub fn admit(self) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.stopping
            || !state.busy
            || !state
                .admission
                .as_ref()
                .is_some_and(|id| Arc::ptr_eq(id, &self.id))
        {
            return false;
        }
        state.admission = None;
        state.phase = "rolling_back";
        true
    }
}

pub struct Owner {
    handle: Handle,
    requests: mpsc::Receiver<Request>,
    stops: mpsc::Receiver<Request>,
    reload: Option<oneshot::Sender<serde_json::Value>>,
    changing_mode: bool,
}
impl Default for Owner {
    fn default() -> Self {
        Self::new()
    }
}
impl Owner {
    pub fn new() -> Self {
        let (sender, requests) = mpsc::channel(1);
        let (stop_sender, stops) = mpsc::channel(1);
        Self {
            handle: Handle {
                state: Arc::new(Mutex::new(State {
                    admission: None,
                    phase: "starting",
                    generation: 0,
                    busy: false,
                    stopping: false,
                })),
                sender,
                stops: stop_sender,
            },
            requests,
            stops,
            reload: None,
            changing_mode: false,
        }
    }
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub fn is_stopping(&self) -> bool {
        self.handle.state.lock().unwrap().stopping
    }
    pub fn ready(&mut self) -> io::Result<()> {
        let mut state = self.handle.state.lock().unwrap();
        if state.stopping {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "stop already requested",
            ));
        }
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("release generation exhausted"))?;
        state.phase = "ready";
        state.busy = self.changing_mode || self.reload.is_some() || !self.requests.is_empty();
        Ok(())
    }
    pub async fn next(&mut self) -> Option<Action> {
        let request = tokio::select! { biased;
            Some(request)=self.stops.recv()=>{ self.accept_stop(request); return Some(Action::Stop); },
            Some(request)=self.requests.recv()=>request,
            else=>return None,
        };
        let action = request.action;
        let accepted = {
            let mut state = self.handle.state.lock().unwrap();
            if state.stopping {
                let _ = request.reply.send(state.reply(false));
                false
            } else {
                state.phase = match action {
                    Action::Restart => "restarting",
                    Action::Reload => "validating",
                    _ => "stopping",
                };
                state.busy = true;
                if action == Action::Reload {
                    self.reload = Some(request.reply);
                } else {
                    let _ = request.reply.send(state.reply(true));
                }
                true
            }
        };
        if accepted {
            Some(action)
        } else {
            self.receive_stop().await;
            Some(Action::Stop)
        }
    }
    // A reserved slot remains available while validation, activation or joined
    // teardown is in progress. Submission itself latches terminal intent.
    pub async fn receive_stop(&mut self) {
        if let Some(request) = self.stops.recv().await {
            self.accept_stop(request);
        }
    }
    fn accept_stop(&mut self, request: Request) {
        self.quiesce(false);
        let _ = request
            .reply
            .send(self.handle.state.lock().unwrap().reply(true));
    }
    /// Reserve the same replacement slot used by a file reload. Stop keeps
    /// priority throughout activation, including readiness notification.
    pub fn begin_mode_change(&mut self) -> bool {
        let mut state = self.handle.state.lock().unwrap();
        if state.stopping || state.busy || state.phase != "ready" {
            return false;
        }
        self.changing_mode = true;
        state.busy = true;
        state.phase = "validating";
        true
    }
    /// Hold the normal replacement slot through restoration. Stop still
    /// has its dedicated channel while the database task is running.
    pub fn begin_rollback(&mut self) -> Option<RollbackAdmission> {
        let mut state = self.handle.state.lock().unwrap();
        if state.stopping || state.busy || state.phase != "ready" {
            return None;
        }
        self.changing_mode = true;
        state.busy = true;
        state.phase = "preparing_rollback";
        let id = Arc::new(());
        state.admission = Some(id.clone());
        Some(RollbackAdmission {
            id,
            state: self.handle.state.clone(),
        })
    }
    pub fn reloading(&mut self, recovering: bool) {
        let mut state = self.handle.state.lock().unwrap();
        if !state.stopping {
            state.phase = if recovering {
                "recovering"
            } else {
                "activating"
            };
        }
    }
    pub fn finish_reload(&mut self, result: ReloadResult) {
        self.changing_mode = false;
        let mut state = self.handle.state.lock().unwrap();
        state.admission = None;
        let result = if state.stopping {
            ReloadResult::Stopped
        } else {
            result
        };
        if !state.stopping {
            state.phase = "ready";
        }
        state.busy = state.stopping || !self.requests.is_empty();
        if let Some(reply) = self.reload.take() {
            let mut value = state.reply(result == ReloadResult::Applied);
            value["result"] = result.name().into();
            let _ = reply.send(value);
        }
    }
    pub fn quiesce(&mut self, restart: bool) {
        {
            let mut state = self.handle.state.lock().unwrap();
            if !restart {
                state.stopping = true;
            }
            state.phase = if restart && !state.stopping {
                "restarting"
            } else {
                "stopping"
            };
            state.busy = true;
            while let Ok(request) = self.requests.try_recv() {
                let _ = request.reply.send(state.reply(false));
            }
            while let Ok(request) = self.stops.try_recv() {
                let _ = request.reply.send(state.reply(true));
            }
        }
        if !restart {
            self.finish_reload(ReloadResult::Stopped);
        }
    }
    pub fn close(&mut self) {
        self.quiesce(false);
        self.requests.close();
        self.stops.close();
        self.handle.state.lock().unwrap().phase = "closed";
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(all(test, unix))]
mod tests;
