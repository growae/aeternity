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

pub const USAGE: &str = "ae-node ping|pid|stop|restart|reboot --socket PATH [-t MILLISECONDS]\nEnable the private control socket with --control-socket PATH. Restart joins the current runtime and opens a fresh generation in the same process. Stop waits for process exit, including the supervisor when present. Reboot requests shutdown without waiting; relaunch requires a supervisor (supervise or start --supervise true). The default timeout is 60000 ms. A timed-out or disconnected mutation may still take effect; do not retry automatically.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Ping,
    Pid,
    Stop,
    Restart,
    Reboot,
}
impl Action {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "ping" => Some(Self::Ping),
            "pid" => Some(Self::Pid),
            "stop" => Some(Self::Stop),
            "restart" => Some(Self::Restart),
            "reboot" => Some(Self::Reboot),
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
        }
    }
    fn mutates(self) -> bool {
        matches!(self, Self::Stop | Self::Restart | Self::Reboot)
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
    phase: &'static str,
    generation: u64,
    busy: bool,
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
            if state.busy {
                return state.reply(false);
            }
            let (reply, receive) = oneshot::channel();
            if self.sender.try_send(Request { action, reply }).is_err() {
                return state.reply(false);
            }
            state.busy = true;
            receive
        };
        receive
            .await
            .unwrap_or_else(|_| self.state.lock().unwrap().reply(false))
    }
}
pub struct Owner {
    handle: Handle,
    requests: mpsc::Receiver<Request>,
}
impl Default for Owner {
    fn default() -> Self {
        Self::new()
    }
}
impl Owner {
    pub fn new() -> Self {
        let (sender, requests) = mpsc::channel(1);
        Self {
            handle: Handle {
                state: Arc::new(Mutex::new(State {
                    phase: "starting",
                    generation: 0,
                    busy: false,
                })),
                sender,
            },
            requests,
        }
    }
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub fn ready(&mut self) -> io::Result<()> {
        let mut state = self.handle.state.lock().unwrap();
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("release generation exhausted"))?;
        state.phase = "ready";
        state.busy = !self.requests.is_empty();
        Ok(())
    }
    pub async fn next(&mut self) -> Option<Action> {
        let request = self.requests.recv().await?;
        let mut state = self.handle.state.lock().unwrap();
        state.phase = if request.action == Action::Restart {
            "restarting"
        } else {
            "stopping"
        };
        state.busy = true;
        let _ = request.reply.send(state.reply(true));
        Some(request.action)
    }
    pub fn quiesce(&mut self, restart: bool) {
        let mut state = self.handle.state.lock().unwrap();
        state.phase = if restart { "restarting" } else { "stopping" };
        state.busy = true;
        while let Ok(request) = self.requests.try_recv() {
            let _ = request.reply.send(state.reply(false));
        }
    }
    pub fn close(&mut self) {
        self.quiesce(false);
        self.requests.close();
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
