//! Optional process supervision. These controls do not alter consensus rules.
use crate::application::command::{Arguments as Runtime, Command, otp_group, runtime_options};
use std::{collections::VecDeque, ffi::OsString, io, time::Duration};
use tokio::time::Instant;

mod monitor;
mod process;
mod proxy;
mod service;
pub use monitor::Node;
pub use service::run;

pub const USAGE: &str = "ae-node supervise --control-socket PATH <runtime options> [--watchdog-timeout MS] [--restart-limit COUNT] [--restart-window MS] [--restart-backoff MS] [--stop-timeout MS] [--startup-timeout MS]\nRun an optional foreground supervisor, or add --supervise true to start/daemon for detached supervision. Defaults: heartbeat timeout 60000 ms, 5 fault restarts per 60000 ms, 1000 ms backoff, 5000 ms stop grace, 60000 ms startup deadline. Restart keeps the node PID; reboot replaces it. An accepted stop disables recovery before acknowledging. Ping requires a ready child; stop also works during recovery. Existing control/admin socket entries are never reclaimed. A lost supervisor connection requests child shutdown; platform service management is still required to recover the supervisor itself.";

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
#[derive(Clone, Debug)]
pub struct Policy {
    pub watchdog: Duration,
    pub startup: Duration,
    pub grace: Duration,
    pub backoff: Duration,
    pub window: Duration,
    pub limit: usize,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            watchdog: Duration::from_secs(60),
            startup: Duration::from_secs(60),
            grace: Duration::from_secs(5),
            backoff: Duration::from_secs(1),
            window: Duration::from_secs(60),
            limit: 5,
        }
    }
}
#[derive(Debug)]
pub struct Arguments {
    pub runtime: Box<Runtime>,
    pub policy: Policy,
    raw: Vec<OsString>,
}
impl Arguments {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut policy = Policy::default();
        let mut raw = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let args: Vec<_> = args.into_iter().collect();
        for group in runtime_options(&args) {
            let option = &group[0];
            if otp_group(option) {
                raw.extend_from_slice(group);
                continue;
            }
            let value = group
                .get(1)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("missing supervision option value"))?;
            let key = option.to_str().unwrap_or("");
            let (min, max) = match key {
                "--watchdog-timeout" => (1000, 65_535_000),
                "--restart-limit" => (0, 100),
                "--restart-window" => (1000, 3_600_000),
                "--restart-backoff" | "--stop-timeout" | "--startup-timeout" => (0, 60_000),
                _ => {
                    raw.extend_from_slice(group);
                    continue;
                }
            };
            let text = value
                .to_str()
                .ok_or_else(|| invalid("invalid supervision value"))?;
            if text.is_empty()
                || text.len() > 8
                || !text.bytes().all(|b| b.is_ascii_digit())
                || !seen.insert(key.to_owned())
            {
                return Err(invalid("invalid or duplicate supervision option"));
            }
            let n: u64 = text
                .parse()
                .map_err(|_| invalid("invalid supervision value"))?;
            if n < min || n > max {
                return Err(invalid("supervision value out of range"));
            }
            let duration = Duration::from_millis(n);
            match key {
                "--watchdog-timeout" => policy.watchdog = duration,
                "--restart-limit" => policy.limit = n as usize,
                "--restart-window" => policy.window = duration,
                "--restart-backoff" => policy.backoff = duration,
                "--stop-timeout" => policy.grace = duration,
                "--startup-timeout" => policy.startup = duration,
                _ => unreachable!(),
            }
        }
        let runtime = match Command::parse(
            std::iter::once(OsString::from("foreground")).chain(raw.clone()),
        ) {
            Ok(Command::Run(arguments)) => arguments,
            _ => return Err(invalid("invalid supervised runtime arguments")),
        };
        if runtime.control_socket.is_none() {
            return Err(invalid("supervision requires --control-socket PATH"));
        }
        Ok(Self {
            runtime,
            policy,
            raw,
        })
    }
    fn child_args(&self) -> impl Iterator<Item = &OsString> {
        runtime_options(&self.raw)
            .filter(|group| group[0] != "--control-socket" && group[0] != "--admin-socket")
            .flatten()
    }
}
struct Budget {
    faults: VecDeque<Instant>,
    limit: usize,
    window: Duration,
}
impl Budget {
    fn new(policy: &Policy) -> Self {
        Self {
            faults: VecDeque::new(),
            limit: policy.limit,
            window: policy.window,
        }
    }
    fn admit(&mut self, now: Instant) -> bool {
        while self
            .faults
            .front()
            .is_some_and(|t| now.duration_since(*t) >= self.window)
        {
            self.faults.pop_front();
        }
        if self.faults.len() >= self.limit {
            return false;
        }
        self.faults.push_back(now);
        true
    }
}
#[cfg(test)]
mod tests;
