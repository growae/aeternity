//! Detached startup with an owned child and a private readiness handoff.
use crate::application::command::{Arguments as Runtime, Command};
use std::{ffi::OsString, io, path::PathBuf, time::Duration};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::{Notification, detach, launch};
#[cfg(not(unix))]
mod unsupported;
#[cfg(not(unix))]
pub use unsupported::{Notification, detach, launch};

pub const USAGE: &str = "ae-node start|daemon --daemon-log FILE --control-socket PATH [--startup-timeout MILLISECONDS] <foreground runtime options>\nStarts a detached node with no terminal input and appends stdout/stderr to a private regular log file. The control socket's parent directory must already be private and owned by the current user. Startup succeeds after runtime readiness and a private child handoff. Default startup timeout: 60000 ms; failed or cancelled startup joins the child. This mode does not install a watchdog or relaunch after reboot/crash.";

#[derive(Debug)]
pub struct Arguments {
    pub runtime: Box<Runtime>,
    pub log: PathBuf,
    pub timeout: Duration,
    raw: Vec<OsString>,
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn runtime(raw: Vec<OsString>) -> io::Result<Box<Runtime>> {
    match Command::parse(std::iter::once(OsString::from("foreground")).chain(raw)) {
        Ok(Command::Run(runtime)) => Ok(runtime),
        _ => Err(invalid("invalid daemon runtime arguments")),
    }
}
impl Arguments {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        let mut raw = Vec::new();
        let mut log = None;
        let mut timeout = None;
        while let Some(option) = args.next() {
            let value = args
                .next()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("missing daemon option value"))?;
            if option == "--daemon-log" {
                if log.replace(PathBuf::from(value)).is_some() {
                    return Err(invalid("duplicate daemon log"));
                }
            } else if option == "--startup-timeout" {
                let text = value
                    .to_str()
                    .ok_or_else(|| invalid("invalid startup timeout"))?;
                if text.is_empty() || text.len() > 5 || !text.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid("invalid startup timeout"));
                }
                let value = text
                    .parse::<u64>()
                    .map_err(|_| invalid("invalid startup timeout"))?;
                if value > 60_000 || timeout.replace(Duration::from_millis(value)).is_some() {
                    return Err(invalid("invalid startup timeout"));
                }
            } else {
                raw.extend([option, value]);
            }
        }
        let runtime = runtime(raw.clone())?;
        if runtime.control_socket.is_none() {
            return Err(invalid("daemon requires --control-socket PATH"));
        }
        Ok(Self {
            runtime,
            log: log.ok_or_else(|| invalid("daemon requires --daemon-log FILE"))?,
            timeout: timeout.unwrap_or(Duration::from_secs(60)),
            raw,
        })
    }
}

#[derive(Debug)]
pub struct ChildArguments {
    pub runtime: Box<Runtime>,
    pub notification: PathBuf,
}
impl ChildArguments {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--notify")) {
            return Err(invalid("missing daemon startup notification"));
        }
        let notification = args
            .next()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("missing daemon startup notification"))?
            .into();
        let runtime = runtime(args.collect())?;
        if runtime.control_socket.is_none() {
            return Err(invalid("daemon requires a control socket"));
        }
        Ok(Self {
            runtime,
            notification,
        })
    }
}

#[cfg(test)]
mod tests;
