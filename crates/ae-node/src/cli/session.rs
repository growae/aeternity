// Interactive Aeternity CLI frontend. The command transport remains the
// authenticated local admin socket; accepted commands are never retried.
use std::{ffi::OsString, io, path::PathBuf};
#[cfg(unix)]
mod input;
#[cfg(unix)]
mod render;
#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::run;

pub const USAGE: &str = "ae-node cli --socket PATH [-t MILLISECONDS]\nOpen the interactive CLI on the node's private local admin socket. TAB completes commands; arrows navigate history; Ctrl-C cancels a line; Ctrl-D on an empty line or exit closes the session. Lines are limited to 8192 UTF-8 bytes; history retains at most 64 entries and 256 KiB. Long lines scroll horizontally. Piped input executes UTF-8 lines without the banner or terminal controls; EOF executes a final nonempty line. A rejected line is never executed. A lost response does not cancel a submitted command and must not be automatically retried. The timeout defaults to 10000 ms (maximum 60000).";

#[derive(Debug)]
pub struct Arguments {
    socket: PathBuf,
    timeout: String,
}
impl Arguments {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--socket")) {
            return Err(invalid("cli requires --socket PATH"));
        }
        let socket = args
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("cli requires a socket path"))?
            .into();
        let timeout = match args.next() {
            None => "10000".to_owned(),
            Some(flag) if flag == "-t" => args
                .next()
                .and_then(|v| v.into_string().ok())
                .filter(|v| {
                    !v.is_empty()
                        && v.len() <= 5
                        && v.bytes().all(|b| b.is_ascii_digit())
                        && v.parse::<u64>().is_ok_and(|n| n <= 60_000)
                })
                .ok_or_else(|| invalid("invalid CLI timeout"))?,
            _ => return Err(invalid("unsupported CLI option")),
        };
        if args.next().is_some() {
            return Err(invalid("unexpected CLI arguments"));
        }
        Ok(Self { socket, timeout })
    }
    #[cfg(unix)]
    fn command(&self, line: &str) -> io::Result<crate::admin::Arguments> {
        crate::admin::Arguments::parse([
            OsString::from("--socket"),
            self.socket.clone().into_os_string(),
            OsString::from("cli"),
            OsString::from(line),
            OsString::from("-t"),
            OsString::from(&self.timeout),
        ])
    }
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
#[cfg(not(unix))]
pub async fn run(arguments: Arguments) -> io::Result<u8> {
    let _ = (arguments.socket, arguments.timeout);
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "interactive CLI requires Unix terminal and admin socket support",
    ))
}
