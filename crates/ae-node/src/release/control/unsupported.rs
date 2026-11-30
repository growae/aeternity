use super::*;
use std::{path::Path, process::ExitCode};
pub struct Server;
impl Server {
    pub fn bind(_: &Path, _: Handle) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "release control sockets require Unix",
        ))
    }
    pub fn is_finished(&self) -> bool {
        true
    }
    pub async fn join(self) -> io::Result<()> {
        Ok(())
    }
}
pub async fn execute(_: Arguments) -> ExitCode {
    eprintln!("release control sockets require Unix");
    ExitCode::FAILURE
}
