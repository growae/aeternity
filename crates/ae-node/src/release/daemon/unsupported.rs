use super::*;
use std::path::Path;
fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "detached startup currently requires Unix",
    )
}
pub fn detach() -> io::Result<()> {
    Err(unsupported())
}
pub async fn launch(_: Arguments) -> io::Result<std::process::Child> {
    Err(unsupported())
}
pub struct Notification;
impl Notification {
    pub async fn connect(_: &Path) -> io::Result<Self> {
        Err(unsupported())
    }
    pub async fn ready(self) -> io::Result<()> {
        Err(unsupported())
    }
}
