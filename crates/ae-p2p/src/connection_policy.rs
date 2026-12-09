use std::{fmt, sync::Arc, time::Duration};

// Only socket Connect/Handshake consumers use Infinity. BIF timers retain
// the finite timeout accessor and reject values outside their own domains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    Finite(Duration),
    Infinity,
}
impl Wait {
    pub fn finite(self) -> Result<Duration, Error> {
        match self {
            Self::Finite(duration) => Ok(duration),
            Self::Infinity => Err(Error::Value),
        }
    }
}
impl From<Duration> for Wait {
    fn from(duration: Duration) -> Self {
        Self::Finite(duration)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Timeout {
    Connect,
    Handshake,
    FirstPing,
    Close,
    PeerCount,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Unavailable,
    // The selected getter failed before returning a value to its consumer.
    Expansion,
    Value,
}
// Read each setting at its actual consumer. In particular, a zero-share ping
// does not consult the sampling percentage, and armed timers are immutable.
pub trait Source: Send + Sync {
    fn timeout(&self, which: Timeout) -> Result<Duration, Error>;
    fn wait(&self, which: Timeout) -> Result<Wait, Error> {
        self.timeout(which).map(Wait::Finite)
    }
    fn share(&self) -> Result<ae_types::Unsigned, Error>;
    fn connected_percent(&self) -> Result<u8, Error>;
}
#[derive(Clone)]
pub struct Reader(Arc<dyn Source>);
impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConnectionPolicyReader")
    }
}
impl Reader {
    pub fn new(source: Arc<dyn Source>) -> Self {
        Self(source)
    }
    pub fn timeout(&self, which: Timeout) -> Result<Duration, Error> {
        self.0.timeout(which)
    }
    pub fn wait(&self, which: Timeout) -> Result<Wait, Error> {
        self.0.wait(which)
    }
    pub fn share(&self) -> Result<ae_types::Unsigned, Error> {
        self.0.share()
    }
    pub fn connected_percent(&self) -> Result<u8, Error> {
        self.0.connected_percent()
    }
}
