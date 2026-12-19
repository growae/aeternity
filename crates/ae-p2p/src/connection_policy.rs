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
    // Absence leaves an embedding application's own ping threshold in force.
    fn pool_sync_start(&self) -> Result<Option<i128>, Error> {
        Ok(None)
    }
}
#[derive(Clone)]
pub struct Reader(Arc<Inputs>);

struct Inputs {
    source: Option<Arc<dyn Source>>,
    // Eager policies that exceed the legacy i64 field still need exact
    // comparisons with u64 heights. The reader holds at most one override.
    fixed: Option<(crate::ping::Config, i128)>,
}
impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConnectionPolicyReader")
    }
}
impl Reader {
    pub fn new(source: Arc<dyn Source>) -> Self {
        Self(Arc::new(Inputs {
            source: Some(source),
            fixed: None,
        }))
    }
    pub fn apply_pool_sync_start(
        policy: &mut Option<Self>,
        ping: crate::ping::Config,
        explicit: Option<i128>,
    ) {
        // Reapplying unrelated settings preserves an earlier host threshold
        // but refreshes any fixed share and percentage used by eager callers.
        let retained = policy.as_ref().and_then(|reader| reader.0.fixed);
        let Some(start) = explicit.or_else(|| retained.map(|(_, start)| start)) else {
            return;
        };
        if policy.is_none() && i128::from(ping.sync_start) == start {
            return;
        }
        let source = policy.as_ref().and_then(|reader| reader.0.source.clone());
        *policy = Some(Self(Arc::new(Inputs {
            source,
            fixed: Some((ping, start)),
        })));
    }
    pub fn pool_sync_start(&self) -> Result<Option<i128>, Error> {
        match self.0.fixed {
            Some((_, start)) => Ok(Some(start)),
            None => self.source()?.pool_sync_start(),
        }
    }
    fn source(&self) -> Result<&dyn Source, Error> {
        self.0.source.as_deref().ok_or(Error::Unavailable)
    }
    pub fn timeout(&self, which: Timeout) -> Result<Duration, Error> {
        self.source()?.timeout(which)
    }
    pub fn wait(&self, which: Timeout) -> Result<Wait, Error> {
        self.source()?.wait(which)
    }
    pub fn share(&self) -> Result<ae_types::Unsigned, Error> {
        match &self.0.source {
            Some(source) => source.share(),
            None => Ok(self.0.fixed.ok_or(Error::Unavailable)?.0.share.into()),
        }
    }
    pub fn connected_percent(&self) -> Result<u8, Error> {
        match &self.0.source {
            Some(source) => source.connected_percent(),
            None => Ok(self.0.fixed.ok_or(Error::Unavailable)?.0.connected_percent),
        }
    }
}
