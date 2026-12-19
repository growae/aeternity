use super::*;
use crate::configuration::network::connection::Policy;
use ae_p2p::connection_policy::{Error as ReadError, Source, Timeout, Wait};

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Policy, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    Policy::resolve(&resolved).map_err(|e| Error::Publication(PublishError::Network(e)))
}
impl Source for Client {
    fn timeout(&self, which: Timeout) -> Result<std::time::Duration, ReadError> {
        let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
        let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
        state.connection.timeout(which)
    }
    fn wait(&self, which: Timeout) -> Result<Wait, ReadError> {
        let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
        let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
        state.connection.wait(which)
    }
    fn share(&self) -> Result<ae_types::Unsigned, ReadError> {
        let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
        let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
        state.connection.share()
    }
    fn pool_sync_start(&self) -> Result<Option<i128>, ReadError> {
        let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
        let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
        Ok(state.connection.pool_sync_start())
    }
    fn connected_percent(&self) -> Result<u8, ReadError> {
        let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
        let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
        state.connection.percent()
    }
}
