use super::*;
use ae_p2p::registry::admin::{Query, Snapshot};

pub struct Retained<T> {
    pub value: T,
    _permit: ResultPermit,
}
struct ResultPermit {
    shared: Weak<Shared>,
    bytes: usize,
}
impl Drop for ResultPermit {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            let mut state = shared.lock();
            state.results -= 1;
            state.result_bytes -= self.bytes;
        }
    }
}
impl Client {
    pub fn admin_outstanding(&self) -> (usize, usize) {
        let state = self.shared.lock();
        (state.results, state.result_bytes)
    }
    pub fn admin_peers(&self, query: Query) -> Result<Ticket<Retained<Snapshot>>, Error> {
        let settings = self.shared.settings;
        if !query.count && query.entries > settings.maximum_sample {
            return Err(Error::RequestTooLarge);
        }
        let bytes = 256usize
            .checked_add(if query.count { 0 } else { query.bytes })
            .ok_or(Error::RequestTooLarge)?;
        let permit = {
            let mut state = self.shared.lock();
            if state.stopped {
                return Err(Error::Stopped);
            }
            if bytes > settings.single_request_bytes {
                return Err(Error::RequestTooLarge);
            }
            if state.results >= settings.requests || bytes > settings.bytes - state.result_bytes {
                return Err(Error::Saturated);
            }
            state.results += 1;
            state.result_bytes += bytes;
            ResultPermit {
                shared: Arc::downgrade(&self.shared),
                bytes,
            }
        };
        // Reserve result credit before queueing or cloning. The ordinary job
        // permit is released on receipt; the separate result permit survives
        // formatting, caller delay and worker shutdown.
        self.submit(256, move |service| {
            service.core.ready()?;
            let value = service
                .policy()
                .admin_peers(query)
                .map_err(super::super::Error::Policy)?;
            Ok(Retained {
                value,
                _permit: permit,
            })
        })
    }
}
