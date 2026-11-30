use super::*;
pub use ae_p2p::registry::admin::{Query, Selection, Snapshot};

pub struct Ticket {
    accepted: super::Ticket,
    result: oneshot::Receiver<registry::worker::Retained<Snapshot>>,
}
pub struct Retained {
    pub snapshot: registry::worker::Retained<Snapshot>,
    _accepted: Response,
}
impl Ticket {
    pub async fn wait(self) -> Result<Retained, Error> {
        let accepted = self.accepted.0.await.map_err(|_| Error::Closed)?;
        accepted.result.as_ref().map_err(Clone::clone)?;
        let snapshot = self.result.await.map_err(|_| Error::Closed)?;
        Ok(Retained {
            snapshot,
            _accepted: accepted,
        })
    }
}
impl Handle {
    // Hold both network and registry credits until the snapshot consumer has
    // finished materializing its output, including after owner shutdown.
    pub fn admin_peers(&self, query: Query) -> Result<Ticket, Error> {
        let weight = 256usize
            .checked_add(if query.count { 0 } else { query.bytes })
            .ok_or(Error::Busy)?;
        let (reply, result) = oneshot::channel();
        Ok(Ticket {
            accepted: self.submit(
                Work::AdminPeers {
                    query,
                    reply: Some(reply),
                },
                weight,
            )?,
            result,
        })
    }
}
