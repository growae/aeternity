use super::*;
use crate::address::Address;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Selection {
    Connected(Option<Direction>),
    // Retain the entire connection-map key universe for native map traversal
    // before filtering. Ordinary CLI queries keep their existing projection.
    ConnectedWithKeys(Option<Direction>),
    Available(Target),
    Blocked,
}
#[derive(Debug, Clone, Copy)]
pub struct Query {
    pub selection: Selection,
    pub count: bool,
    pub entries: usize,
    pub bytes: usize,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Snapshot {
    Count(usize),
    Peers(Vec<Address>),
    Connected {
        keys: Vec<PeerPublicKey>,
        peers: Vec<Address>,
    },
}
enum View<'a> {
    Peer(&'a Peer),
    Address(&'a Address),
}
impl View<'_> {
    fn bytes(&self) -> Option<usize> {
        let (host, port) = match self {
            Self::Peer(p) => (p.host.len(), 5),
            Self::Address(p) => (
                p.host.len(),
                p.port.as_ref().map_or(0, |p| p.as_decimal().len()),
            ),
        };
        std::mem::size_of::<Address>()
            .checked_add(host)?
            .checked_add(port)
    }
    fn owned(self) -> Address {
        match self {
            Self::Peer(p) => Address {
                id: p.id,
                host: p.host.clone(),
                port: Some(p.port.into()),
            },
            Self::Address(p) => p.clone(),
        }
    }
}
impl Registry {
    fn admin_views(&self, selection: Selection) -> Box<dyn Iterator<Item = View<'_>> + '_> {
        match selection {
            Selection::Available(target) => Box::new(self.pool().available(target).map(View::Peer)),
            Selection::Blocked => Box::new(self.blocked().map(View::Address)),
            Selection::Connected(direction) | Selection::ConnectedWithKeys(direction) => Box::new(
                self.connections()
                    .filter(move |c| {
                        c.status == Status::Connected && direction.is_none_or(|d| d == c.direction)
                    })
                    .map(|c| View::Peer(&c.peer)),
            ),
        }
    }
    // Read the exact native selection without sampling, timer advancement,
    // unblock expiry, random-state changes or a new policy revision.
    pub fn admin_peers(&self, query: Query) -> Result<Snapshot, Error> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if query.count {
            return Ok(Snapshot::Count(self.admin_views(query.selection).count()));
        }
        let mut count = 0usize;
        let mut bytes = std::mem::size_of::<Snapshot>();
        let keyed = matches!(query.selection, Selection::ConnectedWithKeys(_));
        if keyed {
            if self.state.connections.len() > query.entries {
                return Err(Error::ResourceLimit);
            }
            bytes = self
                .state
                .connections
                .len()
                .checked_mul(std::mem::size_of::<PeerPublicKey>())
                .and_then(|n| bytes.checked_add(n))
                .ok_or(Error::ResourceLimit)?;
            if bytes > query.bytes {
                return Err(Error::ResourceLimit);
            }
        }
        for peer in self.admin_views(query.selection) {
            count = count.checked_add(1).ok_or(Error::ResourceLimit)?;
            bytes = bytes
                .checked_add(peer.bytes().ok_or(Error::ResourceLimit)?)
                .ok_or(Error::ResourceLimit)?;
            if count > query.entries || bytes > query.bytes {
                return Err(Error::ResourceLimit);
            }
        }
        if bytes > query.bytes {
            return Err(Error::ResourceLimit);
        }
        let mut peers = Vec::with_capacity(count);
        peers.extend(self.admin_views(query.selection).map(View::owned));
        Ok(if keyed {
            Snapshot::Connected {
                keys: self.state.connections.keys().copied().collect(),
                peers,
            }
        } else {
            Snapshot::Peers(peers)
        })
    }
}
