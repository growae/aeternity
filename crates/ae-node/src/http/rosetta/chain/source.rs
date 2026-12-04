use super::*;
use crate::{
    configuration::resolution::ApplicationMode,
    http::{construction::service, internal},
    runtime,
};
use ae_chain::{account, repository as repo};
use ae_storage::{gc, snapshots};
use ae_sync::{blocking, chain, network, runtime::connection};
use num_traits::ToPrimitive;
use std::{collections::BTreeMap, future::Future, sync::Arc, time::Instant};

type State = repo::View<snapshots::Reader>;
#[derive(Default)]
pub(in crate::http::rosetta) struct Fence {
    importer: Option<Arc<chain::Importer>>,
    network: Option<Option<connection::Generation>>,
    gc: Option<gc::worker::Client>,
}
impl Fence {
    pub fn check(&self, parent: &runtime::Handle) -> std::result::Result<(), Response> {
        if !parent.status().ready
            || self.importer.as_ref().is_some_and(|old| {
                old.cached_height().is_none()
                    || parent.importer().is_none_or(|now| !Arc::ptr_eq(old, &now))
            })
            || self.gc.as_ref().is_some_and(|old| {
                old.info().is_none_or(|i| !i.running)
                    || parent
                        .worker_bindings()
                        .and_then(|b| b.gc)
                        .and_then(|b| b.current())
                        .is_none_or(|now| !old.same_worker(&now))
            })
        {
            return Err(Response::unavailable(false));
        }
        if let Some(generation) = &self.network {
            let valid = match generation {
                Some(old) => internal::network_current(parent, old),
                None => parent.connections().and_then(|c| c.current()).is_none(),
            };
            if !valid {
                return Err(Response::json(500, error(1)));
            }
        }
        Ok(())
    }
}
pub(in crate::http::rosetta) struct Live {
    parent: runtime::Handle,
    importer: Option<Arc<chain::Importer>>,
    cancel: blocking::Cancellation,
    deadline: Instant,
    executor: tokio::runtime::Handle,
    state: Option<service::Live>,
    pub fence: Fence,
}
impl Live {
    pub fn new(
        parent: runtime::Handle,
        importer: Option<Arc<chain::Importer>>,
        cancel: blocking::Cancellation,
        deadline: Instant,
        executor: tokio::runtime::Handle,
    ) -> Self {
        Self {
            parent,
            importer,
            cancel,
            deadline,
            executor,
            state: None,
            fence: Fence::default(),
        }
    }
    pub fn check(&self) -> Result<()> {
        if self.cancel.cancelled() || Instant::now() >= self.deadline {
            return Err(Error::Operational(Response::unavailable(false)));
        }
        self.fence.check(&self.parent).map_err(Error::Operational)
    }
    fn state(&mut self) -> Result<&service::Live> {
        self.check()?;
        if self.state.is_none() {
            self.state = Some(
                service::Live::new(
                    self.parent.clone(),
                    self.importer.clone(),
                    self.cancel.clone(),
                    self.deadline,
                )
                .map_err(Error::Operational)?,
            );
            self.fence.importer = self.importer.clone();
        }
        Ok(self.state.as_ref().expect("captured state source"))
    }
    fn read<T>(&mut self, read: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        let view = self.state()?.view().map_err(Error::from)?;
        let result = read(&view);
        // Never hold a DB snapshot across a later actor read or worker wait.
        drop(view);
        self.check()?;
        result
    }
    fn generation(&mut self) -> Result<Option<connection::Generation>> {
        self.check()?;
        if self.fence.network.is_none() {
            self.fence.network = Some(self.parent.connections().and_then(|c| c.current()));
        }
        self.check()?;
        let generation = self
            .fence
            .network
            .as_ref()
            .expect("captured network")
            .clone();
        if generation.is_none() && self.parent.mode() == ApplicationMode::Normal {
            return Err(Error::Native);
        }
        Ok(generation)
    }
    fn wait<T>(&self, future: impl Future<Output = Result<T>>) -> Result<T> {
        let result = self
            .executor
            .block_on(async { tokio::time::timeout_at(self.deadline.into(), future).await });
        self.check()?;
        result.map_err(|_| Error::Native)?
    }
    fn gc_enabled(&mut self) -> Result<bool> {
        let Some(binding) = self.parent.worker_bindings().and_then(|b| b.gc) else {
            return Ok(false);
        };
        let client = binding
            .current()
            .ok_or_else(|| Error::Operational(Response::unavailable(false)))?;
        let info = client
            .info()
            .filter(|i| i.running)
            .ok_or_else(|| Error::Operational(Response::unavailable(false)))?;
        self.fence.gc = Some(client);
        Ok(info.enabled)
    }
}
fn repository(error: repo::Error) -> Error {
    match error {
        repo::Error::ResourceLimit
        | repo::Error::Trie(ae_trie::Error::ResourceLimit)
        | repo::Error::Trie(ae_trie::Error::Decode(ae_codec::rlp::DecodeError::ResourceLimit)) => {
            Error::Capacity
        }
        _ => Error::Native,
    }
}
impl Source for Live {
    fn top_key(&mut self) -> Result<Option<Header>> {
        self.read(|state| {
            let view = repo::point::view(state, Default::default()).map_err(repository)?;
            let Some(hash) = view.status().tip else {
                return Ok(None);
            };
            let top = view.require_header(hash).map_err(repository)?;
            if matches!(top, Header::Key(_)) {
                return Ok(Some(top));
            }
            match view
                .header(Hash256(top.common().previous_key_hash))
                .map_err(repository)?
            {
                Some(key @ Header::Key(_)) => Ok(Some(key)),
                _ => Err(Error::Native),
            }
        })
    }
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>> {
        self.read(|state| {
            repo::point::view(state, Default::default())
                .and_then(|v| v.header(hash))
                .map_err(repository)
        })
    }
    fn key(&mut self, height: &BigInt) -> Result<Option<Header>> {
        let Some(height) = height.to_u64() else {
            return Ok(None);
        };
        self.read(|state| {
            let view = repo::point::view(state, Default::default()).map_err(repository)?;
            let Some(hash) = view.canonical_key(height).map_err(repository)? else {
                return Ok(None);
            };
            match view.header(hash).map_err(repository)? {
                Some(key @ Header::Key(_)) => Ok(Some(key)),
                _ => Err(Error::Native),
            }
        })
    }
    fn genesis(&mut self) -> Result<Header> {
        self.read(|state| {
            repo::point::view(state, Default::default())
                .and_then(|v| v.require_header(v.identity().genesis))
                .map_err(repository)
        })
    }
    fn balance(&mut self, key: [u8; 32], selection: Selection) -> Result<Unsigned> {
        let (selection, gc) = match selection {
            Selection::Height(h) => (
                account::Selection::Height(h.to_u128().ok_or(Error::Native)?),
                self.gc_enabled()?,
            ),
            Selection::Hash(h) => (account::Selection::Hash(h), false),
        };
        self.read(|state| {
            account::repository::Reader::new(state, chain::query::accounts::limits(), gc)
                .and_then(|r| r.account(ae_types::AccountPublicKey(key), selection))
                .map(|a| a.balance().clone())
                .map_err(|e| {
                    if e == account::Error::ResourceLimit {
                        Error::Capacity
                    } else {
                        Error::Native
                    }
                })
        })
    }
    fn sync(&mut self) -> Result<Value> {
        let Some(g) = self.generation()? else {
            return Ok(sync_status(false, &json!(100.0), json!(0)));
        };
        let ticket = g.sync.progress().map_err(|e| {
            if e == chain::sync::Error::Busy {
                Error::Capacity
            } else {
                Error::Native
            }
        })?;
        let progress = self.wait(async {
            ticket.wait().await.map_err(|e| {
                if e == chain::sync::Error::Busy {
                    Error::Capacity
                } else {
                    Error::Native
                }
            })
        })?;
        Ok(sync_status(
            progress.syncing,
            &json!(progress.percent),
            json!(progress.target),
        ))
    }
    fn peers(&mut self) -> Result<Vec<Peer>> {
        let Some(g) = self.generation()? else {
            return Ok(vec![]);
        };
        let ticket = g
            .network
            .admin_peers(network::admin::Query {
                selection: network::admin::Selection::ConnectedWithKeys(None),
                count: false,
                entries: 1024,
                bytes: 1 << 20,
            })
            .map_err(network_error)?;
        let held = self.wait(async { ticket.wait().await.map_err(network_error) })?;
        let network::admin::Snapshot::Connected { keys, peers } = held.snapshot.value else {
            return Err(Error::Native);
        };
        if keys.len() > 1024 || peers.len() > 1024 {
            return Err(Error::Capacity);
        };
        let order = ae_vm_fate::maps::order::binary_indices(
            &keys.iter().map(|k| k.as_ref()).collect::<Vec<_>>(),
            ae_vm_fate::maps::Traversal::ToList,
            ae_vm_fate::Limits {
                max_nodes: 1024,
                max_bytes: 1024 * 32,
                ..Default::default()
            },
        )
        .map_err(|_| Error::Native)?;
        let count = peers.len();
        let mut peers: BTreeMap<_, _> = peers.into_iter().map(|p| (p.id, p)).collect();
        if peers.len() != count {
            return Err(Error::Native);
        };
        let mut values = Vec::with_capacity(count);
        for i in order {
            if let Some(peer) = peers.remove(&keys[i]) {
                let port = peer.port.as_ref().ok_or(Error::Native)?.as_decimal();
                if peer.host.len() > 65536 || port.len() > 4096 {
                    return Err(Error::Capacity);
                };
                values.push(Peer {
                    key: peer.id.0,
                    host: json!(crate::http::text::binary(&peer.host)),
                    port: serde_json::from_str(port).map_err(|_| Error::Native)?,
                });
            }
        }
        if !peers.is_empty() {
            return Err(Error::Native);
        };
        Ok(values)
    }
}
fn network_error(error: network::Error) -> Error {
    if error == network::Error::Busy {
        Error::Capacity
    } else {
        Error::Native
    }
}
