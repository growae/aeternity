use super::*;
use crate::{configuration::resolution::ApplicationMode, runtime};
use ae_storage::pool::{Inspection, worker as pool};
use ae_sync::{blocking, chain, keys, network, runtime::connection};
use ae_types::PeerPublicKey;
use std::sync::Arc;

type Progress = chain::sync::lifecycle::Progress;
struct Owners {
    parent: runtime::Handle,
    importer: Arc<chain::Importer>,
    admission: pool::Client,
    keys: keys::Client,
    network: Option<connection::Generation>,
}
impl Owners {
    fn current(&self) -> bool {
        let Some(bindings) = self.parent.worker_bindings() else {
            return false;
        };
        self.parent.status().ready
            && self
                .parent
                .importer()
                .is_some_and(|i| Arc::ptr_eq(&i, &self.importer))
            && self.admission.info().accepting
            && self.keys.info().accepting
            && bindings
                .admission
                .current()
                .is_some_and(|a| a.client.same_worker(&self.admission))
            && bindings
                .keys
                .and_then(|b| b.current())
                .is_some_and(|k| k.same_worker(&self.keys))
            && match (
                &self.network,
                self.parent.connections().and_then(|c| c.current()),
            ) {
                (Some(a), Some(b)) => {
                    a.number == b.number && a.sync.same_owner(&b.sync) && a.network.status().ready
                }
                (None, None) => true,
                _ => false,
            }
    }
}
pub(in crate::admin) struct Pending {
    owners: Owners,
    interactive: bool,
    chain: Result<chain::query::Ticket<chain::query::Key>, Response>,
    progress: Option<Result<chain::sync::query::Ticket<Progress>, Response>>,
    metrics: Option<Result<network::MetricsTicket, Response>>,
    pool: Result<pool::Ticket<Inspection>, Response>,
    peer: Result<keys::Ticket<PeerPublicKey>, Response>,
}
fn chain_error(e: chain::Error) -> Response {
    if e == chain::Error::Busy {
        limited()
    } else {
        unavailable()
    }
}
fn sync_error(e: chain::sync::Error) -> Response {
    if e == chain::sync::Error::Busy {
        limited()
    } else {
        unavailable()
    }
}
fn network_error(e: network::Error) -> Response {
    if e == network::Error::Busy {
        limited()
    } else {
        unavailable()
    }
}
fn pool_error(e: pool::Error) -> Response {
    if matches!(e, pool::Error::Saturated | pool::Error::RequestTooLarge) {
        limited()
    } else {
        unavailable()
    }
}
fn key_error(e: keys::Error) -> Response {
    if e == keys::Error::Busy {
        limited()
    } else {
        unavailable()
    }
}
impl Pending {
    pub(in crate::admin) fn submit(parent: runtime::Handle) -> Result<Self, Response> {
        Self::with_format(parent, false)
    }
    pub(in crate::admin) fn interactive(parent: runtime::Handle) -> Result<Self, Response> {
        Self::with_format(parent, true)
    }
    fn with_format(parent: runtime::Handle, interactive: bool) -> Result<Self, Response> {
        let importer = parent.importer().ok_or_else(unavailable)?;
        let bindings = parent.worker_bindings().ok_or_else(unavailable)?;
        let admission = bindings.admission.current().ok_or_else(unavailable)?.client;
        let keys = bindings
            .keys
            .and_then(|b| b.current())
            .ok_or_else(unavailable)?;
        let network = parent.connections().and_then(|c| c.current());
        if network.is_none() && parent.mode() == ApplicationMode::Normal {
            return Err(unavailable());
        }
        let owners = Owners {
            parent,
            importer,
            admission,
            keys,
            network,
        };
        if !owners.current() {
            return Err(unavailable());
        }
        // Capture all owners before submission. Store failures alongside accepted
        // tickets so every accepted read settles, even if another queue refuses.
        Ok(Self {
            chain: owners.importer.top_key().map_err(chain_error),
            progress: owners
                .network
                .as_ref()
                .map(|g| g.sync.progress().map_err(sync_error)),
            metrics: owners
                .network
                .as_ref()
                .map(|g| g.network.metrics().map_err(network_error)),
            pool: owners.admission.inspection().map_err(pool_error),
            peer: owners.keys.peer_public_key().map_err(key_error),
            owners,
            interactive,
        })
    }
    pub(in crate::admin) async fn finish(self, cpu: &blocking::Pool) -> Completed {
        let (chain, progress, metrics, pool, peer) = tokio::join!(
            async { self.chain?.wait_retained().await.map_err(chain_error) },
            async {
                match self.progress {
                    Some(ticket) => ticket?.wait().await.map_err(sync_error),
                    None => Ok(Progress {
                        syncing: false,
                        percent: 100.0,
                        target: 0,
                        task: None,
                    }),
                }
            },
            async {
                match self.metrics {
                    Some(ticket) => ticket?.wait().await.map(Some).map_err(network_error),
                    None => Ok(None),
                }
            },
            async { self.pool?.await.map_err(pool_error) },
            async { self.peer?.await.map_err(key_error) },
        );
        let key = match chain {
            Ok(k) => k,
            Err(e) => return e.into(),
        };
        let result = (|| {
            if !self.owners.current() {
                return Err(unavailable());
            }
            let progress = progress?;
            let pool = pool?;
            let peer = peer?;
            let (peers, inbound, outbound) = match metrics? {
                Some(m) => (
                    m.verified
                        .checked_add(m.unverified)
                        .ok_or_else(unavailable)?,
                    m.registry.counts.inbound,
                    m.registry.counts.outbound,
                ),
                None => (0, 0, 0),
            };
            let counts = format::Counts {
                peers,
                inbound,
                outbound,
                pending: pool
                    .active
                    .checked_add(pool.visited)
                    .ok_or_else(unavailable)?,
            };
            Ok((progress, counts, peer))
        })();
        let (progress, counts, peer) = match result {
            Ok(v) => v,
            Err(response) => {
                return Completed {
                    response,
                    _chain: Some(key.credits),
                    _peers: None,
                    _plugin: None,
                    _pool: None,
                };
            }
        };
        let owners = self.owners;
        let job = cpu.reserve(1 << 20).and_then(|r| {
            r.submit(move |cancel| {
                let response = if cancel.cancelled() || !owners.current() {
                    unavailable()
                } else {
                    let render = if self.interactive {
                        format::interactive
                    } else {
                        format::render
                    };
                    render(
                        &key.value,
                        &progress,
                        counts,
                        peer,
                        &owners.parent.information.build,
                    )
                    .unwrap_or_else(|e| e)
                };
                Completed {
                    response,
                    _chain: Some(key.credits),
                    _peers: None,
                    _plugin: None,
                    _pool: None,
                }
            })
        });
        match job {
            Ok(job) => job.await.unwrap_or_else(|_| unavailable().into()),
            Err(_) => limited().into(),
        }
    }
}
