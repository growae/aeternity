// Resources of an already funded channel, independent of the funding exchange.
use super::{cache, funding, watch, watcher};
mod pending;
mod send;
use crate::runtime;
use ae_channels::{
    funding::exchange,
    noise::{Role, session},
    opening::{
        Negotiation,
        reconnect::{Binding, Transport},
    },
    timers,
};
use ae_execution::channels::state::State;
use ae_storage::pool::worker;
use ae_sync::chain;
pub use pending::PeerEvent;
pub(super) use pending::Pending;
use pending::Reaccept;
pub(super) use send::Outgoing;
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, Weak},
};
use tokio::time::{Instant, timeout_at};

pub(super) type Retirement = Pin<Box<dyn Future<Output = ()> + Send>>;
pub struct Channel {
    pub(super) retiring: Option<Retirement>,
    pub(super) reaccept: Reaccept,
    pub(super) pending: Option<Pending>,
    pub(super) parent: runtime::Handle,
    pub(super) importer: Weak<chain::Importer>,
    pub(super) id: [u8; 32],
    pub(super) negotiation: Negotiation,
    pub(super) role: Role,
    pub(super) transport: Option<Transport>,
    pub(super) cache: cache::Lease,
    pub(super) cached_base: Option<Arc<State>>,
    pub(super) watcher: Option<watcher::Client>,
    pub(super) pending_chain: Option<watcher::Notification>,
    pub(super) depth_state: ae_channels::assume_depth::State,
    pub(super) frames: VecDeque<session::Received>,
    pub(super) early_frames: VecDeque<session::Received>,
    pub(super) timeouts: timers::Policy,
}
impl Channel {
    pub fn id(&self) -> [u8; 32] {
        self.id
    }
    pub fn negotiation(&self) -> &Negotiation {
        &self.negotiation
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn sender(&self) -> Option<session::Sender> {
        if self.reaccept != Reaccept::Idle {
            return None;
        }
        self.transport.as_ref().map(Transport::sender)
    }
    pub fn cache(&self) -> &cache::Lease {
        &self.cache
    }
    pub fn watcher(&mut self) -> Option<&mut watcher::Client> {
        self.watcher.as_mut()
    }
    pub(super) fn timeouts(&self) -> &timers::Policy {
        &self.timeouts
    }
    pub(super) fn belongs_to(&self, parent: &runtime::Handle) -> bool {
        match (self.importer.upgrade(), parent.importer()) {
            (Some(a), Some(b)) => Arc::ptr_eq(&a, &b),
            _ => false,
        }
    }
    pub fn replace_ledger(&mut self, state: Arc<State>) {
        self.negotiation.replace_ledger(state);
    }
    pub fn prune_local_calls(&mut self) {
        self.negotiation.ledger_mut().prune_calls();
    }
    pub(super) fn pool(&self) -> Result<worker::Client, funding::Error> {
        self.parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .map(|p| p.client)
            .ok_or(funding::Error::Node(watch::Error::Unavailable))
    }
    pub(super) fn replace_transport(
        &mut self,
        transport: Transport,
    ) -> Result<(), exchange::Failure> {
        if transport.binding()
            != (Binding {
                chain: *self.negotiation.chain_hash(),
                channel: self.id,
            })
            || transport.role() != self.role
        {
            return Err(exchange::Failure::ChannelId);
        }
        self.reaccept = Reaccept::Idle;
        self.frames.clear();
        self.early_frames.clear();
        let mut old = self.transport.replace(transport);
        // An accepted route may still be waiting for its first frame.
        // Detach that route now. Only its own transport can drain its casts,
        // and its first frame must never enter the replacement session.
        let retiring: Option<Retirement> = match self.pending.take() {
            Some(mut pending) if !pending.outgoing.is_empty() => {
                let parent = self.parent.clone();
                Some(Box::pin(async move {
                    pending.retire_messages(&mut old).await;
                    if let Some(peer) = old {
                        parent.retire_channel_transport(peer.begin_shutdown()).await;
                    }
                }))
            }
            _ => old.map(|peer| self.parent.retire_channel_transport(peer.begin_shutdown())),
        };
        // Keep joins on the channel across callback timeouts, handoff and stop.
        if let Some(retiring) = retiring {
            self.retiring = Some(match self.retiring.take() {
                None => retiring,
                Some(previous) => Box::pin(async move {
                    previous.await;
                    retiring.await;
                }),
            });
        }
        Ok(())
    }
    pub(super) async fn next_event(
        &mut self,
        deadline: Instant,
        peer_open: bool,
    ) -> Result<funding::Event, funding::Error> {
        if deadline <= Instant::now() {
            return Err(funding::Error::Timeout);
        }
        watch::live(&self.parent, &self.importer).map_err(funding::Error::Node)?;
        if self.reaccept.due(Instant::now()) {
            self.register_reestablish()?;
        }
        // A retry timeout returns to the driver as an ordinary empty poll.
        // Its native FSM timer, commands and watcher remain independent.
        let deadline = self.reaccept.deadline(deadline);
        if let Some(retiring) = &mut self.retiring {
            timeout_at(deadline, retiring)
                .await
                .map_err(|_| funding::Error::Timeout)?;
            self.retiring = None;
        }
        if let Some(frame) = self.early_frames.pop_front() {
            return Ok(funding::Event::Peer(frame));
        }
        if let Some(notification) = self.pending_chain.take() {
            return Ok(funding::Event::Chain(notification));
        }
        if let Some(frame) = self.frames.pop_front() {
            return Ok(funding::Event::Peer(frame));
        }
        let incoming = async {
            if self.reaccept != Reaccept::Idle {
                return std::future::pending().await;
            }
            if let Some(pending) = &mut self.pending {
                pending.receive(&mut self.transport, deadline).await
            } else if peer_open {
                match self.transport.as_mut() {
                    Some(peer) => peer
                        .receive_event()
                        .await
                        .map(funding::Event::Peer)
                        .map_err(|_| funding::Error::Closed),
                    None => std::future::pending().await,
                }
            } else {
                std::future::pending().await
            }
        };
        let notification = async {
            match self.watcher.as_mut() {
                Some(watcher) => watcher
                    .recv(deadline)
                    .await
                    .map_err(funding::Error::Watcher),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            event=notification=>Ok(funding::Event::Chain(event?)),
            frame=timeout_at(deadline,incoming)=>frame.map_err(|_|funding::Error::Timeout)?,
        }
    }
    // The closing path can own a pending attachment, the active transport
    // and queued deliveries. Keep those out of the many parent futures
    // which can terminate a channel. Resources stay owned until polled.
    pub fn shutdown(self) -> impl Future<Output = ()> + Send {
        Box::pin(self.finish_shutdown())
    }

    async fn finish_shutdown(self) {
        let Self {
            retiring,
            mut transport,
            cache,
            watcher,
            pending,
            parent,
            ..
        } = self;
        drop((cache, watcher));
        if let Some(mut pending) = pending {
            pending.retire_messages(&mut transport).await;
        }
        if let Some(retiring) = retiring {
            retiring.await;
        }
        if let Some(transport) = transport {
            parent
                .retire_channel_transport(transport.begin_shutdown())
                .await;
        }
    }
}
