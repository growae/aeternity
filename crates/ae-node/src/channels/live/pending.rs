use super::*;
use crate::channels::{reconnect, update_session};
use ae_channels::{
    opening::{
        self,
        reconnect::{AttachmentOutcome, Listener},
    },
    routing,
};

// Listener::from_disconnected reserves the route before moving the
// disconnected transport's lease and admission. Keep both on this channel
// through a full registry. No task or additional ownership is required.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::channels) enum Reaccept {
    #[default]
    Idle,
    RetryAt(Instant),
    Unavailable,
}

impl Reaccept {
    pub(super) fn due(self, now: Instant) -> bool {
        matches!(self, Self::RetryAt(at) if at <= now)
    }
    pub(super) fn deadline(self, deadline: Instant) -> Instant {
        match self {
            Self::RetryAt(at) => at.min(deadline),
            _ => deadline,
        }
    }
    fn register<T>(
        &mut self,
        now: Instant,
        attempt: impl FnOnce() -> Result<T, opening::Error>,
    ) -> Result<Option<T>, funding::Error> {
        if *self != Self::Idle && !self.due(now) {
            return Ok(None);
        }
        match attempt() {
            Ok(value) => {
                *self = Self::Idle;
                Ok(Some(value))
            }
            Err(opening::Error::Routing(routing::Error::Capacity)) => {
                *self = Self::RetryAt(now + std::time::Duration::from_secs(1));
                Ok(None)
            }
            // A closed router or lease cannot be reopened through its old
            // handle. Keep watching the chain and allow direct replacement.
            Err(opening::Error::Routing(routing::Error::Closed) | opening::Error::Closed) => {
                *self = Self::Unavailable;
                Ok(None)
            }
            Err(error) => Err(opening_error(error)),
        }
    }
}

pub enum PeerEvent {
    NoiseConnected,
    Attach(Box<routing::Request>),
}
pub(in crate::channels) struct Pending {
    pub connecting: Option<reconnect::Connecting>,
    pub listener: Option<Listener>,
    pub attaching: Option<reconnect::Connecting>,
    pub outgoing: VecDeque<(super::Outgoing, usize)>,
    pub outgoing_bytes: usize,
    pub noise_notice: bool,
    pub first: Option<session::Received>,
    pub read_peer: bool,
    pub role: Role,
}
fn opening_error(error: opening::Error) -> funding::Error {
    funding::Error::Opening(Box::new(error))
}
impl Pending {
    pub(super) async fn retire_messages(&mut self, transport: &mut Option<Transport>) {
        if self.role != Role::Responder || self.outgoing.is_empty() {
            return;
        }
        // Only finish an already accepted attachment. Do not accept another
        // request or dispatch the retained first frame during shutdown.
        let deadline = Instant::now() + session::Config::default().frame_timeout;
        if transport.is_none()
            && let Some(transfer) = self.connecting.take()
            && let Ok(Ok((peer, _))) = timeout_at(deadline, transfer).await
        {
            *transport = Some(peer);
        }
        if let Some(peer) = transport {
            let _ = self.flush_ready(peer.sender(), deadline).await;
        }
    }

    pub(super) async fn receive(
        &mut self,
        transport: &mut Option<Transport>,
        deadline: Instant,
    ) -> Result<funding::Event, funding::Error> {
        loop {
            if !self.outgoing.is_empty()
                && let Some(peer) = transport.as_ref()
            {
                // Keep the admission wait out of the common receive future.
                Box::pin(self.flush_ready(peer.sender(), deadline))
                    .await
                    .map_err(|error| match error {
                        session::Error::Timeout => funding::Error::Timeout,
                        session::Error::Codec(_) => funding::Error::Configuration,
                        _ => funding::Error::Capacity,
                    })?;
            }
            if std::mem::take(&mut self.noise_notice) {
                return Ok(funding::Event::PendingPeer(PeerEvent::NoiseConnected));
            }
            if let Some(first) = self.first.take() {
                return Ok(funding::Event::Peer(first));
            }
            if let Some(connecting) = &mut self.connecting {
                let result = connecting.await;
                self.connecting = None;
                let (peer, first) = result.map_err(|error| {
                    // A failed transfer has no session left to receive its casts.
                    // Release them before returning the channel for handoff.
                    self.outgoing.clear();
                    self.outgoing_bytes = 0;
                    opening_error(error)
                })?;
                *transport = Some(peer);
                self.first = first;
                self.noise_notice = self.role == Role::Initiator;
                continue;
            }
            if let Some(listener) = &mut self.listener {
                let request = listener.receive_attachment().await.map_err(opening_error)?;
                return Ok(funding::Event::PendingPeer(PeerEvent::Attach(Box::new(
                    request,
                ))));
            }
            if self.read_peer
                && let Some(peer) = transport
            {
                let result = peer.receive_event().await;
                if result.is_err() {
                    self.read_peer = false;
                }
                return result
                    .map(funding::Event::Peer)
                    .map_err(|_| funding::Error::Closed);
            }
            return std::future::pending().await;
        }
    }
}
impl Channel {
    pub(in crate::channels) fn prepare_reestablish(&mut self) -> Result<(), update_session::Error> {
        if self.role != Role::Responder
            || self.retiring.is_some()
            || self.pending.as_ref().is_some_and(|pending| {
                pending.connecting.is_some()
                    || pending.listener.is_some()
                    || pending.attaching.is_some()
            })
        {
            return Err(update_session::Error::Binding);
        }
        self.register_reestablish()
            .map_err(|e| update_session::Error::Funding(Box::new(e)))
    }
    pub(super) fn register_reestablish(&mut self) -> Result<(), funding::Error> {
        let Some((listener, old)) = self.reaccept.register(Instant::now(), || {
            Listener::from_disconnected(&mut self.transport)
        })?
        else {
            return Ok(());
        };
        self.retiring = Some(
            self.parent
                .retire_channel_transport(old.begin_shutdown().into()),
        );
        self.pending = Some(Pending {
            connecting: None,
            listener: Some(listener),
            attaching: None,
            outgoing: VecDeque::new(),
            outgoing_bytes: 0,
            noise_notice: false,
            first: None,
            read_peer: true,
            role: self.role,
        });
        Ok(())
    }
    pub(in crate::channels) fn begin_attachment(
        &mut self,
        request: routing::Request,
        closing: bool,
        deadline: Instant,
    ) -> Result<(), update_session::Error> {
        // Several requests can be postponed behind the same signing
        // operation. A direct replacement or an earlier acceptance may
        // have consumed the listener before this request is replayed.
        let Some(pending) = &mut self.pending else {
            request.reject(routing::Rejection::Taken);
            return Ok(());
        };
        let Some(listener) = pending.listener.take() else {
            request.reject(routing::Rejection::Taken);
            return Ok(());
        };
        match listener
            .attach_request(request, deadline)
            .map_err(|e| update_session::Error::Funding(Box::new(opening_error(e))))?
        {
            AttachmentOutcome::Rejected(listener) => pending.listener = Some(*listener),
            AttachmentOutcome::Accepted(attachment) => {
                // Only open enters awaiting_reestablish on attach. In
                // channel_closing the session can already receive casts
                // while its first frame is still with the router. Drive
                // that transfer alongside commands and chain callbacks.
                let slot = if closing {
                    &mut pending.connecting
                } else {
                    &mut pending.attaching
                };
                *slot = Some(Box::pin(async move {
                    attachment
                        .receive()
                        .await
                        .map(|(peer, first)| (peer, Some(first)))
                }))
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn failed_attachment_releases_casts_but_a_paused_receive_keeps_them() {
        use crate::channels::client::PeerMessage;
        use ae_channels::codec;

        let (route, transfer) = tokio::sync::oneshot::channel::<()>();
        let mut pending = Pending {
            connecting: Some(Box::pin(async move {
                let _ = transfer.await;
                Err(opening::Error::Closed)
            })),
            listener: None,
            attaching: None,
            outgoing: VecDeque::new(),
            outgoing_bytes: 0,
            noise_notice: false,
            first: None,
            read_peer: true,
            role: Role::Responder,
        };
        for n in [10, 11] {
            let message = codec::Message::Inband {
                channel_id: &[1; 32],
                from: &[2; 32],
                to: &[3; 32],
                info: &[n],
            };
            let bytes = message.encoded_len(codec::Limits::default()).unwrap();
            let cast = Outgoing::Message(PeerMessage::new(&message).unwrap());
            pending.outgoing.push_back((cast, bytes));
            pending.outgoing_bytes += bytes;
        }
        let bytes = pending.outgoing_bytes;
        let mut peer = None;
        let deadline = Instant::now() + Duration::from_secs(1);
        // A command can win the race without cancelling the transfer itself.
        tokio::select! {
            biased;
            _ = pending.receive(&mut peer, deadline) => panic!("route is still held"),
            _ = std::future::ready(()) => {}
        }
        assert!(pending.connecting.is_some());
        assert_eq!(pending.outgoing.len(), 2);
        assert_eq!(pending.outgoing_bytes, bytes);

        drop(route);
        assert!(matches!(
            pending.receive(&mut peer, deadline).await,
            Err(funding::Error::Opening(error)) if matches!(*error, opening::Error::Closed)
        ));
        assert!(peer.is_none() && pending.connecting.is_none());
        assert!(pending.outgoing.is_empty());
        assert_eq!(pending.outgoing_bytes, 0);
    }

    fn key() -> routing::Key {
        routing::Key::Reestablish {
            chain: [1; 32],
            channel: [2; 32],
            port: 1234,
        }
    }

    #[test]
    fn full_route_table_delays_reaccept_without_consuming_the_owner() {
        let router = routing::Router::new(routing::Config {
            registrations: 1,
            ..Default::default()
        })
        .unwrap();
        let busy = router.register(key()).unwrap();
        let now = Instant::now();
        let mut state = Reaccept::default();
        let admission = ae_channels::admission::Admission::new(1, 1);
        let mut owner = Some(admission.admit_returning().unwrap());
        let mut register = || {
            let registration = router.register(key()).map_err(opening::Error::Routing)?;
            Ok((registration, owner.take().unwrap()))
        };
        assert!(state.register(now, &mut register).unwrap().is_none());
        assert_eq!(admission.admitted().unwrap(), 1);
        let next = state.deadline(now + Duration::from_secs(10));
        assert!(next > now);
        let shorter = now + Duration::from_millis(5);
        assert_eq!(state.deadline(shorter), shorter);
        assert!(!state.due(shorter));
        assert!(state.register(shorter, &mut register).unwrap().is_none());
        assert!(state.due(next));
        assert!(state.register(next, &mut register).unwrap().is_none());
        let retry = state.deadline(next + Duration::from_secs(10));
        assert!(retry > next);
        drop(busy);
        assert!(state.register(next, &mut register).unwrap().is_none());
        let (lease, transferred) = state.register(retry, &mut register).unwrap().unwrap();
        assert_eq!(admission.admitted().unwrap(), 1);
        assert!(owner.is_none());
        assert_eq!(state, Reaccept::Idle);
        assert!(!state.due(retry + Duration::from_secs(60)));
        assert!(matches!(
            router.register(key()),
            Err(routing::Error::Capacity)
        ));
        drop((lease, transferred));
        assert_eq!(admission.admitted().unwrap(), 0);
        assert!(router.register(key()).is_ok());
    }

    #[test]
    fn closed_registration_parks_without_spinning_and_invalid_ownership_still_fails() {
        let router = routing::Router::new(routing::Config {
            registrations: 1,
            ..Default::default()
        })
        .unwrap();
        let busy = router.register(key()).unwrap();
        let now = Instant::now();
        let mut state = Reaccept::default();
        let register = || router.register(key()).map_err(opening::Error::Routing);
        assert!(state.register(now, register).unwrap().is_none());
        router.close();
        drop(busy);
        let next = state.deadline(now + Duration::from_secs(10));
        assert!(state.register(next, register).unwrap().is_none());
        assert_eq!(state, Reaccept::Unavailable);
        let later = next + Duration::from_secs(60);
        assert!(!state.due(later));
        assert_eq!(state.deadline(later), later);
        assert!(
            state
                .register::<()>(later, || panic!("closed route retried"))
                .unwrap()
                .is_none()
        );
        let mut fresh = Reaccept::default();
        assert!(matches!(
            fresh.register::<()>(now, || Err(opening::Error::Protocol)),
            Err(funding::Error::Opening(error)) if matches!(*error,opening::Error::Protocol)
        ));
        assert!(
            fresh
                .register::<()>(now, || Err(opening::Error::Closed))
                .unwrap()
                .is_none()
        );
        assert_eq!(fresh, Reaccept::Unavailable);
    }
}
