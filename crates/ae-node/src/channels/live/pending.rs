use super::*;
use crate::channels::{reconnect, update_session};
use ae_channels::{
    opening::{
        self,
        reconnect::{AttachmentOutcome, Listener},
    },
    routing,
};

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
    pub(super) async fn receive(
        &mut self,
        transport: &mut Option<Transport>,
        deadline: Instant,
    ) -> Result<funding::Event, funding::Error> {
        loop {
            if let Some(peer) = transport.as_ref() {
                self.flush(&peer.sender(), deadline)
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
                let (peer, first) = result.map_err(opening_error)?;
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
        let (listener, old) = Listener::from_disconnected(&mut self.transport)
            .map_err(|e| update_session::Error::Funding(Box::new(opening_error(e))))?;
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
        deadline: Instant,
    ) -> Result<(), update_session::Error> {
        let pending = self
            .pending
            .as_mut()
            .ok_or(update_session::Error::Binding)?;
        let listener = pending
            .listener
            .take()
            .ok_or(update_session::Error::Binding)?;
        match listener
            .attach_request(request, deadline)
            .map_err(|e| update_session::Error::Funding(Box::new(opening_error(e))))?
        {
            AttachmentOutcome::Rejected(listener) => pending.listener = Some(*listener),
            AttachmentOutcome::Accepted(attachment) => {
                pending.attaching = Some(Box::pin(async move {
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
