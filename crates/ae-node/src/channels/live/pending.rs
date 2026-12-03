use super::*;
use crate::channels::{client, reconnect, update_session};
use ae_channels::{
    codec,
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
    pub outgoing: VecDeque<(client::PeerMessage, usize)>,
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
                while let Some((message, bytes)) = self.outgoing.front() {
                    peer.sender()
                        .post(
                            &message
                                .message()
                                .map_err(|_| funding::Error::Configuration)?,
                            deadline,
                        )
                        .map_err(|_| funding::Error::Capacity)?;
                    self.outgoing_bytes -= bytes;
                    self.outgoing.pop_front();
                }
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
    pub(in crate::channels) fn post(
        &mut self,
        message: &codec::Message<'_>,
        deadline: Instant,
    ) -> Result<(), update_session::Error> {
        if let Some(sender) = self.sender() {
            if let Some(pending) = &mut self.pending {
                while let Some((message, bytes)) = pending.outgoing.front() {
                    sender
                        .post(
                            &message.message().map_err(update_session::Error::Codec)?,
                            deadline,
                        )
                        .map_err(update_session::Error::Peer)?;
                    pending.outgoing_bytes -= bytes;
                    pending.outgoing.pop_front();
                }
            }
            return sender
                .post(message, deadline)
                .map_err(update_session::Error::Peer);
        }
        let pending = self
            .pending
            .as_mut()
            .ok_or(update_session::Error::Peer(session::Error::Closed))?;
        if pending.role == Role::Initiator && pending.connecting.is_some() {
            if pending.outgoing.len() >= crate::channels::inbox::MAILBOX {
                return Err(update_session::Error::Capacity);
            }
            let bytes = message
                .encoded_len(codec::Limits::default())
                .map_err(update_session::Error::Codec)?;
            if bytes > crate::channels::inbox::BYTES.saturating_sub(pending.outgoing_bytes) {
                return Err(update_session::Error::Capacity);
            }
            let message = client::PeerMessage::new(message)
                .map_err(|e| update_session::Error::Client(Box::new(e)))?;
            pending.outgoing.push_back((message, bytes));
            pending.outgoing_bytes += bytes;
        }
        // gen_server:cast(undefined, ...) acknowledges without retaining a send.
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
