// Native protocol sends cast to a session PID, including absent/dead sessions.
// A physical connection still reports its independent disconnect to the actor.
use super::*;
use crate::channels::{client, update_session};
use ae_channels::codec;
use update_session::Error;

pub(in crate::channels) enum Outgoing {
    Message(client::PeerMessage),
    EncodingFailure(codec::Error),
}
impl Outgoing {
    fn post(&self, sender: &session::Sender, deadline: Instant) -> Result<(), session::Error> {
        match self {
            Self::Message(message) => sender.post(&message.message()?, deadline),
            Self::EncodingFailure(error) => sender.post_encoding_failure(*error, deadline),
        }
    }
}
impl Pending {
    // A connecting responder already owns an accepted session. A listener
    // alone has no session to receive a cast.
    pub(super) async fn flush_ready(
        &mut self,
        sender: session::Sender,
        deadline: Instant,
    ) -> Result<(), session::Error> {
        loop {
            match self.flush(&sender, deadline) {
                Err(session::Error::Capacity) => (),
                result => return result,
            }
            let Some((Outgoing::Message(message), bytes)) = self.outgoing.front() else {
                return Err(session::Error::Capacity);
            };
            // A cancelled wait leaves the head and byte credit intact.
            // After admission the driver owns the cast, even across shutdown.
            match sender.post_when_ready(&message.message()?, deadline).await {
                Ok(()) => {
                    self.outgoing_bytes -= bytes;
                    self.outgoing.pop_front();
                }
                Err(session::Error::Closed) => {
                    self.outgoing.clear();
                    self.outgoing_bytes = 0;
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(super) fn flush(
        &mut self,
        sender: &session::Sender,
        deadline: Instant,
    ) -> Result<(), session::Error> {
        while let Some((message, bytes)) = self.outgoing.front() {
            match message.post(sender, deadline) {
                Ok(()) => (),
                Err(session::Error::Closed) => {
                    self.outgoing.clear();
                    self.outgoing_bytes = 0;
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
            self.outgoing_bytes -= bytes;
            self.outgoing.pop_front();
        }
        Ok(())
    }
}
impl Channel {
    fn flush_sends(&mut self, sender: &session::Sender, deadline: Instant) -> Result<(), Error> {
        if let Some(pending) = &mut self.pending {
            pending.flush(sender, deadline).map_err(Error::Peer)?;
        }
        Ok(())
    }
    // A live ACK is a cast. Wait for admission behind earlier sends, but
    // let the session own the physical write and its eventual disconnect.
    pub(in crate::channels) async fn post_reestablish_ack(
        &mut self,
        message: &codec::Message<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let Some(sender) = self.sender() else {
            return self.post(message, deadline);
        };
        if let Some(pending) = &mut self.pending {
            pending
                .flush_ready(sender.clone(), deadline)
                .await
                .map_err(Error::Peer)?;
        }
        match sender.post_when_ready(message, deadline).await {
            Ok(()) | Err(session::Error::Closed) => Ok(()),
            // post_when_ready waits out temporary contention. Retrying a
            // frame larger than the entire budget would stall the owner.
            Err(session::Error::Capacity) => Err(Error::Capacity),
            Err(error) => Err(Error::Peer(error)),
        }
    }
    pub(in crate::channels) fn post(
        &mut self,
        message: &codec::Message<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if let Some(sender) = self.sender() {
            self.flush_sends(&sender, deadline)?;
            return match sender.post(message, deadline) {
                Ok(()) | Err(session::Error::Closed) => Ok(()),
                Err(error) => Err(Error::Peer(error)),
            };
        }
        if let Some(pending) = &mut self.pending
            && pending.connecting.is_some()
        {
            if pending.outgoing.len() >= crate::channels::inbox::MAILBOX {
                return Err(Error::Capacity);
            }
            let bytes = message
                .encoded_len(codec::Limits::default())
                .map_err(Error::Codec)?;
            if bytes > crate::channels::inbox::BYTES.saturating_sub(pending.outgoing_bytes) {
                return Err(Error::Capacity);
            }
            let message =
                client::PeerMessage::new(message).map_err(|e| Error::Client(Box::new(e)))?;
            pending
                .outgoing
                .push_back((Outgoing::Message(message), bytes));
            pending.outgoing_bytes += bytes;
        }
        // An undefined session acknowledges the cast and retains no delivery.
        Ok(())
    }
    pub(in crate::channels) fn post_encoding_failure(
        &mut self,
        error: codec::Error,
        deadline: Instant,
    ) -> Result<(), Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if let Some(sender) = self.sender() {
            self.flush_sends(&sender, deadline)?;
            return match sender.post_encoding_failure(error, deadline) {
                Ok(()) | Err(session::Error::Closed) => Ok(()),
                Err(error) => Err(Error::Peer(error)),
            };
        }
        if let Some(pending) = &mut self.pending
            && pending.connecting.is_some()
        {
            let bytes = 256;
            if pending.outgoing.len() >= crate::channels::inbox::MAILBOX
                || bytes > crate::channels::inbox::BYTES.saturating_sub(pending.outgoing_bytes)
            {
                return Err(Error::Capacity);
            }
            pending
                .outgoing
                .push_back((Outgoing::EncodingFailure(error), bytes));
            pending.outgoing_bytes += bytes;
        }
        Ok(())
    }
    // Some is an actual transport receipt. None is an acknowledged cast to an
    // absent/dead session, or to the owned pending connector's bounded queue.
    pub(in crate::channels) fn try_send(
        &mut self,
        message: &codec::Message<'_>,
        deadline: Instant,
    ) -> Result<Option<session::Ticket>, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if let Some(sender) = self.sender() {
            self.flush_sends(&sender, deadline)?;
            return match sender.try_send(message, deadline) {
                Ok(ticket) => Ok(Some(ticket)),
                Err(session::Error::Closed) => Ok(None),
                Err(error) => Err(Error::Peer(error)),
            };
        }
        self.post(message, deadline)?;
        Ok(None)
    }
}
