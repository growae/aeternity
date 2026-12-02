// aesc_fsm log_msg: peer traffic and events are distinct from client reports.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use ae_channels::codec;
mod query;
pub use query::{Query, QueryError, Snapshot};
mod json;
pub use json::FormatError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Sent,
    Received,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    // Native close({error, Reason}, Data), before the error report/send.
    CloseError(String),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerMessage {
    raw: Arc<[u8]>,
}
impl PeerMessage {
    pub fn encoded(&self) -> &[u8] {
        &self.raw
    }
    pub fn message(&self) -> Result<codec::Message<'_>, codec::Error> {
        codec::decode(&self.raw, codec::Limits::default())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryValue {
    Report(Arc<Report<Payload>>),
    Peer(PeerMessage),
    Event(Event),
}
impl HistoryValue {
    pub fn as_report(&self) -> Option<&Arc<Report<Payload>>> {
        match self {
            Self::Report(report) => Some(report),
            _ => None,
        }
    }
}
pub(in crate::channels) struct Prepared(Window<Logged>);

impl Session {
    pub(in crate::channels) fn prepare_peer(
        &self,
        direction: Direction,
        message: &codec::Message<'_>,
    ) -> Result<Prepared, Error> {
        self.check_owner()?;
        // Own canonical bytes, never a Received frame with Noise byte credits.
        // History has its own bound and cannot stall peer intake by retention.
        let raw = message
            .encode(codec::Limits {
                message_bytes: MESSAGE - 256,
                ..Default::default()
            })
            .map_err(Error::Codec)?;
        let weight = raw.len() + 256;
        self.prepare_history(
            match direction {
                Direction::Sent => "snd",
                Direction::Received => "rcv",
            },
            message.name(),
            HistoryValue::Peer(PeerMessage { raw: raw.into() }),
            weight,
        )
    }
    pub(in crate::channels) fn log_close_error(&mut self, reason: &str) -> Result<(), Error> {
        self.check_owner()?;
        if reason.len() > MESSAGE - 256 {
            return Err(Error::Capacity);
        }
        let prepared = self.prepare_history(
            "evt",
            "close",
            HistoryValue::Event(Event::CloseError(reason.into())),
            reason.len() + 256,
        )?;
        self.commit_history(prepared);
        Ok(())
    }
    fn prepare_history(
        &self,
        operation: &str,
        tag: &str,
        value: HistoryValue,
        bytes: usize,
    ) -> Result<Prepared, Error> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let logged = Logged {
            entry: Entry {
                operation: operation.into(),
                tag: tag.into(),
                timestamp: (
                    now.as_secs() / 1_000_000,
                    (now.as_secs() % 1_000_000) as u32,
                    now.subsec_micros(),
                ),
                value: Arc::new(value),
            },
            bytes,
        };
        let mut next = self.log.clone();
        next.add_new(logged);
        if next.iter().map(|entry| entry.bytes).sum::<usize>() > BYTES {
            return Err(Error::Capacity);
        }
        Ok(Prepared(next))
    }
    // Commit immediately after synchronous send acceptance, before awaiting its
    // ticket. Failed reservation and cancelled waits cannot add a second entry.
    pub(in crate::channels) fn commit_history(&mut self, prepared: Prepared) {
        self.log = prepared.0;
    }
}

#[cfg(test)]
mod tests;
