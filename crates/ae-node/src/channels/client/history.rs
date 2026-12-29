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
    CloseAtom(String),
    CloseTimeout(String),
    // The local pool rejected a co-signed adjustment. Native history
    // records the error atom, separate from any recovery message.
    AdjustmentRejected(ae_channels::adjustment::Kind),
    PoolRejected(&'static str),
    PeerDisconnected,
    ClientDisconnected(ClientId),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerMessage {
    logical: Arc<codec::OwnedMessage>,
}
impl PeerMessage {
    pub(in crate::channels) fn new(message: &codec::Message<'_>) -> Result<Self, Error> {
        let logical = codec::OwnedMessage::capture(
            message,
            codec::Limits {
                message_bytes: MESSAGE - 256,
                ..Default::default()
            },
            MESSAGE,
        )
        .map_err(Error::Codec)?;
        Ok(Self {
            logical: Arc::new(logical),
        })
    }
    pub fn encoded(&self) -> Result<Vec<u8>, codec::Error> {
        self.logical.message().encode(codec::Limits::default())
    }
    pub fn message(&self) -> Result<codec::Message<'_>, codec::Error> {
        Ok(self.logical.message())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryValue {
    NoiseConnected,
    SnapshotSolo,
    ChannelClosed {
        fields: Box<ae_chain::channel::report::ClosedFields>,
        closed_at: Option<Box<ae_chain::channel::report::ClosedAt>>,
        transaction: Arc<[u8]>,
    },
    // Keep the watcher's channel object and
    // signed transaction as their canonical bytes, independent of the tip.
    ChannelChanged {
        channel_id: [u8; 32],
        channel: Arc<[u8]>,
        block: ae_types::Hash256,
        transaction_hash: ae_types::Hash256,
        transaction: Arc<[u8]>,
    },
    // The unlock block and the last channel transaction can be on
    // different blocks. Version and lock fields follow from the channel.
    ChannelUnlocked {
        channel_id: [u8; 32],
        channel: Arc<[u8]>,
        block: ae_types::Hash256,
        changed: bool,
        latest: Option<(ae_types::Hash256, Arc<[u8]>)>,
    },
    DroppedDepth {
        channel_id: [u8; 32],
        transaction: Option<ae_types::Hash256>,
        tag: String,
    },
    ClientReconnect(Reattachment),
    Signature {
        tag: signing::Tag,
        transaction: Arc<[u8]>,
    },
    SignatureError {
        tag: signing::Tag,
        code: u16,
    },
    AbortError {
        channel: [u8; 32],
        round: num_bigint::BigInt,
        code: signing::abort::Code,
    },
    Report(Arc<Report<Payload>>),
    Peer(PeerMessage),
    UnboundMessage {
        from: Arc<[u8]>,
        to: Arc<[u8]>,
        info: Arc<[u8]>,
    },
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
    pub(in crate::channels) fn history_checkpoint(&self) -> Prepared {
        Prepared(self.log.clone())
    }
    pub(in crate::channels) fn prepare_abort_error(
        &self,
        tag: &str,
        channel: [u8; 32],
        round: num_bigint::BigInt,
        code: signing::abort::Code,
    ) -> Result<Prepared, Error> {
        let bytes = 320 + round.to_signed_bytes_be().len() + code.bytes();
        if bytes > MESSAGE {
            return Err(Error::Capacity);
        }
        self.prepare_reserved_entry(
            "snd",
            tag,
            HistoryValue::AbortError {
                channel,
                round,
                code,
            },
            bytes,
        )
    }
    // A late cast is diagnostic only. Evict stale history as needed so
    // discarding it cannot terminate an open channel or interrupt a watch.
    fn log_dropped(&mut self, tag: &str, value: HistoryValue, bytes: usize) -> Result<(), Error> {
        let prepared = self.prepare_reserved_entry("drop", tag, value, bytes)?;
        self.commit_history(prepared);
        Ok(())
    }
    pub(in crate::channels) fn log_dropped_noise_connected(&mut self) -> Result<(), Error> {
        self.log_dropped("unknown", HistoryValue::NoiseConnected, 256)
    }
    pub(in crate::channels) fn prepare_snapshot_solo(&self) -> Result<Prepared, Error> {
        self.check_owner()?;
        self.prepare_reserved_entry("rcv", "snapshot_solo", HistoryValue::SnapshotSolo, 256)
    }
    pub(in crate::channels) fn prepare_unbound_message(
        &self,
        from: Arc<[u8]>,
        to: Arc<[u8]>,
        info: Arc<[u8]>,
    ) -> Result<Prepared, Error> {
        self.check_owner()?;
        let weight = from.len() + to.len() + info.len() + 256;
        self.prepare_reserved_entry(
            "snd",
            "inband_msg",
            HistoryValue::UnboundMessage { from, to, info },
            weight,
        )
    }
    pub(super) fn prepare_reattachment(&self, request: Reattachment) -> Result<Prepared, Error> {
        // Reconnect records the request before deciding whether to attach.
        // Reserve its row separately from the optional fsm_up report so
        // cancelled delivery never commits a report or its eviction.
        self.prepare_reserved_entry(
            "rcv",
            "unknown",
            HistoryValue::ClientReconnect(request),
            512,
        )
    }
    pub(super) fn prepare_reattachment_report(
        &self,
        report: Arc<Report<Payload>>,
        weight: usize,
    ) -> Result<Prepared, Error> {
        self.prepare_reserved_entry("rpt", "info", HistoryValue::Report(report), weight)
    }

    pub(in crate::channels) fn log_dropped_peer(
        &mut self,
        message: &codec::Message<'_>,
    ) -> Result<(), Error> {
        let peer = PeerMessage::new(message)?;
        let weight = peer.logical.retained_bytes();
        self.log_dropped(message.name(), HistoryValue::Peer(peer), weight)
    }
    pub(in crate::channels) fn prepare_peer(
        &self,
        direction: Direction,
        message: &codec::Message<'_>,
    ) -> Result<Prepared, Error> {
        self.check_owner()?;
        // Own logical fields, never a Received frame with Noise byte credits.
        // History has its own bound and cannot stall peer intake by retention.
        // Reserve the peer entry and the report that follows the return to
        // open together. Keep eviction local until the transition succeeds.
        let (tag, bytes) = match (direction, message) {
            (_, codec::Message::UpdateAck(ack)) => ("update", ack.data.len()),
            (
                Direction::Received,
                codec::Message::UpdateError(error)
                | codec::Message::DepositError(error)
                | codec::Message::WithdrawError(error),
            ) => ("conflict", Payload::conflict_bytes(&error.round)),
            _ => return self.prepare_peer_after(None, direction, message),
        };
        let report = if self.policy.flags.enabled(tag) {
            256 + tag.len() + bytes
        } else {
            0
        };
        let peer = PeerMessage::new(message)?;
        let mut next = self.history_checkpoint();
        Self::reserve_space_in(&mut next.0, peer.logical.retained_bytes() + report)?;
        self.peer_entry(Some(next), direction, message.name(), peer)
    }
    pub(in crate::channels) fn prepare_peer_after(
        &self,
        previous: Option<Prepared>,
        direction: Direction,
        message: &codec::Message<'_>,
    ) -> Result<Prepared, Error> {
        let peer = PeerMessage::new(message)?;
        // An outgoing update follows its local signature in the same
        // candidate window. Publish neither if posting the update fails.
        // A received shutdown_error can precede or follow its conflict
        // notice. Reserve its own row at the point the callback records it.
        // A validated co-signed response precedes pool submission.
        // Reserve its row here and the eventual report only once the
        // pool outcome is known.
        // Admit received adjustment and mutual close messages immediately.
        // Stage outgoing offers and replies with the local signature so a
        // failed post discards both rows and their evictions.
        // Reestablishment may follow a full log of discarded messages.
        // Stage each frame independently of the optional info report.
        // Early in-band traffic can fill the log before opening or funding
        // completes. Stage these frames with the same commit as their send.
        let previous = if matches!(
            message,
            codec::Message::ChannelOpen(_)
                | codec::Message::ChannelAccept(_)
                | codec::Message::FundingCreated(_)
                | codec::Message::FundingSigned(_)
                | codec::Message::Update(_)
                | codec::Message::ChannelReestablish(_)
                | codec::Message::ChannelReestablishAck(_)
                | codec::Message::Inband { .. }
                | codec::Message::FundingLocked { .. }
                | codec::Message::DepositLocked(_)
                | codec::Message::WithdrawLocked(_)
                | codec::Message::DepositCreated(_)
                | codec::Message::WithdrawCreated(_)
                | codec::Message::DepositSigned(_)
                | codec::Message::WithdrawSigned(_)
                | codec::Message::Shutdown(_)
                | codec::Message::ShutdownAck(_)
        ) || matches!(
            (direction, message),
            (Direction::Received, codec::Message::ShutdownError(_))
        ) {
            let mut next = previous.unwrap_or_else(|| self.history_checkpoint());
            Self::reserve_space_in(&mut next.0, peer.logical.retained_bytes())?;
            Some(next)
        } else {
            previous
        };
        self.peer_entry(previous, direction, message.name(), peer)
    }
    // Stage any eviction needed by terminal leave traffic in a candidate
    // window so a failed peer send keeps the original log.
    pub(in crate::channels) fn prepare_leave_peer(
        &self,
        direction: Direction,
        message: &codec::Message<'_>,
    ) -> Result<Prepared, Error> {
        self.check_owner()?;
        let peer = PeerMessage::new(message)?;
        let mut next = self.history_checkpoint();
        Self::reserve_space_in(&mut next.0, peer.logical.retained_bytes())?;
        self.peer_entry(Some(next), direction, message.name(), peer)
    }
    fn peer_entry(
        &self,
        previous: Option<Prepared>,
        direction: Direction,
        name: &str,
        peer: PeerMessage,
    ) -> Result<Prepared, Error> {
        let weight = peer.logical.retained_bytes();
        self.prepare_history_after(
            previous,
            match direction {
                Direction::Sent => "snd",
                Direction::Received => "rcv",
            },
            name,
            HistoryValue::Peer(peer),
            weight,
        )
    }
    pub(super) fn reserves_signing_history(tag: signing::Tag) -> bool {
        matches!(
            tag,
            signing::Tag::Create
                | signing::Tag::FundingCreated
                | signing::Tag::Update
                | signing::Tag::UpdateAck
                | signing::Tag::Deposit
                | signing::Tag::Withdraw
                | signing::Tag::DepositCreated
                | signing::Tag::WithdrawCreated
                | signing::Tag::Shutdown
                | signing::Tag::ShutdownAck
                | signing::Tag::CloseSolo
                | signing::Tag::SnapshotSolo
                | signing::Tag::ForceProgress
                | signing::Tag::Slash
                | signing::Tag::Settle
        )
    }
    pub(in crate::channels) fn prepare_signature(
        &self,
        tag: signing::Tag,
        signed: &ae_execution::channels::state::Signed,
    ) -> Result<Prepared, Error> {
        signing::transaction_weight(signed).map_err(|_| Error::Capacity)?;
        let raw = signed.encode();
        let weight = raw.len() + 256;
        // Stage eviction until the callback commits its reply. For example,
        // slash records the signature only when the pool accepts it.
        let previous = if Self::reserves_signing_history(tag) {
            let mut next = self.history_checkpoint();
            Self::reserve_space_in(&mut next.0, weight)?;
            Some(next)
        } else {
            None
        };
        self.prepare_history_after(
            previous,
            "rcv",
            "signed",
            HistoryValue::Signature {
                tag,
                transaction: raw.into(),
            },
            weight,
        )
    }
    pub(in crate::channels) fn log_dropped_signature(
        &mut self,
        history_tag: &str,
        tag: signing::Tag,
        signed: &ae_execution::channels::state::Signed,
    ) -> Result<(), Error> {
        signing::transaction_weight(signed).map_err(|_| Error::Capacity)?;
        let raw = signed.encode();
        let weight = raw.len() + 256;
        self.log_dropped(
            history_tag,
            HistoryValue::Signature {
                tag,
                transaction: raw.into(),
            },
            weight,
        )
    }
    pub(in crate::channels) fn log_dropped_signature_error(
        &mut self,
        history_tag: &str,
        tag: signing::Tag,
        code: u16,
    ) -> Result<(), Error> {
        self.log_dropped(history_tag, HistoryValue::SignatureError { tag, code }, 256)
    }
    // Stage eviction with the new row so failed sends and rollbacks cannot
    // evict diagnostics from the live window.
    fn prepare_reserved_entry(
        &self,
        operation: &str,
        tag: &str,
        value: HistoryValue,
        bytes: usize,
    ) -> Result<Prepared, Error> {
        let mut next = self.history_checkpoint();
        Self::reserve_space_in(&mut next.0, bytes)?;
        self.prepare_history_after(Some(next), operation, tag, value, bytes)
    }
    pub(in crate::channels) fn prepare_signature_error(
        &self,
        tag: signing::Tag,
        code: u16,
    ) -> Result<Prepared, Error> {
        self.prepare_reserved_entry(
            "rcv",
            "unknown",
            HistoryValue::SignatureError { tag, code },
            256,
        )
    }
    // A rejected submission must reach fallback and conflict delivery
    // even at the history cap. Stage evictions with the local error atom
    // until the owner has successfully staged recovery.
    pub(in crate::channels) fn prepare_pool_rejection(
        &self,
        tag: &'static str,
    ) -> Result<Prepared, Error> {
        // A local pool rejection is a bare atom. A peer rejection with
        // the same tag carries a channel, round and error code instead.
        self.prepare_reserved_entry(
            "rcv",
            tag,
            HistoryValue::Event(Event::PoolRejected(tag)),
            256,
        )
    }
    pub(in crate::channels) fn prepare_adjustment_rejection(
        &self,
        kind: ae_channels::adjustment::Kind,
    ) -> Result<Prepared, Error> {
        let tag = match kind {
            ae_channels::adjustment::Kind::Deposit => "deposit_error",
            ae_channels::adjustment::Kind::Withdraw => "withdraw_error",
        };
        self.prepare_reserved_entry(
            "rcv",
            tag,
            HistoryValue::Event(Event::AdjustmentRejected(kind)),
            256,
        )
    }
    pub(in crate::channels) fn prepare_recovery(
        &self,
        tag: &'static str,
        message: &codec::Message<'_>,
    ) -> Result<Prepared, Error> {
        let peer = PeerMessage::new(message)?;
        let weight = peer.logical.retained_bytes();
        self.prepare_reserved_entry("snd", tag, HistoryValue::Peer(peer), weight)
    }

    pub(in crate::channels) fn log_channel_closed(
        &mut self,
        report: &ae_chain::channel::report::Closed<()>,
    ) -> Result<(), Error> {
        self.check_owner()?;
        // The minimum-depth watch is already installed. Reserve the matching
        // on-chain report with the receipt, including its projected type.
        let payload = onchain_payload(&report.transaction, "channel_closed")?;
        let delivery = if self.policy.flags.enabled("on_chain_tx") {
            256 + "on_chain_tx".len() + payload.bytes()
        } else {
            0
        };
        let Payload::OnChain { transaction, .. } = payload else {
            unreachable!()
        };
        let bytes = transaction.len()
            + 512
            + report.fields.height.as_bytes().len()
            + report
                .closed_at
                .as_ref()
                .map_or(0, |at| at.height.as_bytes().len());
        if bytes > MESSAGE {
            return Err(Error::Capacity);
        }
        let mut next = self.history_checkpoint();
        Self::reserve_space_in(&mut next.0, bytes + delivery)?;
        let prepared = self.prepare_history_after(
            Some(next),
            "rcv",
            "channel_closed",
            HistoryValue::ChannelClosed {
                fields: Box::new(report.fields.clone()),
                closed_at: report.closed_at.clone().map(Box::new),
                transaction,
            },
            bytes,
        )?;
        self.commit_history(prepared);
        Ok(())
    }

    // During closure an unmatched depth cast stays in the raw log.
    // The public history formatter omits drop entries.
    pub(in crate::channels) fn log_dropped_depth(
        &mut self,
        channel_id: [u8; 32],
        transaction: Option<ae_types::Hash256>,
        tag: String,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let bytes = 320 + tag.len();
        if bytes > MESSAGE {
            return Ok(());
        }
        self.reserve_log_space(bytes)?;
        let row = self.prepare_history(
            "drop",
            "minimum_depth_achieved",
            HistoryValue::DroppedDepth {
                channel_id,
                transaction,
                tag,
            },
            bytes,
        )?;
        self.commit_history(row);
        Ok(())
    }

    fn reserve_log_space(&mut self, reserve: usize) -> Result<(), Error> {
        Self::reserve_space_in(&mut self.log, reserve)
    }
    pub(super) fn reserve_space_in(log: &mut Window<Logged>, reserve: usize) -> Result<(), Error> {
        let mut bytes = log.iter().map(|row| row.bytes).sum::<usize>();
        while bytes + reserve > BYTES {
            bytes -= log.pop_oldest().ok_or(Error::Capacity)?.bytes;
        }
        Ok(())
    }

    // History includes the info row. An enabled debug report can also
    // keep that row in the mailbox while delivering the final snapshot.
    fn close_delivery_bytes(&self, info: usize, exit: &str) -> usize {
        let died = if self.policy.flags.enabled("info") {
            256 + "info".len() + 64 + exit.len()
        } else {
            0
        };
        let snapshot = if self.policy.flags.enabled("debug") {
            256 + "debug".len() + 64 + if self.connected() { info } else { 0 }
        } else {
            0
        };
        died + snapshot
    }

    // report_leave precedes cache persistence and close(leave). The signed
    // report may still occupy the mailbox when terminate sends its snapshot.
    pub(in crate::channels) fn reserve_leave_close(
        &mut self,
        payload: &Payload,
        notice: Option<&str>,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let report = if self.policy.flags.enabled("leave") {
            256 + "leave".len() + payload.bytes() + notice.map_or(0, str::len)
        } else {
            0
        };
        let event = 256 + "leave".len();
        self.reserve_log_space(report + event + self.close_delivery_bytes(report, "normal"))
    }

    // Native close({error, Reason}, D) records the event before reporting
    // or sending to the peer. Reserve all terminal rows before that first
    // write so a full diagnostic log cannot interrupt the close sequence.
    pub(in crate::channels) fn begin_close_error(
        &mut self,
        reason: &'static str,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let error = if self.policy.flags.enabled("error") {
            256 + "error".len() + reason.len()
        } else {
            0
        };
        let event = 256 + reason.len();
        self.reserve_log_space(event + error + self.close_delivery_bytes(error, reason))?;
        self.log_close_error(reason)
    }

    // Step zero, before awaiting the client report. Reserve space for the
    // first write even if the previous history already fills its byte cap.
    pub(in crate::channels) fn begin_closed_stop(
        &mut self,
        stop: ae_channels::lifecycle::Stop,
    ) -> Result<(), Error> {
        use ae_channels::lifecycle::Stop;
        self.check_owner()?;
        let reason = stop.report();
        let info = if self.policy.flags.enabled("info") {
            256 + "info".len() + reason.len()
        } else {
            0
        };
        match stop {
            // The rollback's remaining rows follow successful reporting.
            Stop::ZombieChannel => self.reserve_log_space(info),
            Stop::ClosedConfirmed => {
                let event = 256 + reason.len();
                let delivery = self.close_delivery_bytes(info, "normal");
                self.reserve_log_space(event + info + delivery)?;
                self.log_close_atom(reason)
            }
            Stop::UnexpectedTransaction => self.begin_close_error(reason),
            _ => unreachable!("only terminal watch outcomes"),
        }
    }

    pub(in crate::channels) fn log_channel_unlocked(
        &mut self,
        unlocked: &ae_chain::channel::report::Unlocked,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let (value, bytes) = Self::watcher_unlock(unlocked)?;
        // The watcher completes this request once. A full history would
        // otherwise hand off the same unlock before submitting settlement.
        let mut next = self.history_checkpoint();
        Self::reserve_space_in(&mut next.0, bytes)?;
        let row =
            self.prepare_history_after(Some(next), "rcv", "channel_unlocked", value, bytes)?;
        self.commit_history(row);
        Ok(())
    }

    pub(in crate::channels) fn log_dropped_unlock(
        &mut self,
        unlocked: &ae_chain::channel::report::Unlocked,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let (value, bytes) = match Self::watcher_unlock(unlocked) {
            // A discarded callback must not interrupt the active close watch.
            Err(Error::Capacity) => return Ok(()),
            result => result?,
        };
        self.reserve_log_space(bytes)?;
        let row = self.prepare_history("drop", "channel_unlocked", value, bytes)?;
        self.commit_history(row);
        Ok(())
    }

    fn watcher_unlock(
        unlocked: &ae_chain::channel::report::Unlocked,
    ) -> Result<(HistoryValue, usize), Error> {
        let status = &unlocked.status;
        if status.channel.state_hash.len() > MESSAGE {
            return Err(Error::Capacity);
        }
        let channel = status.channel.serialize().map_err(|_| Error::Binding)?;
        let mut bytes = 512 + channel.len();
        let latest = if let Some(latest) = &status.latest {
            let Payload::Signed(transaction) = signed_payload(&latest.transaction)? else {
                unreachable!()
            };
            bytes += transaction.len();
            Some((latest.block, transaction))
        } else {
            None
        };
        if bytes > MESSAGE {
            return Err(Error::Capacity);
        }
        let value = HistoryValue::ChannelUnlocked {
            channel_id: unlocked.channel_id,
            channel: channel.into(),
            block: unlocked.block,
            changed: status.changed,
            latest,
        };
        Ok((value, bytes))
    }

    fn watcher_change(
        change: &ae_chain::channel::report::Change,
    ) -> Result<(HistoryValue, usize), Error> {
        let Payload::Signed(transaction) = signed_payload(&change.latest.transaction)? else {
            unreachable!()
        };
        if change.channel.state_hash.len() > MESSAGE {
            return Err(Error::Capacity);
        }
        let channel = change.channel.serialize().map_err(|_| Error::Binding)?;
        let bytes = 512 + transaction.len() + channel.len();
        if bytes > MESSAGE {
            return Err(Error::Capacity);
        }
        Ok((
            HistoryValue::ChannelChanged {
                channel_id: change.channel_id,
                channel: channel.into(),
                block: change.latest.block,
                transaction_hash: change.transaction_hash(),
                transaction,
            },
            bytes,
        ))
    }

    pub(in crate::channels) fn log_channel_change(
        &mut self,
        change: &ae_chain::channel::report::Change,
    ) -> Result<(), Error> {
        self.log_change(change, 0)
    }

    pub(in crate::channels) fn log_reported_change(
        &mut self,
        change: &ae_chain::channel::report::Change,
        signed: &SignedTransaction<Transaction>,
        info: &str,
        entry: Option<&str>,
    ) -> Result<(), Error> {
        // can_slash reports our latest off-chain state, not the stale close
        // in the receipt. Only the first transition adds a closing report.
        let mut delivery = 0;
        if self.policy.flags.enabled("on_chain_tx") {
            delivery = 256 + "on_chain_tx".len() + onchain_payload(signed, info)?.bytes();
            if delivery > MESSAGE {
                return Err(Error::Capacity);
            }
        }
        if let Some(entry) = entry.filter(|_| self.policy.flags.enabled("info")) {
            delivery += 256 + "info".len() + entry.len();
        }
        self.log_change(change, delivery)
    }

    fn log_change(
        &mut self,
        change: &ae_chain::channel::report::Change,
        delivery: usize,
    ) -> Result<(), Error> {
        use ae_chain::channel::report::ChangeKind;
        self.check_owner()?;
        let (value, bytes) = Self::watcher_change(change)?;
        let tag = match change.kind {
            ChangeKind::Changed => "channel_changed",
            ChangeKind::Closing => "channel_closing",
        };
        let mut next = self.history_checkpoint();
        // A postponed force-progress callback and a muted report still
        // record the change before advancing the recovery marker.
        Self::reserve_space_in(&mut next.0, bytes + delivery)?;
        let row = self.prepare_history_after(Some(next), "rcv", tag, value, bytes)?;
        self.commit_history(row);
        Ok(())
    }

    pub(in crate::channels) fn log_zombie_channel(
        &mut self,
        change: &ae_chain::channel::report::Change,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let reason = "zombie_channel";
        // The info report is already in history and may still be in the
        // mailbox. Even an oversized watcher row must not prevent the exit.
        let received = Self::watcher_change(change).ok();
        let event = 256 + reason.len();
        let info = if self.policy.flags.enabled("info") {
            256 + "info".len() + reason.len()
        } else {
            0
        };
        let delivery = self.close_delivery_bytes(info, reason);
        self.reserve_log_space(received.as_ref().map_or(0, |row| row.1) + event + delivery)?;
        if let Some((value, bytes)) = received {
            let row = self.prepare_history("rcv", "channel_changed", value, bytes)?;
            self.commit_history(row);
        }
        self.log_close_atom(reason)
    }

    pub(in crate::channels) fn log_protocol_error(&mut self) -> Result<(), Error> {
        self.check_owner()?;
        let reason = "protocol_error";
        self.reserve_log_space(256 + reason.len() + self.close_delivery_bytes(0, reason))?;
        self.log_close_atom(reason)
    }

    // An expired close timer is terminal. The local byte cap must not turn it
    // into a client failure. Keep the newest rows and reserve space for the
    // close event, optional info/timeout, died and the final debug snapshot.
    pub(in crate::channels) fn log_closed_timeout(
        &mut self,
        state: Option<&str>,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let event = 256 + state.unwrap_or("timeout").len();
        let notice = if state.is_some() && self.policy.flags.enabled("info") {
            256 + "info".len() + "timeout".len()
        } else {
            0
        };
        let reason = if state.is_some() { "normal" } else { "timeout" };
        self.reserve_log_space(event + notice + self.close_delivery_bytes(notice, reason))?;
        match state {
            Some(name) => self.log_close_timeout(name),
            None => self.log_close_atom("timeout"),
        }
    }

    pub(in crate::channels) fn log_close_atom(&mut self, reason: &str) -> Result<(), Error> {
        // A funding rejection or misplaced signature may close directly,
        // after early in-band messages have filled the history. Keep the
        // close row even when the owner did not reserve a report sequence.
        let prepared = self.prepare_reserved_entry(
            "evt",
            "close",
            HistoryValue::Event(Event::CloseAtom(reason.into())),
            reason.len() + 256,
        )?;
        self.commit_history(prepared);
        Ok(())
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
    pub(in crate::channels) fn log_close_timeout(&mut self, state: &str) -> Result<(), Error> {
        let prepared = self.prepare_history(
            "evt",
            "close",
            HistoryValue::Event(Event::CloseTimeout(state.into())),
            state.len() + 256,
        )?;
        self.commit_history(prepared);
        Ok(())
    }
    // aesc_fsm:handle_info records the monitored client DOWN before either
    // clearing the client or calling close(client_disconnected, ...). The
    // local identity stands in for the monitor's PID, never a peer message.
    pub(in crate::channels) fn observe_client_down(&mut self, may_disconnect: bool) {
        // A funding handoff can deliver an already detached session. Check
        // logical ownership, since the receiver itself has usually closed.
        if !self.connected {
            return;
        }
        // A monitor event cannot be retried. Stage the whole transition
        // before replacing any older rows, including a terminal close.
        if let Ok(log) = self.prepare_client_down(may_disconnect) {
            self.commit_history(log);
        }
        if may_disconnect {
            self.disconnect();
        }
    }
    fn prepare_client_down(&self, may_disconnect: bool) -> Result<Prepared, Error> {
        self.check_owner()?;
        let mut next = self.history_checkpoint();
        let close = if may_disconnect { 0 } else { 320 };
        Self::reserve_space_in(&mut next.0, 256 + close)?;
        let down = self.prepare_history_after(
            Some(next),
            "disconnect",
            "error",
            HistoryValue::Event(Event::ClientDisconnected(self.client_id)),
            256,
        )?;
        if may_disconnect {
            Ok(down)
        } else {
            self.prepare_history_after(
                Some(down),
                "evt",
                "close",
                HistoryValue::Event(Event::CloseAtom("client_disconnected".into())),
                close,
            )
        }
    }
    pub(in crate::channels) fn observe_peer_down(
        &mut self,
        action: ae_channels::lifecycle::Disconnect,
    ) {
        // Peer loss is irreversible even if ownership has already expired.
        let _ = self.log_peer_down(action);
    }
    fn log_peer_down(&mut self, action: ae_channels::lifecycle::Disconnect) -> Result<(), Error> {
        use ae_channels::lifecycle::Disconnect;
        self.check_owner()?;
        // aesc_fsm logs the cast before choosing the callback. A retained
        // responder needs space for the notice that precedes reestablishment.
        // A terminating owner instead records close and sends died and debug.
        let extra = match action {
            Disconnect::Stop => 320 + self.close_delivery_bytes(0, "disconnect"),
            Disconnect::Reestablish if self.policy.flags.enabled("info") => {
                256 + "info".len() + "peer_disconnected".len()
            }
            _ => 0,
        };
        let mut next = self.history_checkpoint();
        Self::reserve_space_in(&mut next.0, 256 + extra)?;
        let down = self.prepare_history_after(
            Some(next),
            "rcv",
            "disconnect",
            HistoryValue::Event(Event::PeerDisconnected),
            256,
        )?;
        let log = if action == Disconnect::Stop {
            self.prepare_history_after(
                Some(down),
                "evt",
                "close",
                HistoryValue::Event(Event::CloseAtom("disconnect".into())),
                320,
            )?
        } else {
            down
        };
        self.commit_history(log);
        Ok(())
    }
    pub(in crate::channels) fn log_opening_stop(
        &mut self,
        state: ae_channels::opening::events::State,
        reason: ae_channels::opening::events::Stop,
    ) -> Result<(), Error> {
        use ae_channels::opening::events::Stop;
        match reason {
            Stop::Timeout => self.log_closed_timeout(Some(state.name())),
            Stop::Protocol => self.log_protocol_error(),
            Stop::ClientDisconnected => {
                self.observe_client_down(false);
                Ok(())
            }
            Stop::PeerDisconnected => self.log_peer_down(ae_channels::lifecycle::Disconnect::Stop),
        }
    }
    fn prepare_history(
        &self,
        operation: &str,
        tag: &str,
        value: HistoryValue,
        bytes: usize,
    ) -> Result<Prepared, Error> {
        self.prepare_history_after(None, operation, tag, value, bytes)
    }
    fn prepare_history_after(
        &self,
        previous: Option<Prepared>,
        operation: &str,
        tag: &str,
        value: HistoryValue,
        bytes: usize,
    ) -> Result<Prepared, Error> {
        self.check_owner()?;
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
        let mut next = previous.map_or_else(|| self.log.clone(), |p| p.0);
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
