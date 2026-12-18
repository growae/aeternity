use super::*;
use ae_channels::updates::flow::PeerKind;

pub(super) struct Inband {
    generation: session::Generation,
    raw: Arc<[u8]>,
    notice: ae_channels::inband::Notice,
}
pub(super) fn error_tag(kind: PeerKind) -> &'static str {
    match kind {
        PeerKind::Update => "update_error",
        PeerKind::Deposit => "deposit_error",
        PeerKind::Withdraw => "withdraw_error",
        PeerKind::Shutdown => "shutdown_error",
    }
}
impl Session {
    pub(super) fn log_peer(
        &mut self,
        direction: client::Direction,
        message: &codec::Message<'_>,
    ) -> Result<(), Error> {
        let logged = self
            .established
            .reports
            .prepare_peer(direction, message)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.established.reports.commit_history(logged);
        Ok(())
    }
    pub(in crate::channels) fn timeout_recovery(
        &mut self,
        code: u16,
        respond: bool,
        kind: PeerKind,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.stage_recovery(code, respond, kind, deadline)?;
        self.recovery.as_mut().unwrap().log_tag = Some("undefined");
        Ok(())
    }
    pub(in crate::channels) fn reject_signature(
        &mut self,
        tag: signing::Tag,
        code: u16,
        kind: PeerKind,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.phase() != Phase::AwaitingSignature || self.request().is_none_or(|r| r.tag != tag) {
            return Err(Error::Binding);
        }
        let logged = self
            .established
            .reports
            .prepare_signature_error(tag, code)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.stage_recovery(
            code,
            ae_channels::updates::flow::signing_error_respond(tag, code),
            kind,
            deadline,
        )?;
        self.established.reports.commit_history(logged);
        Ok(())
    }
    pub(in crate::channels) fn message(
        &mut self,
        from: Option<&[u8]>,
        to: &[u8],
        info: &[u8],
        forwarding: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        if info.len() > codec::MAX_INBAND_MESSAGE
            || from.is_some_and(|f| f.len() > 255)
            || to.len() > 255
        {
            return Err(Error::Capacity);
        }
        let from = from.unwrap_or(&self.me.0);
        ae_channels::inband::outgoing(&self.me.0, &self.other.0, from, to, forwarding)
            .map_err(Error::Inband)?;
        let message = codec::Message::Inband {
            channel_id: &self.channel,
            from,
            to,
            info,
        };
        let logged = self
            .established
            .reports
            .prepare_peer(client::Direction::Sent, &message)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.established.channel.post(&message, deadline)?;
        self.established.reports.commit_history(logged);
        Ok(())
    }
    pub(in crate::channels) async fn incoming_message(
        &mut self,
        frame: &session::Received,
        forwarding: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        if frame.generation()
            != self
                .established
                .channel
                .sender()
                .ok_or(Error::Peer(session::Error::Closed))?
                .generation()
        {
            return Err(Error::Binding);
        }
        let codec::Message::Inband {
            channel_id,
            from,
            to,
            info,
        } = frame.message().map_err(Error::Codec)?
        else {
            return Err(Error::Phase);
        };
        let notice = if let Some(pending) = &self.inband {
            if pending.generation != *frame.generation() || pending.raw.as_ref() != frame.bytes() {
                return Err(Error::AlreadyAccepted);
            }
            pending.notice
        } else {
            let Ok(notice) = ae_channels::inband::incoming(
                self.established.reports.connected(),
                &self.channel,
                channel_id,
                &self.me.0,
                &self.other.0,
                from,
                to,
                forwarding,
            ) else {
                return Ok(());
            };
            self.log_peer(
                client::Direction::Received,
                &frame.message().map_err(Error::Codec)?,
            )?;
            self.inband = Some(Inband {
                generation: frame.generation().clone(),
                raw: frame.bytes().into(),
                notice,
            });
            notice
        };
        self.established
            .reports
            .report(
                "message",
                client::Payload::Message {
                    from: Arc::from(from),
                    to: Arc::from(to),
                    info: Arc::from(info),
                },
                Some(notice.name().into()),
                deadline,
            )
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.inband = None;
        Ok(())
    }
}

// Prepare history before accepting the cast, and commit only after admission.
// Keep a signing reply and its outgoing peer message together across
// retries. A failed post must not leave a partial pair in the log.
pub(super) fn post_signed(
    established: &mut Established,
    tag: signing::Tag,
    signed: &Signed,
    message: &codec::Message<'_>,
    deadline: Instant,
) -> Result<(), Error> {
    let reports = &mut established.reports;
    let logged = reports
        .prepare_signature(tag, signed)
        .and_then(|previous| {
            reports.prepare_peer_after(Some(previous), client::Direction::Sent, message)
        })
        .map_err(|error| Error::Client(Box::new(error)))?;
    established.channel.post(message, deadline)?;
    reports.commit_history(logged);
    Ok(())
}

pub(super) fn post(
    established: &mut Established,
    message: &codec::Message<'_>,
    deadline: Instant,
) -> Result<(), Error> {
    let logged = established
        .reports
        .prepare_peer(client::Direction::Sent, message)
        .map_err(|error| Error::Client(Box::new(error)))?;
    established.channel.post(message, deadline)?;
    established.reports.commit_history(logged);
    Ok(())
}
