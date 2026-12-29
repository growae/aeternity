use super::*;
use ae_channels::funding::exchange::{Exchange, SignTag};
use ae_types::AccountPublicKey;

impl Session {
    pub(in crate::channels) fn replace_unsigned_signing(
        &mut self,
        request: Arc<signing::Request>,
        genesis: [u8; 32],
        account: AccountPublicKey,
    ) -> Result<signing::Action, Error> {
        self.check_owner()?;
        let previous = self.signing.take();
        if let Err(error) =
            self.stage_signing(request, signing::Source::Unsigned, genesis, account, false)
        {
            self.signing = previous;
            return Err(error);
        }
        Ok(self.signing.as_ref().expect("staged signing").action)
    }
    pub(in crate::channels) fn finish_signing(
        &mut self,
        request: &Arc<signing::Request>,
    ) -> Result<(), Error> {
        self.check_owner()?;
        if !self
            .signing
            .as_ref()
            .is_some_and(|pending| Arc::ptr_eq(&pending.request, request))
        {
            return Err(Error::Binding);
        }
        self.signing = None;
        Ok(())
    }
    pub(in crate::channels) fn abort_signing(&mut self) {
        self.signing = None;
    }
    pub fn signing_request(&self) -> Option<&Arc<signing::Request>> {
        self.signing.as_ref().map(|pending| &pending.request)
    }
    // A solo close can interrupt either side of an adjustment, shutdown
    // or update. Replace its request only when the validated peer shutdown
    // can actually be staged. An ordinary delivery retry keeps its slot.
    fn replaces_interrupted_signing(
        &self,
        tag: signing::Tag,
        source: signing::Source,
        genesis: [u8; 32],
        account: AccountPublicKey,
    ) -> bool {
        self.reported_closing == Some(true)
            && tag == signing::Tag::ShutdownAck
            && source == signing::Source::Signed
            && self.signing.as_ref().is_some_and(|old| {
                old.interrupted_by_close
                    && old.genesis == genesis
                    && old.account == account
                    && matches!(
                        old.request.tag,
                        signing::Tag::Update
                            | signing::Tag::UpdateAck
                            | signing::Tag::Deposit
                            | signing::Tag::DepositCreated
                            | signing::Tag::Withdraw
                            | signing::Tag::WithdrawCreated
                            | signing::Tag::Shutdown
                            | signing::Tag::ShutdownAck
                    )
            })
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn request_signature(
        &mut self,
        parent: &crate::runtime::Handle,
        genesis: [u8; 32],
        account: AccountPublicKey,
        request: Arc<signing::Request>,
        source: signing::Source,
        mode: signing::Mode,
        deadline: Instant,
    ) -> Result<signing::Action, Error> {
        self.check_owner()?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if let Some(pending) = &self.signing
            && !self.replaces_interrupted_signing(request.tag, source, genesis, account)
        {
            if pending.request != request
                || pending.source != source
                || pending.genesis != genesis
                || pending.account != account
            {
                return Err(Error::Pending);
            }
        } else {
            if source == signing::Source::Unsigned && !self.connected {
                return Err(Error::Signing(signing::Error::ClientDisconnected));
            }
            let present = if self.connected {
                false
            } else {
                parent
                    .channel_signature_present(genesis, account, request.signed().clone(), deadline)
                    .await
                    .map_err(Error::Presence)?
            };
            self.stage_signing(request, source, genesis, account, present)?;
        }
        let action = self.signing.as_ref().expect("prepared signing").action;
        if mode == signing::Mode::Send {
            self.deliver_signature_request(deadline).await?;
        }
        Ok(action)
    }
    pub(super) fn stage_signing(
        &mut self,
        request: Arc<signing::Request>,
        source: signing::Source,
        genesis: [u8; 32],
        account: AccountPublicKey,
        present: bool,
    ) -> Result<(), Error> {
        self.check_owner()?;
        if self.signing.is_some()
            && !self.replaces_interrupted_signing(request.tag, source, genesis, account)
        {
            return Err(Error::Pending);
        }
        let action = signing::decide(source, self.connected, self.connected, || Ok(present))
            .map_err(Error::Signing)?;
        let envelope = Arc::new(Report::signing(
            request.tag.name().into(),
            Payload::Sign(request.clone()),
            self.channel,
        ));
        let weight = request.weight() + envelope.tag.len() + 256;
        if weight > MESSAGE {
            return Err(Error::Capacity);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let logged = Logged {
            entry: Entry {
                operation: "req".into(),
                tag: "sign".into(),
                timestamp: (
                    now.as_secs() / 1_000_000,
                    (now.as_secs() % 1_000_000) as u32,
                    now.subsec_micros(),
                ),
                value: Arc::new(HistoryValue::Report(envelope.clone())),
            },
            bytes: weight,
        };
        let mut next = self.log.clone();
        next.add_new(logged);
        if Self::reserves_signing_history(request.tag) {
            Self::reserve_space_in(&mut next, 0)?;
        } else if next.iter().map(|entry| entry.bytes).sum::<usize>() > BYTES {
            return Err(Error::Capacity);
        }
        self.signing = Some(Signing {
            request,
            source,
            genesis,
            account,
            action,
            sender: self.connected.then(|| self.sender.clone()),
            envelope,
            dispatched: false,
            interrupted_by_close: false,
        });
        self.log = next;
        Ok(())
    }
    // Prepare/log first; the caller can enqueue its API reply before invoking
    // this retained send stage. Cancellation preserves this exact recipient.
    pub async fn deliver_signature_request(&mut self, deadline: Instant) -> Result<bool, Error> {
        self.check_owner()?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let pending = self.signing.as_ref().ok_or(Error::Pending)?;
        if pending.dispatched {
            return Ok(false);
        }
        let Some(sender) = pending.sender.clone() else {
            self.signing.as_mut().unwrap().dispatched = true;
            return Ok(false);
        };
        let weight = pending.request.weight() + pending.envelope.tag.len() + 256;
        let bytes = timeout_at(
            deadline,
            self.bytes.clone().acquire_many_owned(weight as u32),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Closed)?;
        let reserved = timeout_at(deadline, sender.reserve_owned())
            .await
            .map_err(|_| Error::Timeout)?;
        self.check_owner()?;
        let pending = self.signing.as_mut().expect("retained signing stage");
        let sent = match reserved {
            Ok(slot) => {
                slot.send(Received {
                    message: pending.envelope.clone(),
                    _bytes: bytes,
                });
                true
            }
            // Sending to a terminated native pid is a completed send attempt;
            // do not redirect it or infer an automatic signature response.
            Err(_) => false,
        };
        pending.dispatched = true;
        Ok(sent)
    }
    pub async fn request_funding_signature(
        &mut self,
        parent: &crate::runtime::Handle,
        exchange: &Exchange,
        mode: signing::Mode,
        deadline: Instant,
    ) -> Result<signing::Action, Error> {
        let (tag, pending) = exchange.sign_request().ok_or(Error::Binding)?;
        let (tag, source) = match tag {
            SignTag::Create => (signing::Tag::Create, signing::Source::Unsigned),
            SignTag::FundingCreated => (signing::Tag::FundingCreated, signing::Source::Signed),
        };
        let opening = exchange.opening();
        let terms = opening.negotiation().parameters();
        let account = match opening.role() {
            ae_channels::noise::Role::Initiator => terms.initiator,
            ae_channels::noise::Role::Responder => terms.responder,
        };
        let request = signing::Request::new(
            tag,
            pending.signed(),
            pending.updates(),
            *pending.block_hash(),
        )
        .map_err(Error::Signing)?;
        self.request_signature(
            parent,
            *opening.negotiation().chain_hash(),
            AccountPublicKey(account),
            request,
            source,
            mode,
            deadline,
        )
        .await
    }
    pub async fn accept_funding_signature(
        &mut self,
        parent: &crate::runtime::Handle,
        exchange: &mut Exchange,
        tag: SignTag,
        signed: ae_execution::channels::state::Signed,
        limits: super::super::authentication::Limits,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check_owner()?;
        let request = &self.signing.as_ref().ok_or(Error::Binding)?.request;
        let (expected, pending) = exchange.sign_request().ok_or(Error::Binding)?;
        let expected_tag = match expected {
            SignTag::Create => signing::Tag::Create,
            SignTag::FundingCreated => signing::Tag::FundingCreated,
        };
        if tag != expected
            || request.tag != expected_tag
            || request.signed().as_ref() != pending.signed()
            || request.updates() != pending.updates()
            || request.block_hash() != pending.block_hash()
        {
            return Err(Error::Binding);
        }
        let prepared = parent
            .prepare_channel_signature(exchange, tag, signed, limits, deadline)
            .await
            .map_err(|e| Error::Signature(Box::new(e)))?;
        let logged = if let Some(message) = prepared.message() {
            let logged = self.prepare_signature(expected_tag, prepared.signed())?;
            Some(self.prepare_peer_after(Some(logged), Direction::Sent, &message)?)
        } else {
            // The responder logs its accepted signature only after the funding
            // watcher is installed, immediately before sending funding_signed.
            None
        };
        prepared.commit(deadline).map_err(|e| {
            Error::Signature(Box::new(
                ae_channels::funding::exchange::AsyncError::Protocol(e),
            ))
        })?;
        if let Some(logged) = logged {
            self.commit_history(logged);
        }
        self.signing = None;
        Ok(())
    }
}
