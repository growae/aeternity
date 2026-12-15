use super::*;

// A rejected call keeps the same registration, listener and admission owner.
// Acceptance transfers them with the first frame into the pending handshake.
pub enum AttachmentOutcome {
    Accepted(Box<AcceptedAttachment>),
    Rejected(Box<Responder>),
}
pub struct AcceptedAttachment {
    responder: Responder,
    transfer: routing::PendingAttachment,
    deadline: Instant,
}
impl AttachmentError {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::ResponderKeyMismatch => "responder_key_mismatch",
            Self::InitiatorKeyMismatch => "initiator_key_mismatch",
            Self::Unrecognized => "unrecognized_attach_info",
        }
    }
}
impl Responder {
    fn reject_attachment(
        self,
        request: routing::Request,
        reason: &'static str,
    ) -> AttachmentOutcome {
        // The local reason is more specific than the native routing reply.
        crate::diagnostics::observe(
            &self.config.diagnostics,
            "opening",
            "attachment_rejected",
            || serde_json::json!({"reason":reason}),
        );
        request.reject(routing::Rejection::InvalidAttach);
        AttachmentOutcome::Rejected(Box::new(self))
    }
    // Cancel-safe while waiting. Once returned, this request is an actor event:
    // its validation/reply must finish before another actor event is processed.
    pub async fn receive_attachment(&mut self) -> Result<routing::Request, Error> {
        tokio::select! {
            _=self.lease.closed()=>Err(Error::Closed),
            request=self.registration.receive()=>request.ok_or(Error::Closed),
        }
    }
    pub async fn attach_request<F, Fut>(
        self,
        request: routing::Request,
        account_exists: F,
    ) -> Result<AttachmentOutcome, Error>
    where
        F: FnMut([u8; 32]) -> Fut,
        Fut: Future<Output = Result<bool, Error>>,
    {
        let deadline = Instant::now() + self.config.connect_timeout;
        self.attach_until(request, account_exists, deadline).await
    }
    pub(super) async fn attach_until<F, Fut>(
        mut self,
        request: routing::Request,
        mut account_exists: F,
        deadline: Instant,
    ) -> Result<AttachmentOutcome, Error>
    where
        F: FnMut([u8; 32]) -> Fut,
        Fut: Future<Output = Result<bool, Error>>,
    {
        let attachment =
            match check_attachment(self.initiator, self.setup.terms.responder, request.query()) {
                Ok(attachment) => attachment,
                Err(e) => return Ok(self.reject_attachment(request, e.reason())),
            };
        if let Attachment::CheckAccount(initiator) = attachment {
            if !timeout_at(deadline, account_exists(initiator))
                .await
                .map_err(|_| Error::Timeout)??
            {
                return Ok(self.reject_attachment(request, "initiator_not_found"));
            }
            self.setup.terms.initiator = initiator;
        }
        // Wildcard state initialization is part of the native callback and
        // precedes its success reply. Transport delivery happens afterwards.
        if self.data.is_none() {
            self.data = Some(Negotiation::new(
                self.setup.clone(),
                noise::Role::Responder,
            )?);
        }
        let transfer = self.registration.accept(request).map_err(Error::Routing)?;
        Ok(AttachmentOutcome::Accepted(Box::new(AcceptedAttachment {
            responder: self,
            transfer,
            deadline,
        })))
    }
}
impl AcceptedAttachment {
    // The caller can select commands and event timers while the session owner
    // forwards the first message. Dropping this wait retires every guard.
    pub async fn receive(mut self) -> Result<Pending, Error> {
        let attached = timeout_at(self.deadline, self.transfer.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Routing)?;
        let owner = &mut self.responder;
        let data = owner
            .data
            .take()
            .expect("initialized before attachment reply");
        let connection_options = owner.connection_options.take().unwrap_or_else(|| {
            crate::options::Connection::for_socket(
                owner.lease.local_addr(),
                noise::Role::Responder,
                owner.lease.prologue(),
            )
        });
        Ok(Pending {
            first: Some(attached.first),
            checked: false,
            deadline: self.deadline,
            maximum: self.responder.config.postponed_messages,
            channel: Accepted {
                session: attached.session,
                data,
                postponed: VecDeque::new(),
                role: noise::Role::Responder,
                connection_options,
                _listener: Some(self.responder.lease),
                _admission: self.responder.owner,
            },
        })
    }
}
