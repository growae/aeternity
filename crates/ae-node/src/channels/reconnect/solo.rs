use super::*;
use crate::channels::{
    live, unilateral,
    update_service::{CommandError, Kind, Reply},
};
use ae_channels::unilateral::Kind as SoloKind;
use ae_types::AccountPublicKey;
impl Session {
    pub(super) async fn unilateral(&mut self, deadline: Instant) -> Result<(), Error> {
        let Kind::Unilateral {
            kind,
            options,
            block,
        } = &self.command.as_ref().unwrap().kind
        else {
            unreachable!()
        };
        let kind = *kind;
        let mut options = options.clone();
        let block = block.clone();
        let result = self.prepare_solo(kind, &mut options, block, deadline).await;
        self.command.take().unwrap().answer(
            result
                .map(Reply::Prepared)
                .map_err(|e| CommandError::Round(Box::new(e))),
        );
        if self.prepared_live.is_some() {
            self.stage = Stage::Failed;
            return Err(Error::Binding);
        }
        Ok(())
    }
    async fn prepare_solo(
        &mut self,
        kind: SoloKind,
        options: &mut ae_channels::unilateral::RawOptions,
        block: crate::channels::updates::Block,
        deadline: Instant,
    ) -> Result<update_session::Prepared, update_session::Error> {
        use update_session::Error as E;
        ae_channels::unilateral::flow::command(kind, false).map_err(E::UnilateralState)?;
        let recovered = self.recovered.as_mut().unwrap();
        let me = match self.role {
            Role::Initiator => recovered.channel.initiator,
            Role::Responder => recovered.channel.responder,
        };
        let history = (kind == SoloKind::SnapshotSolo)
            .then(|| recovered.restored.reports.prepare_snapshot_solo())
            .transpose()
            .map_err(|e| E::Client(Box::new(e)))?;
        if options.ttl.is_none() {
            options.ttl = Some(
                self.config
                    .updates
                    .onchain_ttl
                    .clone()
                    .unwrap_or_else(|| (&self.config.updates.mutual_ttl).into()),
            );
        }
        let request = self
            .parent
            .prepare_channel_unilateral_raw(
                self.binding.chain,
                unilateral::Input {
                    kind,
                    channel: self.binding.channel,
                    account: me,
                    participants: [recovered.channel.initiator, recovered.channel.responder],
                    state: recovered.restored.state.clone(),
                    options: options.clone(),
                    block,
                },
                Default::default(),
                deadline,
            )
            .await;
        if (request.is_ok()
            || matches!(
                &request,
                Err(unilateral::Error::Prepare(
                    ae_channels::unilateral::Error::NotOffchain
                        | ae_channels::unilateral::Error::AlreadyOnchain
                ))
            ))
            && let Some(history) = history
        {
            recovered.restored.reports.commit_history(history);
        }
        let request = request.map_err(|e| E::Unilateral(Box::new(e)))?;
        let negotiation = opening::Negotiation::restored(
            self.binding,
            opening::Parameters {
                initiator: recovered.channel.initiator.0,
                responder: recovered.channel.responder.0,
                channel_reserve: recovered.channel.channel_reserve.clone(),
                lock_period: recovered.restored.options.lock_period.clone(),
            },
            opening::Preference {
                value: recovered.restored.options.minimum_depth.clone(),
                strategy: None,
            }
            .normalize(Role::Responder),
            recovered.restored.state.clone(),
        )
        .map_err(|e| E::Funding(Box::new(funding::Error::Opening(Box::new(e)))))?;
        let mut outgoing = VecDeque::new();
        let mut outgoing_bytes = 0usize;
        for message in &self.pending_messages {
            let frame = message.frame(&self.binding.channel);
            let bytes = frame
                .encoded_len(codec::Limits::default())
                .map_err(E::Codec)?;
            if bytes > crate::channels::inbox::BYTES.saturating_sub(outgoing_bytes) {
                return Err(E::Capacity);
            }
            outgoing.push_back((
                super::super::live::Outgoing::Message(
                    client::PeerMessage::new(&frame).map_err(|e| E::Client(Box::new(e)))?,
                ),
                bytes,
            ));
            outgoing_bytes += bytes;
        }
        let action = recovered
            .restored
            .reports
            .replace_unsigned_signing(request.clone(), self.binding.chain, AccountPublicKey(me.0))
            .map_err(|e| E::Client(Box::new(e)))?;
        let recovered = self.recovered.take().unwrap();
        let listener = match self.peer.take() {
            Some(Peer::Accept(listener)) => Some(listener),
            None => None,
            _ => unreachable!("connect was started before client callbacks"),
        };
        let connected = self.role == Role::Initiator && self.stage == Stage::Receive;
        let channel = live::Channel {
            parent: self.parent.clone(),
            importer: self.importer.clone(),
            id: self.binding.channel,
            negotiation,
            role: self.role,
            transport: self.transport.take(),
            cache: recovered.restored.owner,
            cached_base: Some(recovered.cached_base),
            watcher: None,
            pending_chain: None,
            depth_state: Default::default(),
            frames: self.frame.take().into_iter().collect(),
            early_frames: VecDeque::new(),
            timeouts: recovered.restored.options.timeouts,
            pending: Some(live::Pending {
                connecting: self.connecting.take(),
                listener,
                attaching: None,
                outgoing,
                outgoing_bytes,
                noise_notice: false,
                first: None,
                read_peer: true,
                role: self.role,
            }),
        };
        self.pending_messages.clear();
        self.prepared_live = Some(Established {
            channel,
            reports: recovered.restored.reports,
            inbox: recovered.restored.inbox,
            continuation: None,
            client_may_disconnect: false,
        });
        let mut live = Established::updates_retained(
            &mut self.prepared_live,
            &self.parent,
            self.config.updates.clone(),
        )?;
        live.prepeer_connected(connected);
        let prepared = live.stage_prepared_solo(request, action);
        self.live = Some(live);
        self.stage = Stage::Done;
        Ok(prepared)
    }
}
