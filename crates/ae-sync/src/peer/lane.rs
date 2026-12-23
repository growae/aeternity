use super::*;
use ae_p2p::{
    message::{Details, Kind, Message, Peer},
    requests::PingAction,
};
use std::future::Future;

async fn bounded<T>(
    timeout: Duration,
    future: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| Error::Timeout)?
}
struct Scheduled {
    ping: Box<network::Ping>,
    lease: Option<crate::jobs::Lease>,
}
type Response = (Option<Scheduled>, Result<net::Reply, net::Error>);
type Admission = Result<Option<Scheduled>, Error>;
struct Session {
    ctx: Context,
    jobs: blocking::Pool,
    client: net::Client,
    token: capability_worker::Token,
    requests: Tasks<u16, Response>,
    admission: Tasks<(), Admission>,
}
pub(super) async fn run(
    ctx: Context,
    jobs: blocking::Pool,
    client: net::Client,
    mut input: mpsc::Receiver<Input>,
    token: capability_worker::Token,
) -> Result<(), Error> {
    let monitor = client.monitor();
    let mut session = Session {
        ctx,
        jobs,
        client,
        token,
        requests: Tasks::new(),
        admission: Tasks::new(),
    };
    tokio::select! {
        _ = monitor.wait() => Ok(()),
        result = async {
            loop {
                tokio::select! {
                    input = input.recv() => match input {
                        Some(input) => bounded(session.ctx.config.operation_timeout, session.input(input)).await?,
                        None => return Ok(()),
                    },
                    (_, admitted) = session.admission.next() => {
                        if let Some(scheduled) = admitted? {
                            let deadline = scheduled.ping.deadline;
                            // Grant origin was captured inside the ask future,
                            // before this awaited generation lookup/preparation.
                            tokio::time::timeout_at(deadline, bounded(
                                session.ctx.config.operation_timeout,
                                session.admitted(scheduled),
                            )).await.map_err(|_| Error::Timeout)??;
                        } else {
                            session.ctx.progress.send_modify(|s| s.ping_admission_refusals = s.ping_admission_refusals.saturating_add(1));
                        }
                    },
                    (version, (scheduled, result)) = session.requests.next() => {
                        bounded(session.ctx.config.operation_timeout, session.response(version, scheduled, result)).await?;
                    },
                }
            }
        } => result,
    }
}
impl Config {
    pub fn evaluate_ping(
        &self,
        local: &ping::Local,
        message: &Message,
        previous: Option<u16>,
        target: u64,
    ) -> Result<ping::Decision, Error> {
        ping::evaluate_with_pool_start(local, message, previous, target, self.ping, || {
            self.pool_start().read()
        })
    }
}

impl Session {
    async fn current(&mut self) -> Result<network::Connection, Error> {
        let mut connection = self
            .ctx
            .network
            .connection(self.client.clone())?
            .wait()
            .await?
            .ok_or(Error::Stale)?;
        if connection.admitted && !connection.closing {
            if self.client.is_closed() {
                return Err(Error::Stale);
            }
            if self.client.is_disconnecting() {
                connection.closing = true;
            }
        }
        Ok(connection)
    }
    async fn local(&mut self) -> Result<ping::Local, Error> {
        let connection = self.current().await?;
        let db = self.ctx.db.clone();
        let temporary = connection.kind == policy::Kind::Temporary;
        // Local ping reads the tip's bounded header record before looking up
        // the selected key's difficulty. Reserve space for both the read and reply.
        let weight = db
            .read_config()
            .header_read_weight()
            .map_err(|_| Error::Busy)?
            .checked_add(256)
            .ok_or(Error::Busy)?;
        self.jobs
            .submit_wait(weight, move |_| {
                snapshot::local(
                    &db.view().map_err(|e| Error::Storage(e.to_string()))?,
                    temporary,
                )
                .map_err(|e| Error::Storage(e.to_string()))
            })
            .await?
            .await?
    }
    async fn ping(
        &mut self,
        version: u16,
        response_to: Option<&Message>,
    ) -> Result<Message, Error> {
        let local = self.local().await?;
        let local_share = self
            .ctx
            .config
            .connection_policy
            .as_ref()
            .map_or_else(|| Ok(self.ctx.config.ping.share.into()), |s| s.share());
        if let Err(
            error @ (ae_p2p::connection_policy::Error::Unavailable
            | ae_p2p::connection_policy::Error::Expansion),
        ) = &local_share
        {
            return Err(Error::Policy(*error));
        }
        let share = match response_to {
            Some(m) => ping::Remote::from_message(m)?.share.clone(),
            None => local_share.map_err(Error::Policy)?,
        };
        let excluded = ping::exclusions(&self.client.peer().0, response_to)?
            .into_iter()
            .filter_map(|b| b.as_slice().try_into().ok().map(PeerPublicKey))
            .collect();
        // Oversized initial-v2 shares are not a protocol rejection. The wire
        // policy accepts them; this adapter may fail its bounded sampler budget.
        let maximum = share
            .to_u64()
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(Error::Busy)?;
        let peers = if maximum == 0 {
            vec![]
        } else {
            let percent = self
                .ctx
                .config
                .connection_policy
                .as_ref()
                .map_or(Ok(self.ctx.config.ping.connected_percent), |s| {
                    s.connected_percent()
                })
                .map_err(Error::Policy)?;
            match self
                .ctx
                .network
                .command(policy::Command::Sample {
                    maximum,
                    percent_connected: Some(percent),
                    exclude: excluded,
                })?
                .wait()
                .await?
            {
                policy::Outcome::Peers(peers) => peers
                    .into_iter()
                    .map(|p| Peer {
                        host: p.host,
                        port: u64::from(p.port).into(),
                        pubkey: p.id.0.to_vec(),
                    })
                    .collect(),
                _ => return Err(Error::Stale),
            }
        };
        let capabilities = if version == 2 {
            capability_worker::call(&self.ctx.capabilities, |c| c.wire()).await?
        } else {
            vec![]
        };
        Ok(ping::encode(
            &local,
            peers,
            &capabilities,
            ping::Encoding {
                version,
                minimum_version: self.client.minimum_ping_version(),
                port: self
                    .ctx
                    .config
                    .port_mapping
                    .as_ref()
                    .map_or(self.ctx.config.port, |source| {
                        source.advertised_port(self.ctx.config.port)
                    }),
                share,
                limits: self.ctx.config.messages,
            },
        )?)
    }
    async fn apply(
        &mut self,
        message: &Message,
        previous: Option<u16>,
    ) -> Result<Option<Result<(), ping::Rejection>>, Error> {
        let local = self.local().await?;
        let target = *self.ctx.target.borrow();
        let decision = self
            .ctx
            .config
            .evaluate_ping(&local, message, previous, target)?;
        for effect in decision.effects {
            let connection = self.current().await?;
            match effect {
                ping::Effect::Peers(peers) => {
                    // Native workers independently drop unusable addresses.
                    // Raw peer bytes remain represented by the protocol layer.
                    let peers = peers
                        .into_iter()
                        .filter_map(|p| {
                            Some(policy::Info {
                                id: PeerPublicKey(p.pubkey.as_slice().try_into().ok()?),
                                port: p.port.to_u64().ok()?.try_into().ok()?,
                                host: p.host,
                            })
                        })
                        .collect();
                    if self
                        .ctx
                        .network
                        .learn(self.client.clone(), peers)?
                        .wait()
                        .await?
                        == policy::Outcome::Stale
                    {
                        return Err(Error::Stale);
                    }
                }
                ping::Effect::Pool => {
                    if self
                        .ctx
                        .network
                        .synchronize(self.client.clone())?
                        .wait()
                        .await?
                        == policy::Outcome::Stale
                    {
                        return Err(Error::Stale);
                    }
                }
                ping::Effect::Status {
                    temporary,
                    genesis,
                    best,
                    difficulty,
                } => {
                    if let Some(binding) = &self.ctx.analytics {
                        let accepted = binding.current().and_then(|owner| {
                            owner
                                .log(
                                    crate::analytics::Announcement {
                                        peer: self.client.peer(),
                                        host: crate::analytics::Host::Binary(
                                            connection.host.clone(),
                                        ),
                                        port: u64::from(connection.port).into(),
                                        genesis: genesis.clone(),
                                        top: best.clone(),
                                        difficulty: difficulty.clone(),
                                        temporary,
                                    },
                                    Some(self.client.clone()),
                                )
                                .ok()
                        });
                        self.ctx.progress.send_modify(|s| {
                            if accepted.is_some() {
                                s.analytics_submitted = s.analytics_submitted.saturating_add(1)
                            } else {
                                s.analytics_rejected = s.analytics_rejected.saturating_add(1)
                            }
                        });
                        // Dropping this local acknowledgement never cancels or replays
                        // the accepted analytics update or its exact-driver probe.
                        drop(accepted);
                    }
                    let weight = genesis
                        .len()
                        .saturating_add(best.len())
                        .saturating_add(difficulty.as_bytes().len());
                    self.ctx.published.send(
                        EventKind::Status {
                            client: self.client.clone(),
                            temporary,
                            genesis,
                            best,
                            difficulty,
                        },
                        weight,
                    )?;
                }
                ping::Effect::Capabilities(caps) => {
                    let registered = if connection.admitted && !connection.closing {
                        capability_worker::call(&self.ctx.capabilities, |c| {
                            c.receive(self.client.clone(), self.token.clone(), &caps)
                        })
                        .await
                    } else {
                        Err(capability_worker::Error::Registry(
                            capabilities::Error::Stale,
                        ))
                    };
                    match registered {
                        Err(capability_worker::Error::Registry(capabilities::Error::Stale))
                            if connection.closing || self.client.is_disconnecting() => {}
                        other => other?,
                    }
                    // The original map has one key, chain_poi; last duplicate wins.
                    if let Some(chain_poi) = caps.into_iter().last() {
                        let weight = chain_poi
                            .height
                            .as_bytes()
                            .len()
                            .saturating_add(chain_poi.root_hash.len())
                            .saturating_add(chain_poi.genesis.len())
                            .saturating_add(chain_poi.top.len())
                            .saturating_add(chain_poi.poi.len());
                        self.ctx.published.send(
                            EventKind::Capabilities {
                                client: self.client.clone(),
                                chain_poi,
                            },
                            weight,
                        )?;
                    }
                }
                effect => {
                    let (intent, weight) = match effect {
                        ping::Effect::Generation(hash) => {
                            let n = hash.len();
                            (ChainIntent::Generation(hash), n)
                        }
                        ping::Effect::SyncDone => (ChainIntent::Done, 0),
                        ping::Effect::Sync { best, difficulty } => {
                            let n = best.len().saturating_add(difficulty.as_bytes().len());
                            (ChainIntent::Start { best, difficulty }, n)
                        }
                        _ => unreachable!(),
                    };
                    self.ctx.published.send(
                        EventKind::Chain {
                            client: self.client.clone(),
                            intent,
                        },
                        weight,
                    )?;
                }
            }
        }
        if decision.response.is_none() {
            return Err(Error::MalformedCapabilities);
        }
        Ok(decision.response)
    }
    async fn input(&mut self, input: Input) -> Result<(), Error> {
        match input {
            Input::QueuedPing(ping) => {
                if self.current().await?.token != ping.token {
                    return Err(Error::Stale);
                }
                if self
                    .ctx
                    .sync
                    .get()
                    .is_some_and(|peers| peers.contains(self.client.peer()))
                {
                    if !ping.suppressed().await && !self.client.is_disconnecting() {
                        return Err(Error::Stale);
                    }
                    return Ok(());
                }
                if self.admission.len() != 0 {
                    return Err(Error::Busy);
                }
                let queue = self.ctx.ping_queue.clone().ok_or(Error::Configuration)?;
                self.admission.insert((), async move {
                    match queue.ask().await {
                        Ok(lease) => {
                            // No await may move this origin after raw admission.
                            let ping = ping.start()?;
                            Ok(Some(Scheduled {
                                ping,
                                lease: Some(lease),
                            }))
                        }
                        Err(crate::jobs::Error::Rejected | crate::jobs::Error::Timeout) => {
                            if !ping.refuse() {
                                return Err(Error::Stale);
                            }
                            Ok(None)
                        }
                        Err(error) => Err(Error::Regulator(error)),
                    }
                });
            }
            Input::Ping(ping) => {
                if self.current().await?.token != ping.token {
                    return Err(Error::Stale);
                }
                if self
                    .ctx
                    .sync
                    .get()
                    .is_some_and(|peers| peers.contains(self.client.peer()))
                {
                    // aec_sync:schedule_ping logs success for every chain
                    // member, including retained suspect tasks, without wire
                    // traffic. Use the ordinary completion owner so its
                    // counter and next timer are each advanced exactly once.
                    if !ping.complete_and_wait(true).await && !self.client.is_disconnecting() {
                        return Err(Error::Stale);
                    }
                    return Ok(());
                }
                let version = self.client.ping_version();
                let message = self.ping(version, None).await?;
                let ticket = self.client.request(&message, None)?;
                self.ctx
                    .progress
                    .send_modify(|s| s.outgoing_pings = s.outgoing_pings.saturating_add(1));
                self.requests.insert(version, async move {
                    (Some(Scheduled { ping, lease: None }), ticket.await)
                });
            }
            Input::Message(received) => {
                let mut connection = self.current().await?;
                if received.message().kind() == Kind::Ping {
                    self.ctx
                        .progress
                        .send_modify(|s| s.incoming_pings = s.incoming_pings.saturating_add(1));
                    let observation = received.ping.ok_or(Error::Stale)?;
                    if !observation.busy {
                        match self
                            .ctx
                            .network
                            .first_ping(self.client.clone(), &received)?
                            .wait()
                            .await?
                        {
                            policy::Outcome::Accepted(_) => {
                                connection = self.current().await?;
                            }
                            policy::Outcome::Rejected(reason) => {
                                let response = Message::response_error(
                                    Kind::Ping,
                                    admission_reason(reason).to_vec(),
                                    self.ctx.config.messages,
                                )?;
                                self.client
                                    .finish_ping_and_stop(&received, &response)?
                                    .await?;
                                return Ok(());
                            }
                            _ => return Err(Error::Stale),
                        }
                    }
                    let response = if observation.busy {
                        Message::response_error(
                            Kind::Ping,
                            b"already_pinging".to_vec(),
                            self.ctx.config.messages,
                        )?
                    } else {
                        match self.apply(received.message(), observation.previous).await? {
                            Some(Ok(())) => Message::response_ok(
                                &self
                                    .ping(received.message().version(), Some(received.message()))
                                    .await?,
                                self.ctx.config.messages,
                            )?,
                            Some(Err(reason)) => {
                                self.ctx
                                    .progress
                                    .send_modify(|s| s.rejected = s.rejected.saturating_add(1));
                                Message::response_error(
                                    Kind::Ping,
                                    reason.reason().to_vec(),
                                    self.ctx.config.messages,
                                )?
                            }
                            None => unreachable!(),
                        }
                    };
                    if !observation.busy && connection.kind == policy::Kind::Temporary {
                        let (finished, close) =
                            self.client.finish_ping_before_close(&received, &response)?;
                        finished.await?;
                        self.ctx
                            .network
                            .ping_closing(self.client.clone(), close)?
                            .wait()
                            .await?;
                    } else {
                        self.client.finish_ping(&received, Some(&response))?.await?;
                    }
                    if !observation.busy && connection.kind != policy::Kind::Temporary {
                        self.ctx
                            .network
                            .ping_received(self.client.clone())?
                            .wait()
                            .await?;
                    }
                } else {
                    self.serve(received).await?;
                }
            }
        }
        Ok(())
    }
    async fn admitted(&mut self, scheduled: Scheduled) -> Result<(), Error> {
        if self.current().await?.token != scheduled.ping.token {
            return Err(Error::Stale);
        }
        // Membership was sampled once before asking, as native schedule_ping.
        let version = self.client.ping_version();
        let message = self.ping(version, None).await?;
        let ticket = self.client.request(&message, None)?;
        self.ctx
            .progress
            .send_modify(|s| s.outgoing_pings = s.outgoing_pings.saturating_add(1));
        self.requests
            .insert(version, async move { (Some(scheduled), ticket.await) });
        Ok(())
    }
    async fn response(
        &mut self,
        _version: u16,
        scheduled: Option<Scheduled>,
        result: Result<net::Reply, net::Error>,
    ) -> Result<(), Error> {
        let received = match result {
            Ok(net::Reply::Response(received)) => received,
            Ok(net::Reply::Sent) => return Err(Error::Stale),
            Err(error) => {
                if let Some(Scheduled { ping, lease }) = scheduled {
                    if lease.is_some() {
                        let _ = ping.complete_and_wait(false).await;
                    } else {
                        ping.complete(false);
                    }
                    drop(lease);
                }
                // A v2 timeout can fall back to v1 without closing the driver.
                if self.client.is_closed() {
                    return Err(error.into());
                }
                return Ok(());
            }
        };
        let observation = received.ping.ok_or(Error::Stale)?;
        let result = match received.message().details() {
            Details::Response {
                message: Some(Ok(ping)),
                ..
            } => self.apply(ping, observation.previous).await? == Some(Ok(())),
            Details::Response { message: None, .. } => false,
            _ => return Err(Error::Stale),
        };
        if let Some(Scheduled { ping, lease }) = scheduled {
            let completed = ping.complete_and_wait(result).await;
            // The raw callback ended. Automatic version probing is separate.
            drop(lease);
            if !completed && !self.client.is_disconnecting() {
                return Err(Error::Stale);
            }
        }
        if observation.action == PingAction::ProbeV2 {
            let message = self.ping(2, None).await?;
            let (finished, ticket) = self.client.finish_ping_with_probe(&received, &message)?;
            finished.await?;
            self.ctx
                .progress
                .send_modify(|s| s.probes = s.probes.saturating_add(1));
            self.requests.insert(2, async move { (None, ticket.await) });
        } else {
            self.client.finish_ping(&received, None)?.await?;
        }
        Ok(())
    }
    async fn serve(&mut self, received: net::Received) -> Result<(), Error> {
        if received.message().kind() == Kind::GetNodeInfo {
            let Some(metadata) = &self.ctx.config.node_info else {
                return Ok(());
            };
            let counts = self
                .ctx
                .network
                .pool_counts(self.client.clone())?
                .wait()
                .await?
                .ok_or(Error::Stale)?;
            let response = info::response(
                Some(metadata),
                self.ctx.network.network_id(),
                &(counts.verified as u64).into(),
                &(counts.unverified as u64).into(),
                self.ctx.config.messages,
            )?
            .ok_or(Error::Stale)?;
            self.current().await?;
            self.client.send(&response)?.await?;
            self.ctx
                .progress
                .send_modify(|s| s.served = s.served.saturating_add(1));
            return Ok(());
        }
        if !matches!(
            received.message().kind(),
            Kind::GetHeaderByHash
                | Kind::GetHeaderByHeight
                | Kind::GetBlockTransactions
                | Kind::GetSuccessors
                | Kind::GetGeneration
        ) {
            return self.ctx.published.send(
                EventKind::Unhandled {
                    client: self.client.clone(),
                    message: received,
                },
                self.ctx
                    .config
                    .messages
                    .work_bytes
                    .saturating_add(self.ctx.config.messages.body_bytes),
            );
        }
        let db = self.ctx.db.clone();
        let limits = self.ctx.config.messages;
        let weight = limits
            .body_bytes
            .checked_add(limits.work_bytes)
            .ok_or(Error::Busy)?;
        let amount = u32::try_from(weight).map_err(|_| Error::Busy)?;
        let permit = self
            .ctx
            .storage_bytes
            .clone()
            .acquire_many_owned(amount)
            .await
            .map_err(|_| Error::Closed)?;
        // Keep the original Received permit alive through the blocking job.
        let (_permit, response) = self
            .jobs
            .submit_wait(weight, move |_| {
                let stored = db.pool_view().map_err(|e| Error::Storage(e.to_string()))?;
                snapshot::serve(&stored, received.message(), limits)
                    .map(|response| (permit, response))
                    .map_err(|e| Error::Storage(e.to_string()))
            })
            .await?
            .await??;
        if let Some(response) = response {
            self.current().await?;
            self.client.send(&response)?.await?;
            self.ctx
                .progress
                .send_modify(|s| s.served = s.served.saturating_add(1));
        }
        Ok(())
    }
}

fn admission_reason(reason: policy::Rejection) -> &'static [u8] {
    match reason {
        policy::Rejection::Blocked => b"blocked",
        policy::Rejection::AlreadyConnected => b"already_connected",
        policy::Rejection::TrustedAddressChanged => b"trusted_address_changed",
        policy::Rejection::TrustedPending => b"trusted_pending",
        policy::Rejection::Capacity => b"capacity",
        policy::Rejection::Ignored => b"ignored",
        policy::Rejection::Invalid => b"invalid",
    }
}
