use super::*;
use ae_channels::{routing, timers};

enum Wake {
    Input(Input),
    Attach(Result<routing::Request, opening::Error>),
    Connected(Result<(Transport, Option<Received>), opening::Error>),
    Frame(Result<Received, opening::Error>),
    Timeout,
    Down,
}
impl Session {
    pub(super) fn initial_state(&self) -> &'static str {
        if self.role == Role::Initiator {
            "awaiting_connect"
        } else {
            "awaiting_reestablish"
        }
    }
    pub(super) fn arm_waiting(&mut self) -> Result<(), Error> {
        let action = self
            .recovered
            .as_ref()
            .unwrap()
            .restored
            .options
            .timeouts
            .action(self.waiting_state())
            .map_err(Error::Timer)?;
        self.clock.arm(action).map_err(Error::Timer)
    }
    async fn wake(&mut self) -> Result<Wake, Error> {
        let name = self.waiting_state();
        let restored = &mut self.recovered.as_mut().unwrap().restored;
        let result = if let Some(input) = restored.inbox.events.replay(name) {
            Wake::Input(input)
        } else if self.clock.zero().is_some() {
            Wake::Timeout
        } else {
            let monitor = restored.reports.monitor();
            let id = restored.reports.client_id();
            let control = restored.inbox.control.as_mut().unwrap();
            let attached = id.is_some() && !control.orders_down(id);
            let peer = &mut self.peer;
            let connecting = &mut self.connecting;
            let transport = &mut self.transport;
            let stage = self.stage;
            let incoming = async {
                if stage == Stage::Receive {
                    Wake::Frame(transport.as_mut().unwrap().receive_event().await)
                } else if let Some(connecting) = connecting {
                    Wake::Connected(connecting.await)
                } else if let Some(Peer::Accept(listener)) = peer {
                    Wake::Attach(listener.receive_attachment().await)
                } else {
                    Wake::Connected(Err(opening::Error::Closed))
                }
            };
            tokio::select! {
                input=control.receive(id)=>match input.ok_or(Error::Stopped)?{
                    Input::Down=>Wake::Down,
                    input=>Wake::Input(input),
                },
                _=monitor.closed(),if attached=>Wake::Down,
                _=self.clock.wait()=>Wake::Timeout,
                result=incoming=>result,
            }
        };
        if matches!(&result, Wake::Down) {
            restored.reports.observe_client_down(false);
        }
        // Native event timers are cancelled on arrival, including commands
        // whose callback is subsequently interrupted by local backpressure.
        self.clock.on_event();
        Ok(result)
    }
    async fn event_timeout(&mut self) -> Result<(), Error> {
        let restored = &self.recovered.as_ref().unwrap().restored;
        if self.role == Role::Responder && restored.options.report.keep_running == Some(true) {
            self.arm_waiting()?;
            tokio::task::yield_now().await;
        } else {
            self.timeout_state = Some(self.waiting_state());
            self.stage = Stage::TimeoutReport;
        }
        Ok(())
    }
    pub(super) async fn timeout_report(&mut self, deadline: Instant) -> Result<(), Error> {
        let state = self.timeout_state.expect("owned timeout");
        let reports = &mut self.recovered.as_mut().unwrap().restored.reports;
        if !self.timeout_logged {
            reports
                .log_closed_timeout(Some(state))
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.timeout_logged = true;
        }
        reports
            .report(
                "info",
                client::Payload::Info("timeout".into()),
                None,
                deadline,
            )
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        Err(Error::EventTimeout(state))
    }
    async fn input(&mut self, input: Input, deadline: Instant) -> Result<(), Error> {
        let name = self.waiting_state();
        self.client_input(name, input, deadline).await?;
        if self.frame.is_none() && self.stage != Stage::Done {
            self.arm_waiting()?;
        }
        Ok(())
    }
    pub(super) async fn connect(&mut self, limit: RunLimit) -> Result<(), Error> {
        let deadline = limit.deadline();
        if matches!(self.peer, Some(Peer::ConnectConfigured(_))) {
            let Peer::ConnectConfigured(mut connect) = self.peer.take().unwrap() else {
                unreachable!()
            };
            connect.transport = connect
                .transport
                .with_socket_cleanup(self.parent.information.channel_services.socket_cleanup());
            self.connecting = Some(Box::pin(async move {
                use num_traits::ToPrimitive;
                let port = connect.port.to_u16().ok_or(opening::Error::Protocol)?;
                connect
                    .transport
                    .connect_to(
                        (connect.host.as_str(), port),
                        connect.options,
                        connect.budget,
                        deadline,
                    )
                    .await
                    .map(|peer| (peer, None))
            }));
        }
        if matches!(self.peer, Some(Peer::Connect { .. })) {
            let Peer::Connect {
                address,
                admission,
                budget,
                mut config,
            } = self.peer.take().unwrap()
            else {
                unreachable!()
            };
            config.socket_cleanup = Some(self.parent.information.channel_services.socket_cleanup());
            let binding = self.binding;
            self.connecting = Some(Box::pin(async move {
                transport::connect(address, binding, &admission, budget, config, deadline)
                    .await
                    .map(|peer| (peer, None))
            }));
        }
        let event = self.wake().await?;
        let deadline = limit.deadline();
        match event {
            Wake::Input(input) => self.input(input, deadline).await?,
            Wake::Timeout => self.event_timeout().await?,
            Wake::Down => return Err(Error::ClientDisconnected),
            Wake::Attach(request) => {
                let request = request.map_err(Error::Opening)?;
                let Peer::Accept(listener) = self.peer.take().unwrap() else {
                    unreachable!()
                };
                match listener
                    .attach_request(request, deadline)
                    .map_err(Error::Opening)?
                {
                    transport::AttachmentOutcome::Rejected(listener) => {
                        self.peer = Some(Peer::Accept(*listener))
                    }
                    transport::AttachmentOutcome::Accepted(attachment) => {
                        self.connecting = Some(Box::pin(async move {
                            attachment
                                .receive()
                                .await
                                .map(|(peer, first)| (peer, Some(first)))
                        }));
                    }
                }
                self.arm_waiting()?;
            }
            Wake::Connected(result) => {
                self.connecting = None;
                let (peer, first) = result.map_err(|e| {
                    self.stage = Stage::Failed;
                    Error::Opening(e)
                })?;
                self.transport = Some(peer);
                self.frame = first;
                self.stage = if self.role == Role::Initiator {
                    Stage::Send
                } else {
                    Stage::Receive
                };
            }
            Wake::Frame(_) => return Err(Error::Binding),
        }
        Ok(())
    }
    pub(super) async fn receive_event(&mut self, limit: RunLimit) -> Result<(), Error> {
        let event = self.wake().await?;
        let deadline = limit.deadline();
        match event {
            Wake::Input(input) => self.input(input, deadline).await,
            Wake::Timeout => self.event_timeout().await,
            Wake::Down => Err(Error::ClientDisconnected),
            Wake::Frame(frame) => {
                self.frame = Some(frame.map_err(Error::Opening)?);
                Ok(())
            }
            _ => Err(Error::Binding),
        }
    }
    pub(super) fn fatal_reason(error: &Error) -> Option<client::ExitReason> {
        use client::ExitReason;
        Some(match error {
            Error::Live(error) => match error.as_ref() {
                // check_shutdown_msg/2 matches the outer channel in its
                // function head, before validation or logging the message.
                update_session::Error::Mutual(e)
                    if matches!(e.as_ref(), super::super::mutual::Error::OuterChannel) =>
                {
                    ExitReason::Exception("function_clause".into())
                }
                update_session::Error::AdjustmentException(reason) => reason.clone(),
                update_session::Error::AdjustmentOuter | update_session::Error::AdjustmentFatal => {
                    ExitReason::Atom("protocol_error".into())
                }
                _ => return None,
            },
            Error::EventTimeout(_) => ExitReason::Atom("normal".into()),
            Error::ClientDisconnected => ExitReason::Atom("client_disconnected".into()),
            Error::Registry(super::super::registry::Error::Duplicate) => {
                ExitReason::Exception("badarg".into())
            }
            Error::Timer(timers::Error::InvalidValue) => {
                ExitReason::Exception("function_clause".into())
            }
            Error::Timer(timers::Error::Negative) => {
                ExitReason::Exception("bad_action_from_state_function".into())
            }
            Error::Timer(_) => ExitReason::Local("timer_configuration".into()),
            _ => return None,
        })
    }
}
