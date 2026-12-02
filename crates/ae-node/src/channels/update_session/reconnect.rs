// aesc_fsm retained responder attach and reestablish callbacks, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use crate::channels::reestablish;
use ae_channels::opening::reconnect::{Binding, Transport};
use std::{future::Future, pin::Pin};

#[derive(Clone, Copy)]
enum Stage {
    Retire,
    Validate,
    Report,
    Ack,
    Enter,
    Publish,
    Cache,
    Complete,
    ErrorLog,
    ErrorReport,
    ErrorSend,
    Failed,
}
type Retire = Pin<Box<dyn Future<Output = ()> + Send>>;
type Sending = Pin<Box<dyn Future<Output = Result<(), session::Error>> + Send>>;
pub(super) struct Pending {
    stage: Stage,
    first: Option<session::Received>,
    retire: Option<Retire>,
    sending: Option<Sending>,
    closing: bool,
    failure: Option<&'static str>,
    base: Arc<State>,
    state: Arc<State>,
}
impl Session {
    // The listener has routed the first encrypted frame. Attaching only binds
    // that transport; the retained work validates the signed state afterwards,
    // following the native attach reply / reestablish message ordering.
    pub(in crate::channels) fn attach_responder(
        &mut self,
        transport: Transport,
        first: session::Received,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        if self.role() != Role::Responder
            || !matches!(self.phase(), Phase::Open | Phase::Closing)
            || (self.phase() == Phase::Open && !self.peer_disconnected)
        {
            return Err(Error::Phase);
        }
        if transport.role() != Role::Responder
            || transport.binding()
                != (Binding {
                    chain: self.genesis,
                    channel: self.channel,
                })
            || first.generation() != transport.sender().generation()
        {
            return Err(Error::Binding);
        }
        let codec::Message::ChannelReestablish(message) = first.message().map_err(Error::Codec)?
        else {
            return Err(Error::Binding);
        };
        if message.channel_id != self.channel || message.chain_hash != self.genesis {
            return Err(Error::Binding);
        }
        let base = self
            .established
            .funding
            .cached_base
            .clone()
            .ok_or(Error::Binding)?;
        let state = self.state();
        let closing = self.phase() == Phase::Closing;
        let old = self
            .established
            .funding
            .exchange_mut()
            .replace_open_transport(transport)
            .map_err(|_| Error::Binding)?;
        self.established.postponed.clear();
        self.peer_disconnected = false;
        self.reconnect = Some(Pending {
            stage: Stage::Retire,
            first: Some(first),
            retire: Some(Box::pin(old.shutdown())),
            sending: None,
            closing,
            failure: None,
            base,
            state,
        });
        Ok(())
    }
    pub(in crate::channels) async fn resume_reconnect(
        &mut self,
        deadline: Instant,
    ) -> Result<(), Error> {
        loop {
            self.check(deadline)?;
            let stage = self.reconnect.as_ref().ok_or(Error::Phase)?.stage;
            match stage {
                Stage::Retire => {
                    tokio::time::timeout_at(
                        deadline,
                        self.reconnect.as_mut().unwrap().retire.as_mut().unwrap(),
                    )
                    .await
                    .map_err(|_| Error::Timeout)?;
                    let p = self.reconnect.as_mut().unwrap();
                    p.retire = None;
                    p.stage = Stage::Validate;
                }
                Stage::Validate => {
                    let p = self.reconnect.as_ref().unwrap();
                    let codec::Message::ChannelReestablish(message) =
                        p.first.as_ref().unwrap().message().map_err(Error::Codec)?
                    else {
                        return Err(Error::Binding);
                    };
                    let result = self
                        .parent
                        .check_channel_reestablish(
                            self.genesis,
                            reestablish::Input {
                                mode: reestablish::Mode::Incoming,
                                chain: self.genesis,
                                channel: self.channel,
                                transaction: message.tx.into(),
                                state: p.state.clone(),
                            },
                            self.config.execution,
                            deadline,
                        )
                        .await;
                    match result {
                        Ok(checked) => {
                            if checked.channel.initiator != self.other
                                || checked.channel.responder != self.me
                            {
                                return Err(Error::Binding);
                            }
                            let logged = self
                                .established
                                .reports
                                .prepare_peer(
                                    client::Direction::Received,
                                    &self
                                        .reconnect
                                        .as_ref()
                                        .unwrap()
                                        .first
                                        .as_ref()
                                        .unwrap()
                                        .message()
                                        .map_err(Error::Codec)?,
                                )
                                .map_err(|e| Error::Client(Box::new(e)))?;
                            self.established.reports.commit_history(logged);
                            let p = self.reconnect.as_mut().unwrap();
                            p.first = None;
                            p.stage = Stage::Report;
                        }
                        Err(reestablish::Error::Native(reason)) => {
                            let p = self.reconnect.as_mut().unwrap();
                            p.failure = Some(reason);
                            p.first = None;
                            p.stage = Stage::ErrorLog;
                        }
                        Err(error) => return Err(Error::Reestablish(Box::new(error))),
                    }
                }
                Stage::Report => {
                    self.established
                        .reports
                        .report(
                            "info",
                            client::Payload::Info("channel_reestablished".into()),
                            None,
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.reconnect.as_mut().unwrap().stage = Stage::Ack;
                }
                Stage::Ack => {
                    if self.reconnect.as_ref().unwrap().sending.is_none() {
                        let raw = self
                            .reconnect
                            .as_ref()
                            .unwrap()
                            .state
                            .latest_signed()
                            .map_err(|_| Error::Binding)?
                            .1
                            .encode();
                        let message = codec::Message::ChannelReestablishAck(codec::Reestablish {
                            chain_hash: &self.genesis,
                            channel_id: &self.channel,
                            tx: &raw,
                        });
                        let logged = self
                            .established
                            .reports
                            .prepare_peer(client::Direction::Sent, &message)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        let ticket = self
                            .established
                            .funding
                            .exchange()
                            .opening()
                            .sender()
                            .try_send(&message, deadline)
                            .map_err(Error::Peer)?;
                        self.established.reports.commit_history(logged);
                        self.reconnect.as_mut().unwrap().sending = Some(Box::pin(ticket.wait()));
                    }
                    let result = tokio::time::timeout_at(
                        deadline,
                        self.reconnect.as_mut().unwrap().sending.as_mut().unwrap(),
                    )
                    .await
                    .map_err(|_| Error::Timeout)?;
                    let p = self.reconnect.as_mut().unwrap();
                    p.sending = None;
                    if let Err(error) = result {
                        p.stage = Stage::Failed;
                        return Err(Error::Peer(error));
                    }
                    if !p.closing {
                        self.established.reports.force_update_report();
                    }
                    p.stage = Stage::Enter;
                }
                Stage::Enter => {
                    if !self.reconnect.as_ref().unwrap().closing {
                        self.established
                            .reports
                            .reestablished_phase(false, deadline)
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                    }
                    self.reconnect.as_mut().unwrap().stage = Stage::Publish;
                }
                Stage::Publish => {
                    let p = self.reconnect.as_ref().unwrap();
                    let owner = self.established.funding.cache().ok_or(Error::Binding)?;
                    if let Err(error) = self
                        .established
                        .reports
                        .report_live_update(owner, p.base.clone(), p.state.clone(), deadline)
                        .await
                    {
                        if matches!(error, client::Error::Cache(cache::Error::StateChanged)) {
                            self.reconnect.as_mut().unwrap().stage = Stage::Failed;
                        }
                        return Err(Error::Client(Box::new(error)));
                    }
                    self.reconnect.as_mut().unwrap().stage = Stage::Cache;
                }
                Stage::Cache => {
                    // Closing can suppress a same-round report and cache write.
                    // Retain the actual saved base, including a force-progress lag.
                    let fetched = self.cache().fetch(deadline).await.map_err(Error::Cache)?;
                    self.established.funding.cached_base = Some(fetched.state);
                    self.reconnect.as_mut().unwrap().stage = Stage::Complete;
                }
                Stage::Complete => {
                    self.reconnect = None;
                    return Ok(());
                }
                Stage::ErrorLog => {
                    let reason = self.reconnect.as_ref().unwrap().failure.unwrap();
                    self.established
                        .reports
                        .log_close_error(reason)
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.reconnect.as_mut().unwrap().stage = Stage::ErrorReport;
                }
                Stage::ErrorReport => {
                    let reason = self.reconnect.as_ref().unwrap().failure.unwrap();
                    self.established
                        .reports
                        .report(
                            "error",
                            client::Payload::Info(reason.into()),
                            None,
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.reconnect.as_mut().unwrap().stage = Stage::ErrorSend;
                }
                Stage::ErrorSend => {
                    let p = self.reconnect.as_mut().unwrap();
                    if p.sending.is_none() {
                        match self
                            .established
                            .funding
                            .exchange()
                            .opening()
                            .sender()
                            .try_send(
                                &codec::Message::Error(codec::Data {
                                    channel_id: &self.channel,
                                    data: p.failure.unwrap().as_bytes(),
                                }),
                                deadline,
                            ) {
                            Ok(ticket) => p.sending = Some(Box::pin(ticket.wait())),
                            Err(_) => {
                                p.stage = Stage::Failed;
                                continue;
                            }
                        }
                    }
                    let _ = tokio::time::timeout_at(deadline, p.sending.as_mut().unwrap())
                        .await
                        .map_err(|_| Error::Timeout)?;
                    p.sending = None;
                    p.stage = Stage::Failed;
                }
                Stage::Failed => return Err(Error::ReestablishChannel),
            }
        }
    }
}
