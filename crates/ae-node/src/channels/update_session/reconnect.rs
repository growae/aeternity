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
    Close,
    Failed,
}
type Sending = Pin<Box<dyn Future<Output = Result<(), session::Error>> + Send>>;
pub(super) struct Pending {
    stage: Stage,
    first: Option<session::Received>,
    sending: Option<Sending>,
    closing: bool,
    close: Option<client::PeerClose>,
    base: Arc<State>,
    state: Arc<State>,
}
impl Session {
    pub(in crate::channels) fn failed_reconnect_reason(&self) -> Option<&'static str> {
        let pending = self.reconnect.as_ref()?;
        if !matches!(pending.stage, Stage::Failed) {
            return None;
        }
        pending.close.as_ref().map(client::PeerClose::reason)
    }
    // A closing responder may receive the request on its existing session.
    // Retain the frame across retries without retiring the live transport.
    pub(in crate::channels) fn reestablish_current(
        &mut self,
        first: session::Received,
    ) -> Result<(), Error> {
        if self.role() != Role::Responder || self.phase() != Phase::Closing {
            return Err(Error::Phase);
        }
        if !self.current_frame(&first) {
            return Err(Error::Binding);
        }
        self.reconnect = Some(Pending {
            stage: Stage::Validate,
            first: Some(first),
            sending: None,
            closing: true,
            close: None,
            base: self
                .established
                .channel
                .cached_base
                .clone()
                .ok_or(Error::Binding)?,
            state: self.state(),
        });
        Ok(())
    }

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
            .channel
            .cached_base
            .clone()
            .ok_or(Error::Binding)?;
        let state = self.state();
        let closing = self.phase() == Phase::Closing;
        let old = self
            .established
            .channel
            .replace_transport(transport)
            .map_err(|_| Error::Binding)?;
        let retiring = self.established.channel.retiring.take();
        let old = old.map(|old| self.parent.retire_channel_transport(old.begin_shutdown()));
        // Channel owns retirement even when this reconnect callback is paused,
        // handed off or terminated before its Retire stage can finish.
        self.established.channel.retiring = Some(Box::pin(async move {
            if let Some(retiring) = retiring {
                retiring.await;
            }
            if let Some(old) = old {
                old.await;
            }
        }));
        self.established.inbox.retire_peers();
        self.peer_disconnected = false;
        self.reconnect = Some(Pending {
            stage: Stage::Retire,
            first: Some(first),
            sending: None,
            closing,
            close: None,
            base,
            state,
        });
        Ok(())
    }
    pub(in crate::channels) async fn resume_reconnect(
        &mut self,
        deadline: Instant,
    ) -> Result<(), Error> {
        if let Some(pending) = &mut self.established.channel.pending
            && let Some(attaching) = &mut pending.attaching
        {
            let result = tokio::time::timeout_at(deadline, attaching)
                .await
                .map_err(|_| Error::Timeout)?;
            pending.attaching = None;
            let (peer, first) = result
                .map_err(|e| Error::Funding(Box::new(funding::Error::Opening(Box::new(e)))))?;
            self.attach_responder(peer, first.ok_or(Error::Binding)?, deadline)?;
        }
        loop {
            self.check(deadline)?;
            let stage = self.reconnect.as_ref().ok_or(Error::Phase)?.stage;
            match stage {
                Stage::Retire => {
                    if let Some(retiring) = &mut self.established.channel.retiring {
                        tokio::time::timeout_at(deadline, retiring)
                            .await
                            .map_err(|_| Error::Timeout)?;
                    }
                    self.established.channel.retiring = None;
                    self.reconnect.as_mut().unwrap().stage = Stage::Validate;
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
                                chain: message.chain_hash.try_into().map_err(|_| Error::Binding)?,
                                channel: message
                                    .channel_id
                                    .try_into()
                                    .map_err(|_| Error::Binding)?,
                                transaction: message.tx.into(),
                                state: p.state.clone(),
                            },
                            self.config.execution,
                            deadline,
                        )
                        .await;
                    match result {
                        Ok(checked) => {
                            if message.channel_id != self.channel
                                || checked.channel.initiator != self.other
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
                            self.peer_disconnected = false;
                            let p = self.reconnect.as_mut().unwrap();
                            p.first = None;
                            p.stage = Stage::Report;
                        }
                        Err(reestablish::Error::Native(reason)) => {
                            let p = self.reconnect.as_mut().unwrap();
                            p.close = Some(client::PeerClose::new(reason));
                            p.first = None;
                            p.stage = Stage::Close;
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
                            .channel
                            .sender()
                            .ok_or(Error::Peer(session::Error::Closed))?
                            .try_send(&message, deadline)
                            .map_err(Error::Peer)?;
                        self.established.reports.commit_history(logged);
                        // send_reestablish_ack_msg clears the FSM operation. A
                        // closing responder may still have a signed settlement
                        // waiting for unlock. Its watcher remains registered, but
                        // the later notification must no longer submit that tx.
                        let pending = self.reconnect.as_mut().unwrap();
                        if pending.closing {
                            self.solo = None;
                        }
                        pending.sending = Some(Box::pin(ticket.wait()));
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
                    let owner = self.established.channel.cache();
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
                    self.established.channel.cached_base = Some(fetched.state);
                    self.reconnect.as_mut().unwrap().stage = Stage::Complete;
                }
                Stage::Complete => {
                    self.reconnect = None;
                    return Ok(());
                }
                Stage::Close => {
                    let sender = self
                        .established
                        .channel
                        .sender()
                        .ok_or(Error::Peer(session::Error::Closed))?;
                    self.reconnect
                        .as_mut()
                        .unwrap()
                        .close
                        .as_mut()
                        .unwrap()
                        .resume(
                            &mut self.established.reports,
                            &sender,
                            &self.channel,
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.reconnect.as_mut().unwrap().stage = Stage::Failed;
                }
                Stage::Failed => return Err(Error::ReestablishChannel),
            }
        }
    }
}
