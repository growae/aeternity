use super::*;
use ae_chain::channel::{
    closing, confirmation,
    schedule::{Key, Mode},
};

pub(super) struct Pass {
    selected: Vec<schedule::Selected>,
    next: usize,
    pending: Option<schedule::Pending>,
    notification: usize,
    observed: BTreeMap<[u8; 32], read::Resolved>,
    absent: BTreeSet<[u8; 32]>,
    resident: usize,
    fork: bool,
    has_tx: bool,
    events: Vec<txlog::Event>,
}
impl Pass {
    pub(super) fn channel(&self) -> [u8; 32] {
        self.selected[self.next].key.channel
    }
    fn advance(&mut self) {
        self.next += 1;
        self.pending = None;
        self.notification = 0;
    }
}
impl Worker {
    fn alive(&self, key: Key) -> bool {
        self.clients.get(&key.client).is_some_and(|slot| {
            !slot.sender.is_closed()
                && slot
                    .subscriptions
                    .get(&key.channel)
                    .is_some_and(|s| s.active.load(Ordering::Acquire))
        })
    }
    async fn prepare_top(
        &mut self,
        top: BlockInfo,
        payload: &Payload,
    ) -> Result<Option<Pass>, Error> {
        self.cleanup();
        if self.requests.is_empty() {
            self.last_top = None;
            return Ok(None);
        }
        let height = ae_types::Unsigned::from(top.height);
        let fork = self.last_top.is_some_and(|last| last != top.previous);
        let has_tx = !fork && self.log.for_block(top.hash).is_some();
        let events = if has_tx {
            self.log.for_block(top.hash).expect("cached block").to_vec()
        } else {
            vec![]
        };
        let selected = if fork {
            let ancestor = (self.last_top == payload.change().old_tip)
                .then_some(payload.change().ancestor)
                .flatten();
            let channels: Vec<_> = if let Some(ancestor) = ancestor {
                let at = read::job(&self.parent, &self.importer, 1 << 20, move |view| {
                    Ok(read::metadata(view, ancestor)?.height)
                })
                .await?;
                let channels: Vec<_> = self
                    .heights
                    .iter()
                    .filter_map(|(ch, h)| (*h >= at).then_some(*ch))
                    .collect();
                self.index.trim_after(&channels, &at.into());
                channels
            } else if self.heights.is_empty() {
                vec![]
            } else {
                self.requests
                    .entries()
                    .map(|(k, _)| k.channel)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect()
            };
            self.requests.channels(&channels)
        } else if has_tx {
            let channels: Vec<_> = events
                .iter()
                .map(|e| e.channel)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let selected = self.requests.channels(&channels);
            // Native has_tx with no matching request leaves last_top unchanged.
            if selected.is_empty() {
                return Ok(None);
            }
            selected
        } else {
            let selected = self.requests.due(&height);
            if selected.is_empty() {
                self.last_top = Some(top.hash);
                return Ok(None);
            }
            selected
        };
        if self.locations.begin(&height, fork) {
            self.cached_states.clear();
        }
        if has_tx {
            for event in &events {
                if !self.requests.contains_channel(event.channel) {
                    continue;
                }
                // save_tx_info invalidates a prior location, including cached
                // absence. It does not bind it to this possibly delayed event.
                self.locations.invalidate(event.transaction);
                self.index
                    .record(
                        event.channel,
                        height.clone(),
                        top.hash,
                        &[event.transaction],
                    )
                    .map_err(|_| Error::Capacity)?;
            }
        }
        Ok(Some(Pass {
            selected,
            next: 0,
            pending: None,
            notification: 0,
            observed: BTreeMap::new(),
            absent: BTreeSet::new(),
            resident: 0,
            fork,
            has_tx,
            events,
        }))
    }
    pub(super) async fn top(
        &mut self,
        top: BlockInfo,
        payload: &Payload,
        progress: &mut Option<Pass>,
    ) -> Result<(), Error> {
        if progress.is_none() {
            *progress = self.prepare_top(top, payload).await?;
        }
        let Some(pass) = progress.as_mut() else {
            return Ok(());
        };
        let height = ae_types::Unsigned::from(top.height);
        while pass.next < pass.selected.len() {
            let selected = &pass.selected[pass.next];
            let key = selected.key;
            if !self.alive(key) {
                pass.advance();
                continue;
            }
            // The native fork handler enqueues an audit; set_scenario(audit)
            // replaces fork_switch before reset_if_fork_switch runs. Preserve
            // the stored deadline and cached close height in this path.
            if pass.pending.is_none() {
                pass.pending = self.requests.begin(selected, &height, false);
                if pass.pending.is_none() || (key.mode == Mode::Watch && !pass.fork && !pass.has_tx)
                {
                    pass.advance();
                    continue;
                }
                #[cfg(test)]
                self.probe(tests::Point::AfterBegin).await;
            }
            let pending = pass.pending.as_mut().expect("retained request check");
            let report_closed = key.mode == Mode::Watch;
            if pending.needs_state()
                && !pass.observed.contains_key(&key.channel)
                && (report_closed || !pass.absent.contains(&key.channel))
            {
                let index = self.index.clone();
                let channel = key.channel;
                let relevant = pass
                    .events
                    .iter()
                    .filter(|e| e.channel == channel)
                    .copied()
                    .collect();
                let revision = payload.change().revision;
                let slot = &self.clients[&key.client];
                let sender = slot.sender.clone();
                let active = slot.subscriptions[&channel].active.clone();
                let request = read::Request {
                    revision,
                    top,
                    channel,
                    index,
                    events: relevant,
                };
                let alive = move || active.load(Ordering::Acquire) && !sender.is_closed();
                // aesc_chain_watcher only emits closed_on_chain for a live
                // has_tx event. A fork audit checks the selected state. If
                // the channel is absent it keeps the watch without replaying
                // an earlier close from the winning branch's history.
                let resolved = if report_closed && !pass.fork {
                    read::resolve(&self.parent, &self.importer, request, alive).await?
                } else {
                    read::resolve_status(&self.parent, &self.importer, request, alive).await?
                };
                let Some(mut resolved) = resolved else {
                    self.cleanup();
                    pass.advance();
                    continue;
                };
                self.index = std::mem::take(&mut resolved.index);
                self.cleanup();
                if !self.alive(key) {
                    pass.advance();
                    continue;
                }
                let credit = if resolved.status.is_some() {
                    resolved.status_credit
                } else {
                    resolved
                        .notifications
                        .iter()
                        .try_fold(4096usize, |n, (_, b)| n.checked_add(*b))
                        .ok_or(Error::Capacity)?
                };
                pass.resident = pass
                    .resident
                    .checked_add(credit)
                    .filter(|n| *n <= 64 << 20)
                    .ok_or(Error::Capacity)?;
                if resolved.status.is_some() {
                    self.cached_states.insert(channel);
                }
                if resolved.status.is_none() && !report_closed {
                    // A later watch in this same pass still needs its closed
                    // report. An absent status must not suppress that lookup.
                    pass.absent.insert(channel);
                } else {
                    pass.observed.insert(channel, resolved);
                }
            }
            match pending.request.as_ref() {
                Request::Watch => {
                    let resolved = pass
                        .observed
                        .get(&key.channel)
                        .expect("channel observation");
                    for (offset, (notification, bytes)) in resolved
                        .notifications
                        .iter()
                        .enumerate()
                        .skip(pass.notification)
                    {
                        if self.deliver(key, notification.clone(), *bytes)
                            && matches!(notification, Notification::Closed { .. })
                        {
                            // report_closed_on_chain reads chan_vsn (singular),
                            // then writes chan_vsns with the new singleton.
                            self.cached_states.clear();
                            self.cached_states.insert(key.channel);
                        }
                        pass.notification = offset + 1;
                        #[cfg(test)]
                        self.probe(tests::Point::AfterDelivery).await;
                    }
                    if resolved.status.is_none() && self.alive(key) {
                        self.requests.write(key, pending.clone())?;
                    }
                }
                Request::Close { .. } | Request::Unlock => {
                    let resolved = pass.observed.get(&key.channel);
                    let status = closing::Status::from_channel(
                        resolved
                            .and_then(|r| r.status.as_ref())
                            .map(|s| s.channel.as_ref()),
                    );
                    match pending
                        .close_check(&height, &status)
                        .map_err(Error::Request)?
                    {
                        closing::Progress::Unchanged => {}
                        closing::Progress::Waiting { .. } => {
                            self.requests.write(key, pending.clone())?
                        }
                        closing::Progress::MinimumDepth => {
                            self.deliver(
                                key,
                                Notification::MinimumDepth {
                                    channel: key.channel,
                                    transaction: None,
                                    tag: "close".into(),
                                },
                                4096,
                            );
                            self.requests.done(key, pending);
                        }
                        closing::Progress::Unlocked => {
                            let resolved = resolved.expect("unlock observation");
                            let status = resolved.status.clone().expect("locked channel");
                            self.deliver(
                                key,
                                Notification::Unlocked(Box::new(report::Unlocked {
                                    channel_id: key.channel,
                                    status,
                                    block: top.hash,
                                })),
                                resolved.status_credit,
                            );
                            self.requests.done(key, pending);
                        }
                    }
                }
                Request::Transaction {
                    transaction, tag, ..
                } => {
                    let transaction = *transaction;
                    let tag = tag.clone();
                    let location = if let Some(location) = self.locations.get(transaction) {
                        *location
                    } else {
                        let location =
                            read::job(&self.parent, &self.importer, 32 << 20, move |view| {
                                read::location(view, transaction)
                            })
                            .await?;
                        self.cleanup();
                        if !self.alive(key) {
                            pass.advance();
                            continue;
                        }
                        if let Some(location) = location {
                            self.log
                                .record(
                                    location.inclusion.block,
                                    txlog::Event {
                                        channel: key.channel,
                                        transaction,
                                        kind: location.kind,
                                    },
                                )
                                .map_err(|_| Error::Capacity)?;
                        }
                        self.locations.insert(transaction, location)?;
                        location
                    };
                    let included = location.map(|l| ae_types::Unsigned::from(l.inclusion.height));
                    match pending.depth_check(&height, included.as_ref()) {
                        confirmation::Progress::Waiting { .. } => {
                            self.requests.write(key, pending.clone())?
                        }
                        confirmation::Progress::Confirmed { .. } => {
                            let bytes = 4096 + tag.len();
                            self.deliver(
                                key,
                                Notification::MinimumDepth {
                                    channel: key.channel,
                                    transaction: Some(transaction),
                                    tag,
                                },
                                bytes,
                            );
                            self.requests.done(key, pending);
                        }
                    }
                }
            }
            pass.advance();
            #[cfg(test)]
            self.probe(tests::Point::AfterRequest).await;
        }
        // check_done updates cached channel state heights even when this pass
        // only checked a depth request. A cache flush clears this saved set.
        for channel in &self.cached_states {
            if self.registered(channel) {
                self.heights.insert(*channel, top.height);
            }
        }
        self.last_top = Some(top.hash);
        Ok(())
    }
    fn deliver(&mut self, key: Key, notification: Notification, bytes: usize) -> bool {
        let Some(slot) = self.clients.get_mut(&key.client) else {
            return false;
        };
        let Some(subscription) = slot.subscriptions.get_mut(&key.channel) else {
            return false;
        };
        if !subscription.active.load(Ordering::Acquire) || slot.sender.is_closed() {
            return false;
        }
        let report_key = report::Key {
            channel: key.channel,
            client: key.client,
        };
        let send = |notification| {
            let permit = self
                .bytes
                .clone()
                .try_acquire_many_owned(bytes as u32)
                .map_err(|_| Error::Capacity)?;
            slot.sender
                .try_send(Delivery {
                    notification,
                    _bytes: permit,
                })
                .map_err(|_| Error::Capacity)
        };
        let result = match &notification {
            Notification::Change(change) => {
                self.reports
                    .deliver(report_key, change.transaction_hash(), || {
                        send(notification.clone())
                    })
            }
            Notification::Closed { report, .. } => self.reports.closed(
                report_key,
                &mut subscription.closed,
                report.fields.clone(),
                report.transaction.clone(),
                |report| {
                    send(Notification::Closed {
                        channel: key.channel,
                        report,
                    })
                },
            ),
            Notification::MinimumDepth { .. } | Notification::Unlocked(_) => {
                send(notification).map(|_| true)
            }
        };
        if let Err(error) = result {
            slot.failure.send_replace(Some(error));
            if let Some(slot) = self.clients.remove(&key.client) {
                for channel in slot.subscriptions.keys() {
                    self.requests.remove_registration(*channel, key.client);
                    self.index.remove_channel(*channel);
                    self.heights.remove(channel);
                    self.cached_states.remove(channel);
                }
            }
            false
        } else {
            true
        }
    }
}
