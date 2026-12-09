use super::*;
impl Context {
    fn decode(&self, bytes: &[u8]) -> Result<Signed, Error> {
        let view = self.db.view().map_err(|_| Error::Storage)?;
        let config = view.config().transaction_record();
        Signed::decode_with_state_config(bytes, config.transaction, config.state)
            .map_err(|_| Error::Protocol)
    }
    fn local_vote(
        &self,
        tx: Arc<Signed>,
        event: votes::Event,
        slot: mpsc::OwnedPermit<Arc<Signed>>,
    ) -> Result<votes::PushOutcome, Error> {
        // Publication capacity is reserved before mutation; abandoning an
        // observer cannot erase an accepted vote's outbound event.
        let view = self.db.view().map_err(|_| Error::Storage)?;
        let tip = view.status().tip.ok_or(Error::Storage)?;
        let header = view
            .require_block(tip)
            .map_err(|_| Error::Storage)?
            .header();
        let protocol = Protocol::try_from(header.common().version).map_err(|_| Error::Storage)?;
        let admission = votes::Admission {
            network: &self.network,
            protocol,
            consensus: self.consensus,
            limits: self.config.votes,
        };
        let mut pool = self.votes.lock().map_err(|_| Error::Storage)?;
        let result = pool
            .push(&tx, event, &admission, |hash| {
                self.admission.gossip_cache().check(hash)
            })
            .map_err(Error::Votes)?;
        if matches!(result, votes::PushOutcome::Accepted { .. }) {
            slot.send(tx);
        }
        Ok(result)
    }
}
fn vote_error(error: crate::votes::Error) -> Error {
    match error {
        crate::votes::Error::Pool(e) => Error::Votes(e),
        crate::votes::Error::Protocol => Error::Protocol,
        crate::votes::Error::Storage => Error::Storage,
        crate::votes::Error::Worker(crate::votes::Fault::Busy) => Error::Busy,
        crate::votes::Error::Worker(crate::votes::Fault::Stopped) => Error::Closed,
        e => Error::VoteWorker(e),
    }
}
fn managed_vote_error(error: crate::tx_pool_push::votes::Error) -> Error {
    use crate::tx_pool_push::{self, votes::Error as Managed};
    match error {
        Managed::Vote(error) => vote_error(error),
        Managed::Blocking(error) => error.into(),
        Managed::Cancelled => Error::Closed,
        Managed::TimedOut => Error::Timeout,
        Managed::Queue(tx_pool_push::Error::Regulator(error)) => Error::Regulator(error),
        Managed::Queue(tx_pool_push::Error::Feedback(error)) => Error::Feedback(error),
        Managed::Queue(_) => Error::Closed,
    }
}
async fn vote(
    context: Context,
    jobs: blocking::Pool,
    tx: Arc<Signed>,
    event: votes::Event,
    bytes: usize,
) -> Result<votes::PushOutcome, Error> {
    if let Some(binding) = context.managed_votes {
        if let Some(driver) = &context.received {
            return driver
                .submit_vote(
                    &tokio::runtime::Handle::current(),
                    jobs.reserve_wait(bytes.saturating_add(128)).await?,
                    binding,
                    tx,
                    event,
                    None,
                )?
                .await
                .map_err(managed_vote_error);
        }
        let encoded = jobs
            .submit_wait(bytes.max(1), move |cancel| {
                if cancel.cancelled() {
                    return Err(Error::Closed);
                }
                Ok(tx.encode())
            })
            .await?
            .await??;
        crate::votes::call(&binding, |client| client.push(encoded.clone(), event))
            .await
            .map_err(vote_error)
    } else {
        let slot = context
            .published
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| Error::Closed)?;
        jobs.submit_wait(bytes.max(1), move |cancel| {
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            context.local_vote(tx, event, slot)
        })
        .await?
        .await?
    }
}
pub(super) async fn incoming(
    context: Context,
    jobs: blocking::Pool,
    binding: crate::bindings::Admission,
    forwarded: pool::Forwarded,
) -> Result<Input, Error> {
    let pool::Forwarded { event, client, .. } = forwarded;
    let net::Event::Message(received) = event else {
        return Err(Error::Protocol);
    };
    let ctx = context.clone();
    let (received, transactions, malformed) = jobs
        .submit_wait(context.config.input_bytes, move |cancel| {
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            let Some(Value::List(values)) = received.message().fields().get("txs") else {
                return Err(Error::Protocol);
            };
            if values.len() > ctx.config.input_items {
                client.shutdown();
                return Err(Error::Busy);
            }
            let view = ctx.db.view().map_err(|_| Error::Storage)?;
            let record = view.config().transaction_record();
            let mut remaining = ctx.config.input_bytes;
            let mut transactions = Vec::with_capacity(values.len());
            let mut malformed = 0;
            for value in values {
                if cancel.cancelled() {
                    return Err(Error::Closed);
                }
                let Value::Binary(bytes) = value else {
                    malformed += 1;
                    continue;
                };
                let Some(next) = remaining.checked_sub(bytes.len()) else {
                    client.shutdown();
                    return Err(Error::Busy);
                };
                remaining = next;
                match Signed::decode_with_state_config(bytes, record.transaction, record.state) {
                    Ok(tx) => transactions.push((Arc::new(tx), bytes.len())),
                    Err(_) => malformed += 1,
                }
            }
            Ok((received, transactions, malformed))
        })
        .await?
        .await??;
    let mut counts = Input {
        decoded: transactions.len() as u64,
        malformed,
        ..Default::default()
    };
    // Retain the transport byte charge through admission, not just decoding.
    let held = received;
    for (tx, bytes) in transactions {
        if tx.transaction().view().kind() == TransactionKind::HcVote {
            let result = vote(
                context.clone(),
                jobs.clone(),
                tx,
                votes::Event::Received,
                bytes,
            )
            .await;
            match result {
                Ok(votes::PushOutcome::Accepted { .. }) => counts.votes += 1,
                Ok(votes::PushOutcome::Cached) => (),
                Err(_) => counts.rejected += 1,
            }
        } else {
            let admission = available_admission(binding.clone()).await?;
            let outcome = if let Some(driver) = &context.received {
                driver
                    .submit(
                        jobs.reserve_wait(bytes.max(1)).await?,
                        jobs.executor(),
                        admission,
                        tx,
                    )?
                    .await
            } else {
                let submitted = jobs
                    .submit_wait(bytes.max(1), move |cancel| {
                        if cancel.cancelled() {
                            return Err(worker::Error::Disconnected);
                        }
                        admission.receive(tx)
                    })
                    .await?
                    .await?;
                match submitted {
                    Ok(ticket) => ticket.await,
                    Err(error) => Err(error),
                }
                .map_err(crate::tx_pool_push::Error::Worker)
            };
            match outcome {
                Ok(s)
                    if matches!(
                        s.outcome,
                        ae_mempool::pool::PushOutcome::Accepted { inserted: true, .. }
                    ) =>
                {
                    counts.admitted += 1
                }
                Ok(_) => (),
                Err(_) => counts.rejected += 1,
            }
        }
    }
    drop(held);
    Ok(counts)
}
async fn available_admission(
    mut binding: crate::bindings::Admission,
) -> Result<worker::Client, Error> {
    loop {
        if binding.is_closed() {
            return Err(Error::Closed);
        }
        if let Some(bound) = binding.current() {
            return Ok(bound.client);
        }
        // A withdrawn worker is not a target for a new incoming transaction.
        // Wait inside the existing bounded operation, retaining transport byte
        // ownership. After receive is attempted, never retry: even a rejected
        // submission may already have changed the first-level gossip cache.
        binding.changed().await;
    }
}
pub(super) async fn command(
    context: Context,
    jobs: blocking::Pool,
    command: Command,
) -> Result<Input, Error> {
    let timeout = context.config.work_timeout;
    let mut counts = Input::default();
    match command {
        Command::Vote {
            bytes,
            event,
            reply,
            _permit: permit,
        } => {
            let result = bounded(timeout, async {
                let ctx = context.clone();
                let weight = bytes.len().max(1);
                let tx = jobs
                    .submit_wait(weight, move |cancel| {
                        if cancel.cancelled() {
                            return Err(Error::Closed);
                        }
                        Ok(Arc::new(ctx.decode(&bytes)?))
                    })
                    .await?
                    .await??;
                vote(context, jobs, tx, event, weight).await
            })
            .await;
            if matches!(&result, Ok(votes::PushOutcome::Accepted { .. })) {
                counts.votes = 1;
            }
            let error = result.as_ref().err().cloned();
            let _ = reply.send(result);
            drop(permit);
            if let Some(error) = error {
                return Err(error);
            }
        }
        Command::Epoch {
            epoch,
            reply,
            _permit: permit,
        } => {
            let result = bounded(timeout, async {
                if let Some(binding) = context.managed_votes {
                    crate::votes::call(&binding, |c| c.advance_epoch(epoch.clone()))
                        .await
                        .map_err(vote_error)
                } else {
                    jobs.submit_wait(epoch.as_bytes().len().saturating_add(128), move |cancel| {
                        if cancel.cancelled() {
                            return Err(Error::Closed);
                        }
                        context
                            .votes
                            .lock()
                            .map_err(|_| Error::Storage)?
                            .update_epoch(epoch);
                        Ok(())
                    })
                    .await?
                    .await?
                }
            })
            .await;
            let error = result.as_ref().err().cloned();
            let _ = reply.send(result);
            drop(permit);
            if let Some(error) = error {
                return Err(error);
            }
        }
        Command::Peek {
            epoch,
            kind,
            maximum,
            reply,
            _permit: permit,
        } => {
            let weight = epoch
                .as_bytes()
                .len()
                .saturating_add(kind.as_ref().map_or(0, |k| k.as_bytes().len()))
                .saturating_add(128);
            let result = bounded(timeout, async {
                if let Some(binding) = context.managed_votes {
                    crate::votes::call(&binding, |c| c.peek(epoch.clone(), kind.clone(), maximum))
                        .await
                        .map_err(vote_error)
                } else {
                    jobs.submit_wait(weight, move |cancel| {
                        if cancel.cancelled() {
                            return Err(Error::Closed);
                        }
                        let pool = context.votes.lock().map_err(|_| Error::Storage)?;
                        crate::votes::snapshot(
                            &pool,
                            &epoch,
                            kind.as_ref(),
                            maximum,
                            &context.vote_replies,
                        )
                        .map_err(vote_error)
                    })
                    .await?
                    .await?
                }
            })
            .await;
            let error = result.as_ref().err().cloned();
            let _ = reply.send(result);
            drop(permit);
            if let Some(error) = error {
                return Err(error);
            }
        }
    }
    Ok(counts)
}
pub(super) async fn bounded<T>(
    duration: Duration,
    future: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::time::timeout(duration, future)
        .await
        .map_err(|_| Error::Timeout)?
}
pub(super) async fn feed(
    admission: worker::Client,
    jobs: blocking::Pool,
    cursor: worker::events::Cursor,
    limit: usize,
) -> Result<FeedResult, Error> {
    jobs.submit_wait(128, move |cancel| {
        loop {
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            let batch = admission
                .wait_for_events(&cursor, limit, Duration::from_millis(100))
                .map_err(Error::Feed)?;
            if batch.closed || !batch.events.is_empty() {
                return Ok(FeedResult::Batch(batch));
            }
        }
    })
    .await?
    .await?
}
pub(super) async fn recover(
    admission: worker::Client,
    jobs: blocking::Pool,
    maximum: usize,
) -> Result<FeedResult, Error> {
    let ticket = jobs
        .submit_wait(128, move |cancel| {
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            admission.gossip_snapshot(maximum).map_err(Error::Worker)
        })
        .await?
        .await??;
    ticket
        .await
        .map(FeedResult::Snapshot)
        .map_err(Error::Worker)
}
struct PreparedFanout {
    peers: Vec<net::Client>,
    message: net::Prepared,
}
#[allow(clippy::too_many_arguments)]
fn prepare_fanout(
    context: &Context,
    mut clients: Vec<net::Client>,
    tx: &Signed,
    policy: Policy,
    random: RandomState,
    round: u64,
    selection: Option<crate::quota::Selection>,
) -> Result<Option<PreparedFanout>, Error> {
    clients.retain(|c| !c.is_closed() && !c.is_disconnecting());
    clients.sort_by_cached_key(|c| random.hash_one((round, c.peer().0)));
    clients.truncate(
        selection
            .as_ref()
            .map_or(policy.max_peers, |q| q.count_for(clients.len())),
    );
    if clients.is_empty() {
        return Ok(None);
    }
    let view = context.db.view().map_err(|_| Error::Storage)?;
    let mut config = view.config().transaction_record();
    config.max_record_bytes = config.max_record_bytes.min(context.config.input_bytes);
    ae_tx::storage::encode(tx, config).map_err(|_| Error::Protocol)?;
    let message = Message::new(
        Kind::Transactions,
        1,
        BTreeMap::from([("txs".into(), Value::List(vec![Value::Binary(tx.encode())]))]),
        context.config.messages,
    )
    .map_err(|_| Error::Protocol)?;
    let message =
        net::Prepared::new(&message, context.config.messages).map_err(|_| Error::Protocol)?;
    Ok(Some(PreparedFanout {
        peers: clients,
        message,
    }))
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn fanout(
    context: Context,
    jobs: blocking::Pool,
    peers: pool::Reader,
    tx: Arc<Signed>,
    policy: Policy,
    random: RandomState,
    round: u64,
    regulator: Regulator,
    selection: Option<crate::quota::Selection>,
) -> Result<Fanout, Error> {
    if selection.as_ref().map_or(
        policy.max_peers == 0,
        crate::quota::Selection::is_legacy_zero,
    ) {
        return Ok(Fanout { sent: 0, failed: 0 });
    }
    let clients = peers
        .peers()
        .map_err(|_| Error::Closed)?
        .wait()
        .await
        .map_err(|_| Error::Closed)?;
    let executor = jobs.executor();
    let (prepared, ready) = oneshot::channel();
    // One logical reservation covers preparation, waiting and dispatch. Waiting
    // for jobs admission occupies no blocking thread and cannot multiply quota.
    let pending = jobs
        .reserve_wait(context.config.input_bytes)
        .await?
        .deferred(move |task| {
            if task.cancellation().cancelled() {
                task.complete(Err(Error::Closed));
                return;
            }
            match prepare_fanout(&context, clients, &tx, policy, random, round, selection) {
                Ok(Some(packet)) => {
                    let _ = prepared.send((packet, task));
                }
                Ok(None) => task.complete(Ok(vec![])),
                Err(error) => task.complete(Err(error)),
            }
        })?;
    if let Ok((packet, task)) = ready.await {
        match regulator.ask().await {
            Ok(lease) => task.schedule(&executor, move |task| {
                let result = dispatch(packet, lease, || task.cancellation().cancelled());
                task.complete(result);
                // Native send_tx is a cast: done follows command submission,
                // not the later socket acknowledgement collected below.
            }),
            Err(error) => task.complete(Err(error)),
        }
    }
    let tickets = pending.await??;
    let mut result = Fanout { sent: 0, failed: 0 };
    for ticket in tickets {
        match ticket {
            Ok(ticket) => match ticket.await {
                Ok(net::Reply::Sent) => result.sent += 1,
                _ => result.failed += 1,
            },
            Err(_) => result.failed += 1,
        }
    }
    Ok(result)
}

fn dispatch(
    packet: PreparedFanout,
    _lease: crate::jobs::Lease,
    mut cancelled: impl FnMut() -> bool,
) -> Result<Vec<Result<net::Ticket, net::Error>>, Error> {
    let mut tickets = Vec::with_capacity(packet.peers.len());
    for client in packet.peers {
        if cancelled() {
            return Err(Error::Closed);
        }
        tickets.push(client.send_prepared(&packet.message));
    }
    Ok(tickets)
}
#[cfg(test)]
mod tests;
