use super::*;
use crate::runtime;
use ae_storage::pool::{Inspection, worker as pool};
use ae_sync::blocking;
mod peers;

pub(in crate::admin) enum Pending {
    Pool(Box<Pool>),
    Peer(Box<peers::Pending>),
}
enum Ticket {
    Summary(pool::Ticket<Inspection>),
    Size(pool::Ticket<Inspection>),
    Inspect(pool::Ticket<pool::accounts::Retained<ae_mempool::pool::Inspection>>),
    Gas(pool::Ticket<pool::accounts::Retained<Unsigned>>),
    SetGas(pool::Ticket<u64>),
    Delete(pool::Ticket<()>),
}
pub(in crate::admin) struct Pool {
    parent: runtime::Handle,
    owner: pool::Client,
    ticket: Ticket,
}
enum Read {
    Summary(Inspection),
    Size(Inspection),
    Inspect(pool::accounts::Retained<ae_mempool::pool::Inspection>),
    Gas(pool::accounts::Retained<Unsigned>),
}
fn unavailable() -> Response {
    Response::error("Transaction pool unavailable")
}
fn pool_error(error: pool::Error, mutates: bool) -> Response {
    use ae_mempool::pool::Error as E;
    use cli::format::{PoolError, pool_error};
    match error {
        pool::Error::Service(Failure::Policy(E::NotFound)) => {
            Response::ok(pool_error(PoolError::NotFound).into())
        }
        pool::Error::Service(Failure::Policy(E::AlreadyAccepted)) => {
            Response::ok(pool_error(PoolError::Accepted).into())
        }
        pool::Error::Disconnected | pool::Error::Panicked | pool::Error::Timeout if mutates => {
            Response::error("Admin command failed; transaction outcome is unknown")
        }
        pool::Error::Saturated | pool::Error::RequestTooLarge => {
            Response::error("Transaction pool request limit reached")
        }
        _ => unavailable(),
    }
}
pub(in crate::admin) fn submit(
    parent: runtime::Handle,
    plan: Plan,
    timeout: Duration,
) -> Result<super::super::Pending, Response> {
    use super::super::Pending as Work;
    if let Plan::Reply(text) = plan {
        return Ok(Work::Reply(Response::ok(text.into())));
    }
    if plan == Plan::Exit {
        return Ok(Work::Reply(Response::ok(String::new())));
    }
    if !parent.status().ready {
        return Err(Response::error("CLI service unavailable"));
    }
    if timeout.is_zero() {
        return Err(Response::error(if plan.mutates() {
            "Admin request timed out before submission"
        } else {
            "Admin request timed out"
        }));
    }
    if plan == Plan::Status {
        return status::Pending::interactive(parent).map(|p| Work::Status(Box::new(p)));
    }
    if let Plan::Forks(request) = plan {
        return forks::Pending::interactive(parent, request).map(|p| Work::Forks(Box::new(p)));
    }
    if is_peer(&plan) {
        return peers::Pending::submit(parent, plan)
            .map(|p| Work::Interactive(Pending::Peer(Box::new(p))));
    }
    let owner = parent
        .worker_bindings()
        .and_then(|b| b.admission.current())
        .ok_or_else(unavailable)?
        .client;
    let ticket = match plan {
        Plan::PoolSummary => owner.inspection().map(Ticket::Summary),
        Plan::PoolSize => owner.inspection().map(Ticket::Size),
        Plan::GasPrice => owner
            .bounded_miner_gas_price(ae_storage::pool::MAX_MINER_GAS_PRICE_BYTES)
            .map(Ticket::Gas),
        Plan::Inspect(hash) => owner.inspect(hash).map(Ticket::Inspect),
        Plan::GasSet(price) => owner
            .set_minimum_miner_gas_price(price.into())
            .map(Ticket::SetGas),
        Plan::Delete(hash) => owner.delete(hash).map(Ticket::Delete),
        _ => unreachable!("fixed interactive plan"),
    }
    .map_err(|e| pool_error(e, false))?;
    Ok(Work::Interactive(Pending::Pool(Box::new(Pool {
        parent,
        owner,
        ticket,
    }))))
}
impl Pending {
    pub(in crate::admin) async fn finish(self, cpu: &blocking::Pool) -> Completed {
        match self {
            Self::Pool(p) => p.finish(cpu).await,
            Self::Peer(p) => p.finish(cpu).await,
        }
    }
}
impl Pool {
    async fn finish(self, cpu: &blocking::Pool) -> Completed {
        let read = match self.ticket {
            Ticket::Summary(t) => t.await.map(Read::Summary),
            Ticket::Size(t) => t.await.map(Read::Size),
            Ticket::Inspect(t) => t.await.map(Read::Inspect),
            Ticket::Gas(t) => t.await.map(Read::Gas),
            Ticket::SetGas(t) => {
                return match t.await {
                    Ok(_) => Response::ok("Gas price updated".into()),
                    Err(e) => pool_error(e, true),
                }
                .into();
            }
            Ticket::Delete(t) => {
                return match t.await {
                    Ok(()) => Response::ok("Tx deleted from the pool".into()),
                    Err(e) => pool_error(e, true),
                }
                .into();
            }
        };
        let read = match read {
            Ok(read) => read,
            Err(e) => return pool_error(e, false).into(),
        };
        let job = cpu.reserve(1 << 20).and_then(|r| {
            r.submit(move |cancel| {
                let current = !cancel.cancelled()
                    && self.parent.status().ready
                    && self.owner.info().accepting
                    && self
                        .parent
                        .worker_bindings()
                        .and_then(|b| b.admission.current())
                        .is_some_and(|c| c.client.same_worker(&self.owner));
                let mut credits = None;
                let text = if current {
                    use cli::format;
                    Some(match &read {
                        Read::Summary(i) => format::pool_summary(i.active as u64, i.visited as u64),
                        Read::Size(i) => (i.active as u64)
                            .checked_add(i.visited as u64)
                            .ok_or(cli::Error::Limit)
                            .and_then(format::pool_size),
                        Read::Inspect(i) => {
                            format::inspection(i.value.failures, i.value.visited, &i.value.expires)
                        }
                        Read::Gas(price) => format::gas_price(&price.value),
                    })
                } else {
                    None
                };
                match read {
                    Read::Gas(price) => credits = Some(price.credits),
                    Read::Inspect(info) => credits = Some(info.credits),
                    _ => (),
                }
                Completed {
                    response: text.map_or_else(unavailable, rendered),
                    _chain: None,
                    _peers: None,
                    _plugin: None,
                    _pool: credits,
                }
            })
        });
        match job {
            Ok(job) => job.await.unwrap_or_else(|_| unavailable().into()),
            Err(_) => Response::error("CLI response formatting limit reached").into(),
        }
    }
}
