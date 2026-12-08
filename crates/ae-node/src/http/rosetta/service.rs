use super::*;
use crate::{
    http::{Config, post},
    runtime,
};
use ae_storage::pool::worker;
use ae_sync::blocking;
use std::sync::Arc;

pub(in crate::http) struct Completed {
    pub response: Response,
    pub pool_credits: Option<worker::accounts::Credits>,
    pub replay: Option<crate::http::dry_run::service::Receipt>,
    pub block: Option<super::block::Receipt>,
    pool: Option<worker::Client>,
    importer: Option<Arc<ae_sync::chain::Importer>>,
    state_used: bool,
    chain: Option<chain::Fence>,
    mutation: bool,
}
impl Completed {
    fn error(response: Response) -> Self {
        Self {
            response,
            pool_credits: None,
            replay: None,
            block: None,
            pool: None,
            importer: None,
            state_used: false,
            chain: None,
            mutation: false,
        }
    }
}

pub(in crate::http) struct Request {
    pub operation: Operation,
    pub body: post::Body,
    pub importer: Option<Arc<ae_sync::chain::Importer>>,
    pub replay: Option<crate::http::dry_run::service::Service>,
    pub read_jobs: crate::http::jobs::Handle,
}
pub(in crate::http) async fn submit(
    posts: &post::Service,
    reservation: blocking::Reservation,
    parent: runtime::Handle,
    config: &Config,
    request: Request,
) -> Result<blocking::Retained<Completed>, Response> {
    let updates = posts.updates();
    let update_dispatch = posts.dispatch();
    let limits = schema::Limits {
        body_bytes: config.body_bytes,
        ..Default::default()
    };
    let deadline = tokio::time::Instant::now() + config.timeout;
    let owner = parent.clone();
    let executor = tokio::runtime::Handle::current();
    let mutation = request.operation == Operation::Submit;
    #[cfg(feature = "test-support")]
    let read_probe = config.read_probe.clone();
    let pending = reservation
        .submit(move |cancel| {
            let Request {
                operation,
                body,
                importer,
                replay,
                read_jobs,
            } = request;
            let raw = match &body {
                post::Body::Complete(v) => schema::Body::Complete(v),
                post::Body::More(v) => schema::Body::More(v),
            };
            // Body validation precedes stability and queue admission. Preserve its
            // error even if the runtime stops while decoding an invalid request.
            let input = super::request(operation, raw, limits).map_err(schema::Error::response)?;
            drop(body);
            let check = || {
                if cancel.cancelled()
                    || tokio::time::Instant::now() >= deadline
                    || !owner.status().ready
                {
                    Err(Response::unavailable(false))
                } else {
                    Ok(())
                }
            };
            check()?;
            // Unlike GET dispatch, the real Rosetta body schema runs in this
            // owned worker. Keep its failures before read-queue admission.
            let _read_lease = if !operation.update() {
                Some(executor.block_on(async {
                    let metrics = crate::http::jobs::metrics::Binding::for_parent(
                        &owner, crate::http::jobs::metrics::Queue::Read,
                    );
                    let waiting = crate::http::jobs::metrics::ask(&read_jobs, metrics.as_ref());
                    tokio::pin!(waiting);
                    let lease = loop {
                        tokio::select! {
                            result = &mut waiting => break result.map_err(crate::http::jobs::failure)?,
                            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => { check()?; }
                        }
                    };
                    check()?;
                    #[cfg(feature = "test-support")]
                    {
                        let observed = read_probe.after_admit();
                        tokio::pin!(observed);
                        loop {
                            tokio::select! {
                                _ = &mut observed => break,
                                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => { check()?; }
                            }
                        }
                        check()?;
                    }
                    Ok::<_, Response>(lease)
                })?)
            } else { None };
            if operation == Operation::Block {
                let check_owner=|| {
                    check()?;
                    if !pool::same_importer(&owner,importer.as_ref()) {return Err(Response::unavailable(false))}
                    Ok(())
                };
                check_owner()?;
                let replay=replay.ok_or_else(||Response::unavailable(false))?;
                let reservation=replay.reserve(deadline.saturating_duration_since(tokio::time::Instant::now()))?;
                let direct=Arc::new(std::sync::atomic::AtomicBool::new(false));
                let ticket=replay.submit_block(reservation,input,limits,direct.clone())?;
                let result=executor.block_on(async {
                    let waiting=ticket.wait_retained();tokio::pin!(waiting);
                    loop {tokio::select! {
                        result=&mut waiting=>break result.map_err(|e|block::admission_error(e,direct.load(std::sync::atomic::Ordering::Acquire))),
                        _=tokio::time::sleep(std::time::Duration::from_millis(10))=>{check_owner()?;}
                    }}
                });
                let (response,held)=match result {
                    Ok(mut receipt)=>{let response=block::response(&mut receipt);(response,Some(receipt))},
                    Err(response)=>(response,None),
                };
                check_owner()?;
                return Ok(Completed {response,pool_credits:None,replay:None,block:held,pool:None,importer,state_used:true,chain:None,mutation:false});
            }
            if matches!(operation, Operation::BlockTransaction | Operation::MempoolTransaction) {
                let replay = replay.ok_or_else(||Response::unavailable(false))?;
                let reservation = replay.reserve(deadline.saturating_duration_since(tokio::time::Instant::now()))?;
                let mut source = transactions::Live::new(owner.clone(),importer.clone(),cancel.clone(),deadline.into_std());
                let selected = transactions::select(operation,&input,&mut source);
                source.release_selection();
                source.check().map_err(transactions::Error::response)?;
                let mut held = None;
                let response = match selected {
                    Err(e) => e.response(),
                    Ok(selected) => {
                        let ticket = replay.submit_replay(reservation,selected.micro,selected.transactions,source.credits.take())?;
                        let result = executor.block_on(async {
                            let waiting = ticket.wait_retained();
                            tokio::pin!(waiting);
                            loop {
                                tokio::select! {
                                    result = &mut waiting => break result.map_err(transactions::admission_error),
                                    _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                                        check()?;
                                        source.check().map_err(transactions::Error::response)?;
                                    }
                                }
                            }
                        });
                        match result {
                            Err(response) => response,
                            Ok(mut receipt) => {
                                let response = transactions::response(&mut receipt);
                                held = Some(receipt);
                                response
                            }
                        }
                    }
                };
                let response = transactions::finish_response(operation,response,limits);
                check()?;
                source.check().map_err(transactions::Error::response)?;
                return Ok(Completed { response,pool_credits:source.credits,pool:source.pool,importer,state_used:source.state_used,chain:None,mutation:false,replay:held,block:None });
            }
            let _update_lease = if operation.update() {
                Some(executor.block_on(update_dispatch.acquire(check))?)
            } else { None };
            let update = if operation.update() {
                Some(
                    updates
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| Response::unavailable(!updates.is_closed()))?,
                )
            } else {
                None
            };
            if operation == Operation::Submit {
                let mut sink = submission::Live {
                    parent: owner,
                    cancel,
                    deadline: deadline.into_std(),
                };
                let response = match submission::execute(&input, limits.body_bytes, &mut sink) {
                    Ok((code, body)) => finish(operation, code, body, limits),
                    Err(response) => response,
                };
                drop(update);
                let mut completed = Completed::error(response);
                completed.mutation = true;
                return Ok(completed);
            }
            let mut source = pool::Live::new(
                owner.clone(),
                importer.clone(),
                cancel.clone(),
                deadline.into_std(),
            );
            let mut chain_fence = None;
            let result = if matches!(
                operation,
                Operation::NetworkStatus | Operation::AccountBalance
            ) {
                let mut state = chain::Live::new(
                    owner.clone(),
                    importer.clone(),
                    cancel.clone(),
                    deadline.into_std(),
                    executor,
                );
                let result = chain::execute(
                    operation,
                    &input,
                    owner.information.network.network_id(),
                    &mut state,
                );
                state.fence.check(&owner)?;
                chain_fence = Some(state.fence);
                result
            } else if matches!(operation, Operation::Metadata | Operation::Mempool) {
                pool::execute(operation, &input, limits.body_bytes, &mut source)
            } else {
                execute(
                    operation,
                    &input,
                    owner.information.network.network_id(),
                    &owner.information.build.version,
                    &owner.information.build.revision,
                    limits.body_bytes,
                )
            };
            drop(update);
            check()?;
            source.check()?;
            let response = match result {
                Ok((code, body)) => finish(operation, code, body, limits),
                Err(response) => response,
            };
            check()?;
            source.check()?;
            Ok(Completed {
                response,
                pool_credits: source.credits,
                pool: source.pool,
                importer,
                state_used: source.state_used,
                chain: chain_fence,
                mutation: false,
                replay: None,
                block: None,
            })
        })
        .map_err(post::cpu_error)?;
    let retained = tokio::time::timeout_at(deadline, pending.retained())
        .await
        .map_err(|_| {
            if mutation {
                Response::internal()
            } else {
                Response::unavailable(false)
            }
        })?
        .map_err(post::cpu_error)?;
    let value = match retained.value {
        Ok(mut completed) => {
            if !completed.mutation
                && (!parent.status().ready
                    || completed
                        .pool
                        .as_ref()
                        .is_some_and(|p| !pool::current(&parent, p))
                    || (completed.state_used
                        && !pool::same_importer(&parent, completed.importer.as_ref())))
            {
                completed.response = Response::unavailable(false);
            }
            if let Some(fence) = &completed.chain
                && let Err(response) = fence.check(&parent)
            {
                completed.response = response;
            }
            completed
        }
        Err(response) => Completed::error(response),
    };
    Ok(blocking::Retained {
        value,
        credits: retained.credits,
    })
}
