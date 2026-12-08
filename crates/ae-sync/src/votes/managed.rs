// Queue wrapping lives outside the vote mutation owner. These stages preserve
// one completed cache operation and one captured endpoint across actual call.
use super::*;
use ae_hyperchain::eoe::runtime;
use ae_mempool::hc_votes::admission::{Miss, Prepared};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

enum CacheResult {
    Ready(Prepared),
    Legacy(runtime::vote_admission::Preparation),
}
pub struct Preparation(Ticket<CacheResult>);
impl Preparation {
    pub async fn wait(self) -> Result<Prepared, Error> {
        match self.0.await? {
            CacheResult::Ready(value) => Ok(value),
            CacheResult::Legacy(mut request) => loop {
                if let Some(value) = request.try_reply().map_err(eoe::managed_error)? {
                    return Ok(value);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            },
        }
    }
}
enum ValidatedCall {
    Ready(PreparedCall),
    Legacy(Box<dyn eoe::ManagedValidation>),
}
pub struct Validation(Ticket<ValidatedCall>);
impl Validation {
    pub async fn wait(self) -> Result<PreparedCall, Error> {
        match self.0.await? {
            ValidatedCall::Ready(value) => Ok(value),
            ValidatedCall::Legacy(mut request) => loop {
                if let Some(call) = request.try_reply()? {
                    return Ok(PreparedCall {
                        submit: Box::new(move || {
                            call.submit()
                                .map(|call| Receipt::Legacy {
                                    call,
                                    timer: Box::pin(tokio::time::sleep(Duration::from_millis(1))),
                                })
                                .map_err(eoe::managed_error)
                        }),
                    });
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            },
        }
    }
}
// No Clone and no public constructor. The validated transaction, exact owner
// and publication reservation move together into the accepted mutation once.
pub struct PreparedCall {
    submit: Box<dyn FnOnce() -> Result<Receipt, Error> + Send>,
}
impl PreparedCall {
    pub fn submit(self) -> Result<Receipt, Error> {
        (self.submit)()
    }
}
pub enum Receipt {
    Owned(Ticket<policy::PushOutcome>),
    Legacy {
        call: runtime::Call,
        timer: Pin<Box<tokio::time::Sleep>>,
    },
}
impl Future for Receipt {
    type Output = Result<policy::PushOutcome, Error>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut *self {
            Self::Owned(ticket) => Pin::new(ticket).poll(cx),
            Self::Legacy { call, timer } => {
                // Always inspect the exact receipt first, including a final
                // non-waiting poll at callback expiry; the timer only wakes.
                match call.try_reply() {
                    Ok(Some(Ok(runtime::Applied::Admission(outcome)))) => {
                        return Poll::Ready(Ok(outcome));
                    }
                    Ok(Some(Ok(_))) => {
                        return Poll::Ready(Err(Error::UnknownReceipt(
                            eoe::ReceiptError::Unexpected,
                        )));
                    }
                    Ok(Some(Err(error))) => {
                        return Poll::Ready(Err(eoe::managed_error(
                            runtime::vote_admission::Error::Coordinator(error),
                        )));
                    }
                    Err(_) => {
                        return Poll::Ready(Err(Error::UnknownReceipt(eoe::ReceiptError::Closed)));
                    }
                    Ok(None) => (),
                }
                if timer.as_mut().poll(cx).is_ready() {
                    timer
                        .as_mut()
                        .reset(tokio::time::Instant::now() + Duration::from_millis(1));
                    let _ = timer.as_mut().poll(cx);
                }
                Poll::Pending
            }
        }
    }
}
impl Client {
    pub fn prepare_managed(
        &self,
        signed: Arc<Signed>,
        event: policy::Event,
    ) -> Result<Preparation, Error> {
        policy::admission_hash(&signed, self.config.pool)?;
        // admission_hash performs the existing bounded encoding check. The
        // prepare token repeats encoding inside the owner, never the cache.
        let weight = signed.encode().len().checked_add(128).ok_or(Fault::Busy)?;
        self.inner
            .submit(weight, move |s| match &s.pool {
                Pool::Shared(authority) => authority
                    .prepare_managed(signed, event)
                    .map(CacheResult::Legacy),
                _ => policy::admission::prepare(
                    signed,
                    event,
                    s.config.pool,
                    s.cache.as_ref().expect("owned cache"),
                )
                .map(CacheResult::Ready)
                .map_err(Error::Pool),
            })
            .map(Preparation)
    }
    pub fn validate_managed(&self, miss: Miss) -> Result<Validation, Error> {
        let weight = miss.encoded_bytes().checked_add(128).ok_or(Fault::Busy)?;
        let owner = self.inner.clone();
        let publications = self.publications.clone();
        self.inner
            .submit(weight, move |s| {
                if let Pool::Shared(authority) = &s.pool {
                    return authority.validate_managed(miss).map(ValidatedCall::Legacy);
                }
                let protocol = s.selected_protocol()?;
                let validated = miss.validate(&policy::Admission {
                    network: &s.network,
                    protocol,
                    consensus: ConsensusType::Pos,
                    limits: s.config.pool,
                })?;
                let hub = match &s.pool {
                    Pool::Independent(pool) => Some(pool.client()),
                    _ => None,
                };
                let reservation = if hub.is_none() {
                    Some(publications.reserve(weight)?)
                } else {
                    None
                };
                Ok(ValidatedCall::Ready(PreparedCall {
                    submit: Box::new(move || {
                        owner
                            .submit(weight, move |s| {
                                if let Some(hub) = hub {
                                    return hub
                                        .admit_prepared(validated)
                                        .map_err(independent::map_error);
                                }
                                let Pool::Local(pool) = &mut s.pool else {
                                    return Err(Fault::Configuration.into());
                                };
                                let (outcome, signed, event) =
                                    pool.push_validated(validated, s.config.pool)?;
                                if matches!(outcome, policy::PushOutcome::Accepted { .. }) {
                                    reservation
                                        .expect("reserved local publication")
                                        .send(signed, event);
                                }
                                Ok(outcome)
                            })
                            .map(Receipt::Owned)
                    }),
                }))
            })
            .map(Validation)
    }
}
