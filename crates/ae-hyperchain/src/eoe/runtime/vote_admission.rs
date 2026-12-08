// Managed legacy/local vote calls have a cache stage, then post-grant selected
// preflight, then one exact-generation accepted mutation. No stage is replayed.
use super::*;
use ae_mempool::hc_votes::admission::{Miss, Prepared, Validated};

pub struct PrepareRequest {
    pub(super) signed: Arc<SignedTransaction<Transaction>>,
    pub(super) event: hc_votes::Event,
    pub(super) reply: SyncSender<Result<Prepared, coordinator::Error>>,
}
pub struct ValidateRequest {
    pub(super) miss: Miss,
    pub(super) reply: SyncSender<Result<Validated, coordinator::Error>>,
}
pub struct Admission {
    pub(super) validated: Validated,
    pub(super) incarnation: Arc<client::Control>,
}
#[derive(Debug)]
pub enum Error {
    Call(CallError),
    Coordinator(coordinator::Error),
    Refused,
    Unexpected,
}
struct Response<T> {
    call: Call,
    acknowledged: bool,
    receiver: Receiver<Result<T, coordinator::Error>>,
}
impl<T> Response<T> {
    fn poll(&mut self) -> Result<Option<T>, Error> {
        if !self.acknowledged {
            match self.call.try_reply().map_err(Error::Call)? {
                None => return Ok(None),
                Some(Ok(Applied::Unit)) => self.acknowledged = true,
                Some(Ok(_)) => return Err(Error::Unexpected),
                Some(Err(error)) => return Err(Error::Coordinator(error)),
            }
        }
        match self.receiver.try_recv() {
            Ok(result) => result.map(Some).map_err(Error::Coordinator),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(Error::Call(CallError::Closed)),
        }
    }
}
pub struct Preparation(Response<Prepared>);
impl Preparation {
    pub fn try_reply(&mut self) -> Result<Option<Prepared>, Error> {
        self.0.poll()
    }
}
pub struct Validation<A, C> {
    response: Response<Validated>,
    client: Client<A, C>,
}
// Only a successful Validation can construct this private token/endpoint pair.
// The one response slot is reserved by Client::call in the same admission gate
// that accepts its exact command, before the mutation can run.
pub struct PreparedCall {
    submit: Box<dyn FnOnce() -> Result<Call, Error> + Send>,
}
impl PreparedCall {
    pub fn submit(self) -> Result<Call, Error> {
        (self.submit)()
    }
}
impl<A: 'static, C: 'static> Validation<A, C>
where
    Client<A, C>: Send,
{
    pub fn try_reply(&mut self) -> Result<Option<PreparedCall>, Error> {
        let Some(validated) = self.response.poll()? else {
            return Ok(None);
        };
        let client = self.client.clone();
        Ok(Some(PreparedCall {
            submit: Box::new(move || {
                let admission = Admission {
                    validated,
                    incarnation: client.control.clone(),
                };
                client
                    .call(Command::AdmitVote(admission))
                    .map_err(|_| Error::Refused)
            }),
        }))
    }
}
impl<A, C> Client<A, C> {
    pub fn prepare_vote(
        &self,
        signed: Arc<SignedTransaction<Transaction>>,
        event: hc_votes::Event,
    ) -> Result<Preparation, Error> {
        let (reply, receiver) = mpsc::sync_channel(1);
        let call = self
            .call(Command::PrepareVote(PrepareRequest {
                signed,
                event,
                reply,
            }))
            .map_err(|_| Error::Refused)?;
        Ok(Preparation(Response {
            call,
            acknowledged: false,
            receiver,
        }))
    }
    pub fn validate_vote(&self, miss: Miss) -> Result<Validation<A, C>, Error> {
        let (reply, receiver) = mpsc::sync_channel(1);
        let call = self
            .call(Command::ValidateVote(ValidateRequest { miss, reply }))
            .map_err(|_| Error::Refused)?;
        Ok(Validation {
            response: Response {
                call,
                acknowledged: false,
                receiver,
            },
            client: self.clone(),
        })
    }
}
