use super::*;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Options {
    pub strictly_follow_top: Option<bool>,
}
impl Options {
    pub fn strict(self) -> bool {
        self.strictly_follow_top.unwrap_or(false)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Start(Options),
    Stop,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Desired {
    pub enabled: bool,
    pub options: Options,
    // Recovery intent persists across replacement, independently of key work.
    // Explicit Stop clears it; a failed or already-running Start preserves it.
    pub resume_current: bool,
}
impl Desired {
    pub(super) fn after(self, command: Command, beneficiary: bool, recovery: bool) -> Self {
        match command {
            Command::Start(options) if !self.enabled && beneficiary => Self {
                enabled: true,
                options,
                resume_current: recovery,
            },
            Command::Stop => Self {
                enabled: false,
                resume_current: false,
                ..self
            },
            Command::Start(_) => self,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Closed,
    Busy,
    Sequence,
    ReceiptLost,
}
#[derive(Debug)]
pub struct Rejected {
    pub error: Error,
    pub command: Command,
}
#[derive(Debug)]
pub(in crate::chain::pow) struct Credit(pub(in crate::chain::pow) Arc<Mutex<usize>>);
impl Drop for Credit {
    fn drop(&mut self) {
        *lock(&self.0) -= 1;
    }
}
#[derive(Debug)]
pub struct Accepted {
    pub revision: u64,
    pub command: Command,
    pub desired: Desired,
    _credit: Credit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    pub enabled: bool,
    pub options: Options,
    pub leader: bool,
    pub observed_revision: u64,
    // Each successful explicit Stop emits this effect, including repeated
    // stops. Start effects are associated with actual mining work instead.
    pub stop_mining: bool,
}
#[derive(Debug)]
pub struct Completion {
    pub accepted: Arc<Accepted>,
    pub result: Result<Applied, super::Error>,
}
pub struct Ticket {
    accepted: Arc<Accepted>,
    result: watch::Receiver<Option<Arc<Completion>>>,
}
impl Ticket {
    pub fn accepted(&self) -> &Arc<Accepted> {
        &self.accepted
    }
    pub fn try_result(&self) -> Result<Option<Arc<Completion>>, Error> {
        let result = self.result.borrow();
        if let Some(value) = result.clone() {
            return Ok(Some(value));
        }
        self.result.has_changed().map_err(|_| Error::ReceiptLost)?;
        Ok(None)
    }
    pub async fn wait(mut self) -> Result<Arc<Completion>, Error> {
        loop {
            if let Some(value) = self.result.borrow().clone() {
                return Ok(value);
            }
            self.result
                .changed()
                .await
                .map_err(|_| Error::ReceiptLost)?;
        }
    }
}
pub(super) struct Request {
    pub accepted: Arc<Accepted>,
    reply: watch::Sender<Option<Arc<Completion>>>,
    finished: bool,
}
impl Request {
    pub fn complete(mut self, result: Result<Applied, super::Error>) -> Arc<Completion> {
        let completion = Arc::new(Completion {
            accepted: self.accepted.clone(),
            result,
        });
        self.reply.send_replace(Some(completion.clone()));
        self.finished = true;
        completion
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        if !self.finished {
            self.reply.send_replace(Some(Arc::new(Completion {
                accepted: self.accepted.clone(),
                result: Err(super::Error::Closed),
            })));
        }
    }
}
pub(super) enum Kind {
    Desired { desired: Desired, resume: bool },
    Explicit(Request),
    Stratum(Box<Stratum>),
    Register(Box<super::stratum::Register>),
    Consensus(super::consensus::Request),
    Import(Box<super::intake::Request>),
}
pub(super) struct Stratum {
    pub observation: crate::chain::pow::stratum::Observation,
    pub admitter: crate::chain::pow::stratum::Admitter,
    pub now: u64,
    pub candidate_revision: u64,
    pub claimed: bool,
}
impl Drop for Stratum {
    fn drop(&mut self) {
        // Only queued, undispatched work can be closed here. An accepted
        // importer ticket keeps its real result through producer retirement.
        self.observation.reject(crate::chain::Error::Closed);
    }
}
pub(super) struct Operation {
    pub revision: u64,
    pub after: u64,
    pub kind: Kind,
}
pub(super) struct Active {
    pub operation: Operation,
    pub stop: Option<generator::Ticket>,
}
impl Client {
    // Requests are ordered, unlike coalesced supervisor desired-state changes.
    // Queued, active, published and externally retained requests all consume
    // the same bounded credit. Dropping a ticket does not cancel its request.
    pub fn control(&self, command: Command) -> Result<Ticket, Rejected> {
        let reject = |error| Rejected { error, command };
        let mut s = lock(&self.0.state);
        if s.shutdown || !s.status.accepting || !s.status.activated {
            return Err(reject(Error::Closed));
        }
        let mut used = lock(&self.0.control_credits);
        if *used >= self.0.control_limit {
            return Err(reject(Error::Busy));
        }
        let revision = s
            .status
            .request_revision
            .checked_add(1)
            .ok_or_else(|| reject(Error::Sequence))?;
        let desired = Desired {
            enabled: s.status.requested_enabled,
            options: s.status.requested_options,
            resume_current: s.status.requested_resume_current,
        }
        .after(command, self.0.start_allowed, self.0.resume_current);
        *used += 1;
        drop(used);
        let accepted = Arc::new(Accepted {
            revision,
            command,
            desired,
            _credit: Credit(self.0.control_credits.clone()),
        });
        let (reply, result) = watch::channel(None);
        s.operations.push_back(Operation {
            revision,
            after: self.0.database.events().info().status.revision,
            kind: Kind::Explicit(Request {
                accepted: accepted.clone(),
                reply,
                finished: false,
            }),
        });
        s.status.request_revision = revision;
        s.status.requested_enabled = desired.enabled;
        s.status.requested_options = desired.options;
        s.status.requested_resume_current = desired.resume_current;
        s.status.controls_pending += 1;
        self.0.wake.notify_all();
        Ok(Ticket { accepted, result })
    }
    // An external key-work owner samples options at admission, after controls
    // have applied, instead of pinning them for the lifetime of prepared work.
    pub fn control_options(&self) -> Result<Option<Options>, super::Error> {
        let s = lock(&self.0.state);
        if s.shutdown || !s.status.running || !s.status.accepting {
            return Err(super::Error::Closed);
        }
        Ok((s.status.activated
            && !s.status.micro_active
            && !s.status.stratum_active
            && !s.status.local_key_active
            && s.status.controls_pending == 0
            && s.status.request_revision == s.status.applied_revision)
            .then_some(s.status.options))
    }
    pub fn submit_stratum(
        &self,
        admitter: &crate::chain::pow::stratum::Admitter,
        solution: &ae_stratum::candidate::Sealed,
        now: u64,
    ) -> Result<Option<crate::chain::pow::stratum::Admission>, super::Error> {
        if !admitter.uses_database(&self.0.database) {
            return Err(super::Error::Binding);
        }
        let mut s = lock(&self.0.state);
        if s.shutdown || !s.status.running || !s.status.accepting {
            return Err(super::Error::Closed);
        }
        if !s.status.activated
            || s.status.micro_active
            || s.status.stratum_active
            || s.status.local_key_active
            || s.status.controls_pending != 0
            || s.status.request_revision != s.status.applied_revision
        {
            return Ok(None);
        }
        // Serialize policy selection and bounded importer admission with
        // control acceptance. Prepared work does not pin old start options.
        let admission = admitter
            .submit(solution, now, s.status.options.strict())
            .map_err(super::Error::Admission)?;
        s.stratum = Some(admission.observe());
        s.status.stratum_active = true;
        self.0.wake.notify_all();
        Ok(Some(admission))
    }
}
