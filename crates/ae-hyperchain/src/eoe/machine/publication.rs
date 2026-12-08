// Shared publication boundaries for immediate and managed EOE callbacks.
// A frame owns only one child Machine, never a Coordinator or LocalHost.
use super::*;

#[derive(Clone, Copy)]
pub(super) enum AfterVotes {
    Negotiated,
    CheckMajority,
}
#[derive(Clone, Copy)]
pub(super) enum Tail {
    Proposal,
    Votes(AfterVotes),
    Commits,
}
pub(super) enum Segment<R> {
    Complete(Transition<R>),
    Publish {
        batch: Vec<SignedTransaction<Transaction>>,
        tail: Tail,
    },
}

pub(super) fn drive_immediate<H: Host>(
    machine: &mut Machine,
    mut segment: Segment<H::Finalized>,
    host: &mut H,
    order: &impl MapOrder,
    limits: Limits,
) -> Result<Transition<H::Finalized>, StepError<H::Error>> {
    loop {
        match segment {
            Segment::Complete(transition) => return Ok(transition),
            Segment::Publish { mut batch, tail } => {
                let mut accepted = true;
                while let Some(signed) = batch.pop() {
                    accepted = host.publish(signed).map_err(StepError::Host)?;
                    // A returned false matters only for Proposal. The vote
                    // and commit batches preserve the original foreach rule.
                }
                segment = machine.publication_tail(tail, accepted, host, order, limits)?;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ordinal(u64);
impl Ordinal {
    pub fn value(self) -> u64 {
        self.0
    }
}
pub struct Publication {
    pub ordinal: Ordinal,
    pub signed: SignedTransaction<Transaction>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptError {
    NotWaiting,
    AlreadyWaiting,
    DifferentOrdinal,
    Stopped,
    Exhausted,
}

// No Clone: a submitted publication has one matching response slot. Runtime
// incarnation/child generation fencing and retained-byte ownership surround
// this frame in the managed runtime; an ordinal alone is not a global ID.
pub struct Frame<R> {
    machine: Machine,
    segment: Option<Segment<R>>,
    limits: Limits,
    machine_bytes: usize,
    batch_bytes: usize,
    next: u64,
    waiting: Option<Ordinal>,
    completed: u64,
    stopped: bool,
}
impl<R> Frame<R> {
    pub fn begin<H: Host<Finalized = R>>(
        mut machine: Machine,
        event: Event<H::View>,
        host: &mut H,
        order: &impl MapOrder,
        limits: Limits,
    ) -> Result<Self, StepError<H::Error>> {
        machine.check_limits(limits)?;
        Machine::check_event(&event, limits)?;
        let segment = machine.handle(event, host, order, limits)?;
        let mut frame = Self {
            machine,
            segment: Some(segment),
            limits,
            machine_bytes: 0,
            batch_bytes: 0,
            next: 0,
            waiting: None,
            completed: 0,
            stopped: false,
        };
        frame.empty_batches(host, order)?;
        frame.account_segment()?;
        Ok(frame)
    }
    fn empty_batches<H: Host<Finalized = R>>(
        &mut self,
        host: &mut H,
        order: &impl MapOrder,
    ) -> Result<(), StepError<H::Error>> {
        loop {
            match self.segment.as_ref().expect("owned segment") {
                Segment::Complete(_) => {
                    return self.machine.check_limits(self.limits).map_err(Into::into);
                }
                Segment::Publish { batch, .. } if !batch.is_empty() => return Ok(()),
                _ => {}
            }
            let Segment::Publish { tail, .. } = self.segment.take().unwrap() else {
                unreachable!("empty publication batch")
            };
            self.segment =
                Some(
                    self.machine
                        .publication_tail(tail, true, host, order, self.limits)?,
                );
        }
    }
    // Machine/batch contents change only at a synchronous segment boundary.
    // Cache their logical retained sizes once, rather than traversing the
    // remaining batch and unchanged Machine on every publication receipt.
    fn account_segment(&mut self) -> Result<(), Failure> {
        self.machine_bytes = self.machine.retained_bytes(self.limits)?;
        let mut batch = Budget::new(self.limits);
        if let Some(Segment::Publish { batch: signed, .. }) = &self.segment {
            for value in signed {
                batch.signed(value)?;
            }
        }
        self.batch_bytes = batch.bytes;
        Ok(())
    }
    // This is retained ownership accounting, not a new work budget spanning
    // callback batches. Each signed batch was completely constructed under
    // its original independent Budget before it became a Segment.
    pub fn retained_bytes(
        &self,
        finalized_size: impl Fn(&R) -> Result<usize, Failure>,
    ) -> Result<usize, Failure> {
        let mut bytes = self.machine_bytes;
        let add = |total: &mut usize, n: usize| -> Result<(), Failure> {
            *total = total.checked_add(n).ok_or(Failure::ResourceLimit)?;
            Ok(())
        };
        add(&mut bytes, std::mem::size_of::<Self>())?;
        match &self.segment {
            Some(Segment::Publish { batch, .. }) => {
                add(&mut bytes, self.batch_bytes)?;
                add(
                    &mut bytes,
                    batch
                        .capacity()
                        .checked_mul(std::mem::size_of::<SignedTransaction<Transaction>>())
                        .ok_or(Failure::ResourceLimit)?,
                )?;
            }
            Some(Segment::Complete(transition)) => {
                if let Some((duration, _)) = &transition.timeout {
                    add(&mut bytes, duration.as_bytes().len())?;
                }
                add(
                    &mut bytes,
                    transition
                        .replies
                        .capacity()
                        .checked_mul(std::mem::size_of::<(u64, Reply<R>)>())
                        .ok_or(Failure::ResourceLimit)?,
                )?;
                for (_, reply) in &transition.replies {
                    if let Reply::Finalized(value) = reply {
                        add(&mut bytes, finalized_size(value)?)?;
                    }
                }
            }
            None => (),
        }
        Ok(bytes)
    }
    pub fn limits(&self) -> Limits {
        self.limits
    }
    pub fn completed_publications(&self) -> u64 {
        self.completed
    }
    pub fn pending_publications(&self) -> usize {
        match &self.segment {
            Some(Segment::Publish { batch, .. }) => {
                batch.len() + usize::from(self.waiting.is_some())
            }
            _ => 0,
        }
    }
    pub fn waiting(&self) -> Option<Ordinal> {
        self.waiting
    }
    pub fn stop(&mut self) {
        // A terminal disposition explicitly retires the callback. An unknown
        // operation with a still-owned receipt may instead remain Waiting;
        // only that exact ordinal can resolve it, never a repeated publish.
        self.stopped = true;
    }
    pub fn take_publication(&mut self) -> Result<Option<Publication>, ReceiptError> {
        if self.stopped {
            return Err(ReceiptError::Stopped);
        }
        if self.waiting.is_some() {
            return Err(ReceiptError::AlreadyWaiting);
        }
        let Some(Segment::Publish { batch, .. }) = self.segment.as_mut() else {
            return Ok(None);
        };
        let next = self.next.checked_add(1).ok_or(ReceiptError::Exhausted)?;
        let mut weight = Budget::new(self.limits);
        weight
            .signed(batch.last().expect("nonempty publication batch"))
            .map_err(|_| ReceiptError::Stopped)?;
        let remaining = self
            .batch_bytes
            .checked_sub(weight.bytes)
            .ok_or(ReceiptError::Stopped)?;
        let signed = batch.pop().expect("empty batches completed synchronously");
        self.batch_bytes = remaining;
        self.next = next;
        let ordinal = Ordinal(next);
        self.waiting = Some(ordinal);
        Ok(Some(Publication { ordinal, signed }))
    }
    pub fn resume<H: Host<Finalized = R>>(
        &mut self,
        ordinal: Ordinal,
        accepted: bool,
        host: &mut H,
        order: &impl MapOrder,
    ) -> Result<Result<(), ReceiptError>, StepError<H::Error>> {
        if self.stopped {
            return Ok(Err(ReceiptError::Stopped));
        }
        let Some(waiting) = self.waiting else {
            return Ok(Err(ReceiptError::NotWaiting));
        };
        if waiting != ordinal {
            return Ok(Err(ReceiptError::DifferentOrdinal));
        }
        self.waiting = None;
        self.completed += 1;
        let Some(Segment::Publish { batch, .. }) = self.segment.as_ref() else {
            unreachable!("receipt belongs to a publication")
        };
        if batch.is_empty() {
            // A failed pure tail is terminal for this frame. Its acknowledged
            // prefix is preserved; no old event or publication is replayed.
            self.stopped = true;
            let Segment::Publish { tail, .. } = self.segment.take().unwrap() else {
                unreachable!("publication tail")
            };
            self.segment =
                Some(
                    self.machine
                        .publication_tail(tail, accepted, host, order, self.limits)?,
                );
            self.empty_batches(host, order)?;
            self.account_segment()?;
            self.stopped = false;
        }
        Ok(Ok(()))
    }
    pub fn is_complete(&self) -> bool {
        !self.stopped
            && self.waiting.is_none()
            && matches!(self.segment, Some(Segment::Complete(_)))
    }
    // An incomplete finish returns the exact owned frame. Boxing would add
    // a new allocation to this retained-ownership return path.
    #[allow(clippy::result_large_err)]
    pub fn finish(self) -> Result<(Machine, Transition<R>), Self> {
        if !self.is_complete() {
            return Err(self);
        }
        let Some(Segment::Complete(transition)) = self.segment else {
            unreachable!("complete frame")
        };
        Ok((self.machine, transition))
    }
}
