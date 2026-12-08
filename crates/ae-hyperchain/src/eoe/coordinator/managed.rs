// Managed callbacks transfer one queued input into a detached child frame.
// The live Coordinator, pool and sibling are never retained by that frame.
use super::*;
use crate::eoe::publication::{self, Frame};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug)]
struct BudgetState {
    maximum: usize,
    used: AtomicUsize,
}
// Share this owner across runtime replacements. Retired reports still hold
// their original credit, so replacement cannot reset the retained allowance.
#[derive(Debug, Clone)]
pub struct Capacity(Arc<BudgetState>);
impl Capacity {
    pub fn new(config: Config) -> Result<Self, Error> {
        if config.maximum_queued_bytes == 0 {
            return Err(Error::ResourceLimit);
        }
        Ok(Self(Arc::new(BudgetState {
            maximum: config.maximum_queued_bytes,
            used: AtomicUsize::new(0),
        })))
    }
    pub fn used(&self) -> usize {
        self.0.used.load(Ordering::Acquire)
    }
    pub fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub fn maximum(&self) -> usize {
        self.0.maximum
    }
    fn reserve(&self, bytes: usize, queued: usize, maximum: usize) -> Result<Credit, Error> {
        self.0
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|n| {
                    n.checked_add(queued)
                        .is_some_and(|total| total <= maximum.min(self.maximum()))
                })
            })
            .map_err(|_| Error::ResourceLimit)?;
        Ok(Credit {
            capacity: self.clone(),
            bytes,
        })
    }
}
#[derive(Debug)]
struct Credit {
    capacity: Capacity,
    bytes: usize,
}
impl Drop for Credit {
    fn drop(&mut self) {
        self.capacity.0.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
impl Credit {
    fn split(&mut self, bytes: usize) -> Result<Self, publication::ReceiptError> {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or(publication::ReceiptError::Stopped)?;
        // Transfer ownership without changing the shared charged total.
        Ok(Self {
            capacity: self.capacity.clone(),
            bytes,
        })
    }
    fn resize(&mut self, bytes: usize, queued: usize, maximum: usize) -> Result<(), Error> {
        if bytes > self.bytes {
            let mut added = self.capacity.reserve(bytes - self.bytes, queued, maximum)?;
            added.bytes = 0; // transfer the charge; still drop its Arc normally
        } else {
            self.capacity
                .0
                .used
                .fetch_sub(self.bytes - bytes, Ordering::AcqRel);
        }
        self.bytes = bytes;
        Ok(())
    }
}
#[derive(Debug, Clone)]
pub struct EffectId {
    incarnation: Arc<()>,
    mode: Mode,
    generation: u64,
    callback: u64,
    publication: publication::Ordinal,
}
impl PartialEq for EffectId {
    fn eq(&self, rhs: &Self) -> bool {
        Arc::ptr_eq(&self.incarnation, &rhs.incarnation)
            && self.mode == rhs.mode
            && self.generation == rhs.generation
            && self.callback == rhs.callback
            && self.publication == rhs.publication
    }
}
impl Eq for EffectId {}
impl EffectId {
    pub fn mode(&self) -> Mode {
        self.mode
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn callback(&self) -> u64 {
        self.callback
    }
    pub fn publication(&self) -> u64 {
        self.publication.value()
    }
}
pub struct Publication {
    pub id: EffectId,
    pub signed: Arc<SignedTransaction<Transaction>>,
    // The adapter retains this credit through the exact accepted receipt,
    // even if callback timeout/retirement drops the original child frame.
    _credit: Credit,
}
impl Publication {
    // The shared frame credit follows this payload into the accepted callback.
    // An adapter may use the already-checked bound without encoding it again.
    pub fn retained_bytes(&self) -> usize {
        self._credit.bytes
    }
}
const PUBLICATION_OVERHEAD: usize = 128
    + std::mem::size_of::<Publication>()
    + std::mem::size_of::<SignedTransaction<Transaction>>();
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    FailedKnown,
    Unknown,
    ResourceLimit,
    Retired,
}
#[derive(Debug)]
pub struct Report {
    pub mode: Mode,
    pub generation: u64,
    pub callback: u64,
    pub completed: u64,
    pub waiting: Option<EffectId>,
    pub disposition: Disposition,
    _credit: Credit,
}
struct Callback<A, C> {
    input: Queued<A, C>,
    old_state: State,
    number: u64,
    frame: Frame<Finalized>,
    extra: Credit,
    terminal: Credit,
}
pub(in crate::eoe) struct Owner<A = MemoryStore, C = MemoryStore> {
    capacity: Capacity,
    response_bytes: usize,
    incarnation: Arc<()>,
    sequence: u64,
    callbacks: [Option<Callback<A, C>>; 2],
    blocked: [Option<u64>; 2],
    reports: VecDeque<Report>,
}
impl<A: NodeReader + Clone, C: NodeReader + Clone> Owner<A, C> {
    pub(in crate::eoe) fn new(
        service: &mut Coordinator<A, C>,
        capacity: Capacity,
        response_bytes: usize,
    ) -> Result<Self, Error> {
        if service.continuation_budget.is_some()
            || capacity.maximum() != service.config.maximum_queued_bytes
        {
            return Err(Error::ResourceLimit);
        }
        service.continuation_budget = Some(capacity.clone());
        Ok(Self {
            capacity,
            response_bytes,
            incarnation: Arc::new(()),
            sequence: 0,
            callbacks: [None, None],
            blocked: [None, None],
            reports: VecDeque::with_capacity(2),
        })
    }
    pub(in crate::eoe) fn pending(&self) -> usize {
        self.callbacks.iter().flatten().count()
    }
    pub(in crate::eoe) fn pop_report(&mut self) -> Option<Report> {
        self.reports.pop_front()
    }
    fn available(&self, service: &Coordinator<A, C>, mode: Mode) -> bool {
        let i = index(mode);
        self.callbacks[i].is_none() && self.blocked[i] != Some(service.generations[i])
    }
    pub(in crate::eoe) fn runnable(&self, service: &Coordinator<A, C>) -> bool {
        self.reports.len() + self.pending() < 2
            && service
                .queue
                .iter()
                .any(|q| self.available(service, q.mode))
    }
    // One synchronous preparation segment. The original input's byte charge
    // stays in queued_bytes when removed; only its ownership moves. The frame
    // owns a distinct Machine/event copy, charged separately before yielding.
    pub(in crate::eoe) fn begin(
        &mut self,
        service: &mut Coordinator<A, C>,
        order: &impl MapOrder,
    ) -> Result<bool, Error> {
        if service.stopped {
            return Err(Error::Stopped);
        }
        if !self.runnable(service) {
            return Ok(false);
        }
        let position = service
            .queue
            .iter()
            .position(|q| self.available(service, q.mode))
            .expect("runnable child");
        let q = &service.queue[position];
        let i = index(q.mode);
        if q.generation != service.generations[i]
            || q.timer.is_some_and(|t| t != service.timer_generations[i])
        {
            let q = service.queue.remove(position).unwrap();
            service.queued_bytes -= q.bytes;
            return Ok(true);
        }
        let number = self.sequence.checked_add(1).ok_or(Error::ResourceLimit)?;
        // A terminal record is guaranteed before signing, publication or any
        // other callback work. Later refusal consumes this same reservation.
        let terminal = self.capacity.reserve(
            std::mem::size_of::<Report>(),
            service.queued_bytes,
            service.config.maximum_queued_bytes,
        )?;
        let initial = service.children[i]
            .retained_bytes(service.config.machine)
            .map_err(|e| Error::Step(StepError::Core(e)))?
            .checked_add(q.bytes)
            .and_then(|n| n.checked_add(std::mem::size_of::<Callback<A, C>>()))
            .ok_or(Error::ResourceLimit)?;
        let mut extra = self.capacity.reserve(
            initial,
            service.queued_bytes,
            service.config.maximum_queued_bytes,
        )?;
        let old_state = service.children[i].state();
        let frame = service.transact(|next| {
            let q = &next.queue[position];
            let frame = Frame::begin(
                next.children[i].clone(),
                q.event.clone(),
                &mut next.host,
                order,
                next.config.machine,
            )
            .map_err(Error::Step)?;
            // No vote has been submitted yet. A retention refusal rolls back
            // staged host effects and leaves the original input at its place.
            extra.resize(
                frame_bytes(&frame, self.response_bytes)?,
                next.queued_bytes,
                next.config.maximum_queued_bytes,
            )?;
            Ok(frame)
        })?;
        let input = service.queue.remove(position).expect("prepared input");
        self.sequence = number;
        self.callbacks[i] = Some(Callback {
            input,
            old_state,
            number,
            frame,
            extra,
            terminal,
        });
        Ok(true)
    }
    pub(in crate::eoe) fn take_publication(
        &mut self,
        mode: Mode,
    ) -> Result<Option<Publication>, publication::ReceiptError> {
        let Some(callback) = &mut self.callbacks[index(mode)] else {
            return Ok(None);
        };
        let before = frame_bytes(&callback.frame, self.response_bytes)
            .map_err(|_| publication::ReceiptError::Stopped)?;
        let Some(publication) = callback.frame.take_publication()? else {
            return Ok(None);
        };
        let after = frame_bytes(&callback.frame, self.response_bytes)
            .map_err(|_| publication::ReceiptError::Stopped)?;
        let bytes = before
            .checked_sub(after)
            .and_then(|n| n.checked_add(PUBLICATION_OVERHEAD))
            .and_then(|n| n.checked_add(self.response_bytes))
            .ok_or(publication::ReceiptError::Stopped)?;
        let credit = callback.extra.split(bytes)?;
        Ok(Some(Publication {
            id: EffectId {
                incarnation: self.incarnation.clone(),
                mode,
                generation: callback.input.generation,
                callback: callback.number,
                publication: publication.ordinal,
            },
            signed: Arc::new(publication.signed),
            _credit: credit,
        }))
    }
    pub(in crate::eoe) fn waiting(&self, mode: Mode) -> Option<EffectId> {
        let c = self.callbacks[index(mode)].as_ref()?;
        Some(EffectId {
            incarnation: self.incarnation.clone(),
            mode,
            generation: c.input.generation,
            callback: c.number,
            publication: c.frame.waiting()?,
        })
    }
    pub(in crate::eoe) fn complete(
        &mut self,
        service: &mut Coordinator<A, C>,
        id: &EffectId,
        accepted: bool,
        order: &impl MapOrder,
    ) -> Result<(), Error> {
        if self.waiting(id.mode).as_ref() != Some(id) {
            return Err(Error::Stopped);
        }
        let i = index(id.mode);
        if service.generations[i] != id.generation {
            self.retire(service, id.mode, Disposition::Retired);
            return Err(Error::Stopped);
        }
        let c = self.callbacks[i].as_mut().expect("matched callback");
        // Only finite synchronous host work is staged here. Neither this clone
        // nor a database guard survives the return to the runtime loop.
        let result = service.transact(|next| {
            c.frame
                .resume(id.publication, accepted, &mut next.host, order)
                .map_err(Error::Step)?
                .map_err(|_| Error::Stopped)
        });
        if let Err(error) = result {
            self.retire(service, id.mode, Disposition::FailedKnown);
            return Err(error);
        }
        let needed = frame_bytes(&c.frame, self.response_bytes);
        let resized = needed.and_then(|n| {
            c.extra
                .resize(n, service.queued_bytes, service.config.maximum_queued_bytes)
        });
        if let Err(error) = resized {
            self.retire(service, id.mode, Disposition::ResourceLimit);
            return Err(error);
        }
        Ok(())
    }
    pub(in crate::eoe) fn finish(
        &mut self,
        service: &mut Coordinator<A, C>,
        mode: Mode,
        now: u64,
    ) -> Result<bool, Error> {
        let i = index(mode);
        if self.callbacks[i]
            .as_ref()
            .is_none_or(|c| !c.frame.is_complete())
        {
            return Ok(false);
        }
        let c = self.callbacks[i].take().unwrap();
        let Callback {
            input,
            old_state,
            number,
            frame,
            extra,
            terminal,
        } = c;
        let completed = frame.completed_publications();
        let (machine, transition) = frame
            .finish()
            .unwrap_or_else(|_| unreachable!("complete frame"));
        let result = service.transact(|next| {
            if next.generations[i] != input.generation {
                return Err(Error::Stopped);
            }
            next.clock(now)?;
            next.children[i] = machine;
            next.complete_transition(mode, old_state, transition)
        });
        service.queued_bytes -= input.bytes;
        drop(extra);
        if result.is_err() {
            self.blocked[i] = Some(input.generation);
            self.reports.push_back(Report {
                mode,
                generation: input.generation,
                callback: number,
                completed,
                waiting: None,
                disposition: Disposition::FailedKnown,
                _credit: terminal,
            });
        }
        result.map(|_| true)
    }
    pub(in crate::eoe) fn retire(
        &mut self,
        service: &mut Coordinator<A, C>,
        mode: Mode,
        disposition: Disposition,
    ) {
        let waiting = self.waiting(mode);
        let Some(c) = self.callbacks[index(mode)].take() else {
            return;
        };
        self.blocked[index(mode)] = Some(c.input.generation);
        service.queued_bytes -= c.input.bytes;
        self.reports.push_back(Report {
            mode,
            generation: c.input.generation,
            callback: c.number,
            completed: c.frame.completed_publications(),
            waiting,
            disposition,
            _credit: c.terminal,
        });
        // Dropping the frame never repeats its input or redirects a publication.
    }
    pub(in crate::eoe) fn retire_all(&mut self, service: &mut Coordinator<A, C>) {
        for mode in [Mode::Length, Mode::Fork] {
            self.retire(service, mode, Disposition::Retired);
        }
    }
}
fn frame_bytes(frame: &Frame<Finalized>, response_bytes: usize) -> Result<usize, Error> {
    frame
        .retained_bytes(|value| match value {
            Finalized::Signed(signed) => {
                let mut b = Budget::new(frame.limits());
                b.signed(signed)?;
                Ok(b.bytes)
            }
            _ => Ok(0),
        })
        .map_err(|e| Error::Step(StepError::Core(e)))?
        .checked_add(PUBLICATION_OVERHEAD)
        .and_then(|n| n.checked_add(response_bytes))
        .ok_or(Error::ResourceLimit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_crypto::Ed25519SecretKey;
    use ae_protocol::{ConsensusType, NetworkProfile};

    fn order() -> ae_vm_fate::maps::order::Otp26 {
        use ae_vm_fate::{
            Limits,
            maps::order::{Atom, Mixing, Otp26, WordSize},
            value::Value,
        };
        // Reuse the retained native fixture's actual atom indices and build
        // fingerprint; no invented map-order profile enters this unit case.
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/erlang_hc_coordinator.json"
        ))
        .unwrap();
        let profile = &fixture["root"]["profile"];
        assert_eq!(profile["word_size"], 64);
        let index = profile["atoms"]["$ref"].as_u64().unwrap() as usize;
        let atoms: BTreeMap<_, _> = fixture["values"][index]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    Atom::from_name(row[0].as_str().unwrap()).unwrap(),
                    u32::try_from(row[1].as_u64().unwrap()).unwrap(),
                )
            })
            .collect();
        let mut candidates = [Mixing::Jenkins, Mixing::Crc32c]
            .into_iter()
            .map(|mix| Otp26::new(WordSize::Bits64, mix, atoms.clone()).unwrap())
            .filter(|p| {
                u64::from(
                    p.hash(&Value::Integer(0.into()), Limits::default())
                        .unwrap(),
                ) == profile["hash_zero"].as_u64().unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(candidates.len(), 1);
        candidates.pop().unwrap()
    }

    #[test]
    fn terminal_and_transferred_publication_credits_share_one_unchanged_limit() {
        let key = |n: u8| Ed25519SecretKey::from_seed(&[n; 32]);
        let network = NetworkProfile::mainnet();
        let host = LocalHost::<MemoryStore, MemoryStore>::new(
            crate::eoe::local_host::Config {
                network: network.clone(),
                election_contract: [1; 32],
                parent_epoch_length: 5.into(),
                parent_start_height: 1.into(),
                limits: Default::default(),
            },
            SelectedTip {
                trees: None,
                protocol: network.protocol_at(0).unwrap(),
                consensus: ConsensusType::Pos,
            },
            [(key(12).public_key(), key(12))].into(),
        );
        let config = Config::default();
        let mut service = Coordinator::new(host, 10000.into(), config);
        let capacity = Capacity::new(config).unwrap();
        let mut owner = Owner::new(&mut service, capacity.clone(), 4096).unwrap();
        let negotiation = Negotiation {
            epoch: 7.into(),
            height: 50.into(),
            hash: vec![9; 32],
            leader: key(12).public_key(),
            validators: [
                (key(12).public_key(), 4.into()),
                (key(13).public_key(), 3.into()),
                (key(14).public_key(), 3.into()),
            ]
            .into(),
            seed: Some(vec![8; 32]),
            current_length: 10.into(),
        };
        service.negotiate(negotiation.clone()).unwrap();
        let queued = service.queued_bytes;
        let before = service.snapshot();
        service.set_config(Config {
            maximum_queued_bytes: queued + std::mem::size_of::<Report>() - 1,
            ..config
        });
        let order = order();
        assert!(matches!(
            owner.begin(&mut service, &order),
            Err(Error::ResourceLimit)
        ));
        assert_eq!(capacity.used(), 0);
        assert_eq!(service.queued_bytes, queued);
        let after = service.snapshot();
        assert_eq!(after.generations, before.generations);
        assert_eq!(after.queued_events, before.queued_events);
        assert_eq!(after.pending_requests, before.pending_requests);
        assert_eq!(after.pool, before.pool);
        assert_eq!(after.stopped, before.stopped);
        assert_eq!(service.host.pool().unwrap().len(), 0);
        service.set_config(config);
        assert!(owner.begin(&mut service, &order).unwrap());
        assert_eq!(
            service.queued_bytes, queued,
            "original input never became uncharged"
        );
        let all = capacity.used();
        let publication = owner.take_publication(Mode::Length).unwrap().unwrap();
        let transferred = publication.retained_bytes();
        assert!(transferred >= 4096 + PUBLICATION_OVERHEAD);
        assert_eq!(
            capacity.used(),
            all,
            "transfer has no zero-credit gap or double charge"
        );
        owner.retire(&mut service, Mode::Length, Disposition::Unknown);
        let report = owner.pop_report().unwrap();
        assert_eq!(report.completed, 0);
        assert_eq!(report.disposition, Disposition::Unknown);
        assert_eq!(report.waiting.as_ref(), Some(&publication.id));
        assert_eq!(capacity.used(), transferred + std::mem::size_of::<Report>());
        drop(report);
        assert_eq!(capacity.used(), transferred);
        let stale = publication.id.clone();
        drop(publication);
        assert_eq!(capacity.used(), 0);
        assert!(owner.begin(&mut service, &order).unwrap());
        let sibling = owner.take_publication(Mode::Fork).unwrap().unwrap();
        assert!(matches!(
            owner.complete(&mut service, &stale, true, &order),
            Err(Error::Stopped)
        ));
        assert_eq!(owner.waiting(Mode::Fork).as_ref(), Some(&sibling.id));
        assert_eq!(service.timers, [None, None]);
        // A controlled receipt for the sibling installs only its own state;
        // its timeout begins at completion, not the original enqueue time.
        owner
            .complete(&mut service, &sibling.id, true, &order)
            .unwrap();
        drop(sibling);
        assert!(owner.finish(&mut service, Mode::Fork, 7000).unwrap());
        assert_eq!(service.timers[index(Mode::Fork)].unwrap().due, 17000);
        assert!(service.timers[index(Mode::Length)].is_none());
        assert_eq!(service.machine(Mode::Fork).state(), State::Proposal);
        assert_eq!(capacity.used(), 0);
        // Raising a live Coordinator setting cannot reset the original shared
        // owner's ceiling while old callbacks/receipts still own its credits.
        let held = capacity
            .reserve(capacity.maximum(), 0, capacity.maximum())
            .unwrap();
        service.set_config(Config {
            maximum_queued_bytes: usize::MAX,
            ..config
        });
        assert!(matches!(
            service.negotiate(negotiation),
            Err(Error::ResourceLimit)
        ));
        assert_eq!(capacity.used(), capacity.maximum());
        drop(held);
        owner.retire_all(&mut service);
        assert_eq!(capacity.used(), 0);
    }

    #[test]
    fn immediate_driving_cannot_mutate_a_live_managed_frame_or_erase_its_input_charge() {
        let key = |n: u8| Ed25519SecretKey::from_seed(&[n; 32]);
        let network = NetworkProfile::mainnet();
        let host = LocalHost::<MemoryStore, MemoryStore>::new(
            crate::eoe::local_host::Config {
                network: network.clone(),
                election_contract: [1; 32],
                parent_epoch_length: 5.into(),
                parent_start_height: 1.into(),
                limits: Default::default(),
            },
            SelectedTip {
                trees: None,
                protocol: network.protocol_at(0).unwrap(),
                consensus: ConsensusType::Pos,
            },
            [(key(12).public_key(), key(12))].into(),
        );
        let config = Config::default();
        let mut service = Coordinator::new(host, 10000.into(), config);
        let capacity = Capacity::new(config).unwrap();
        let mut owner = Owner::new(&mut service, capacity.clone(), 4096).unwrap();
        let order = order();
        // The mode is fixed before any work, including idle calls.
        assert_eq!(service.step(&order), Err(Error::ManagedDriverRequired));
        assert_eq!(service.run(&order, 0), Err(Error::ManagedDriverRequired));
        service
            .negotiate(Negotiation {
                epoch: 7.into(),
                height: 50.into(),
                hash: vec![9; 32],
                leader: key(12).public_key(),
                validators: [
                    (key(12).public_key(), 4.into()),
                    (key(13).public_key(), 3.into()),
                    (key(14).public_key(), 3.into()),
                ]
                .into(),
                seed: Some(vec![8; 32]),
                current_length: 10.into(),
            })
            .unwrap();
        assert_eq!(service.queue.len(), 2);
        let q = service.queued_bytes;
        assert!(owner.begin(&mut service, &order).unwrap());
        let publication = owner.take_publication(Mode::Length).unwrap().unwrap();
        let input_bytes = owner.callbacks[index(Mode::Length)]
            .as_ref()
            .unwrap()
            .input
            .bytes;
        assert!(input_bytes > 0);
        assert_eq!(service.queued_bytes, q);
        assert_eq!(service.queue.len(), 1);
        let retained = capacity.used();
        let before = service.snapshot();
        let states = [
            service.machine(Mode::Fork).state(),
            service.machine(Mode::Length).state(),
        ];
        // Repeated public immediate attempts cannot enter either callback or
        // native restart bookkeeping while the managed input is detached.
        for _ in 0..=MAXIMUM_RESTARTS {
            assert_eq!(service.step(&order), Err(Error::ManagedDriverRequired));
            assert_eq!(service.run(&order, 1), Err(Error::ManagedDriverRequired));
        }
        let after = service.snapshot();
        assert_eq!(after.generations, before.generations);
        assert_eq!(after.queued_events, before.queued_events);
        assert_eq!(after.pending_requests, before.pending_requests);
        assert_eq!(after.pool, before.pool);
        assert_eq!(after.stopped, before.stopped);
        assert_eq!(
            [
                service.machine(Mode::Fork).state(),
                service.machine(Mode::Length).state()
            ],
            states
        );
        assert_eq!(service.queued_bytes, q);
        assert_eq!(capacity.used(), retained);
        assert_eq!(owner.waiting(Mode::Length).as_ref(), Some(&publication.id));
        assert_eq!(service.timers, [None, None]);
        assert_eq!(service.timer_generations, [0, 0]);
        assert!(service.restarts.is_empty());
        assert!(service.outputs.is_empty());
        assert_eq!(service.output_bytes, 0);
        assert_eq!(service.host.pool().unwrap().len(), 0);
        owner.retire(&mut service, Mode::Length, Disposition::Retired);
        assert_eq!(service.queued_bytes, q - input_bytes);
        let report = owner.pop_report().unwrap();
        assert_eq!(report.waiting.as_ref(), Some(&publication.id));
        assert_eq!(report.disposition, Disposition::Retired);
        assert_eq!(
            capacity.used(),
            publication.retained_bytes() + std::mem::size_of::<Report>()
        );
        // The queued sibling still progresses only through the managed owner.
        assert!(owner.begin(&mut service, &order).unwrap());
        let sibling = owner.take_publication(Mode::Fork).unwrap().unwrap();
        owner
            .complete(&mut service, &sibling.id, true, &order)
            .unwrap();
        drop(sibling);
        assert!(owner.finish(&mut service, Mode::Fork, 7000).unwrap());
        assert_eq!(service.queued_bytes, 0);
        assert!(service.queue.is_empty());
        assert_eq!(service.machine(Mode::Fork).state(), State::Proposal);
        assert_eq!(
            service.machine(Mode::Length).state(),
            states[index(Mode::Length)]
        );
        assert_eq!(
            capacity.used(),
            publication.retained_bytes() + std::mem::size_of::<Report>()
        );
        drop(report);
        assert_eq!(capacity.used(), publication.retained_bytes());
        drop(publication);
        assert_eq!(capacity.used(), 0);
        assert_eq!(service.run(&order, 1), Err(Error::ManagedDriverRequired));
    }
}
