use super::{
    Error, RECOVERY_LOOKAHEAD, data,
    delivery::{Delivery, Effects, Progress, Query, Subscriber},
    top_key_height,
};
use crate::monitor::statistics_owner::{Acquisition, Query as StatisticsQuery};
use ae_chain::repository as repo;
#[cfg(test)]
use ae_types::AccountPublicKey;
use ae_types::Hash256;
use std::collections::{BTreeSet, VecDeque};

pub const WINDOW_CAPACITY: usize = 64;
pub const WORK_QUANTUM: usize = 64;
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Work {
    #[default]
    Idle,
    Pending,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frontier {
    pub subscriber: Subscriber,
    // Contiguous settled prefix: successful callbacks or an explicit Removed
    // disposition. Owner removed counters/witnesses distinguish the latter.
    pub completed_revision: Option<u64>,
    pub pending: Option<Progress>,
    pub last_snapshot_revision: Option<u64>,
    // Latest attempted callback result, not an unbounded error history.
    pub error: Option<Error>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub snapshot_revision: Option<u64>,
    pub dispatched_revision: Option<u64>,
    pub dispatched_height: Option<u64>,
    pub retired_revision: Option<u64>,
    pub dispatch_lag: Option<u64>,
    pub retired_lag: Option<u64>,
    pub occupancy: usize,
    pub capacity: usize,
    pub backpressured: bool,
    pub work: Work,
    pub last_work_units: usize,
    // Ingestion, on_chain, watcher, statistics, witness scan. Counts include
    // attempted operations returning errors; Pending itself is not an error.
    pub last_units_by_kind: [usize; 5],
    pub frontiers: [Frontier; 3],
    pub dispatcher_error: Option<Error>,
    pub recovery_error: Option<Error>,
    pub recovery_pending: bool,
}
impl Default for Status {
    fn default() -> Self {
        Window::default().status(None)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Removed {
    pub revision: u64,
    pub block: Hash256,
    pub witness: u64,
    // OnChain, Watcher, Statistics: only these pending dispositions were
    // abandoned; completed effects remain recorded without retroactive undo.
    pub unfinished_subscribers: [bool; 3],
}
struct Anchor {
    revision: u64,
    height: u64,
}
struct Gap {
    before: u64,
    hash: Hash256,
    next: Option<u64>,
    witness: Option<u64>,
}
impl Gap {
    fn new(before: u64, revision: u64, hash: Hash256) -> Self {
        Self {
            before,
            hash,
            next: revision.checked_add(1),
            witness: None,
        }
    }
    // One recovery unit reads at most one journal record. A completed prefix
    // remains valid across fresh append-only journal snapshots; no body/view is
    // retained. Returning true only validates a fence, not any effect delivery.
    fn scan<S: repo::Read>(&mut self, view: &repo::View<S>) -> Result<bool, Error> {
        let end = view.status().revision;
        let skipped = end
            .checked_sub(self.before)
            .ok_or(Error::Data("monitor journal revision regressed"))?;
        if skipped > RECOVERY_LOOKAHEAD {
            return Err(Error::Capacity);
        }
        if let Some(next) = self.next.filter(|next| *next <= end) {
            let later = view
                .event(next)
                .map_err(data)?
                .ok_or(Error::Data("missing monitor recovery journal event"))?;
            if later.removed.contains(&self.hash) {
                self.witness = Some(later.revision);
            }
            self.next = next.checked_add(1);
        }
        if self.next.is_some_and(|next| next <= end) {
            return Ok(false);
        }
        self.witness.ok_or(Error::Data(
            "missing monitor block without rollback witness",
        ))?;
        Ok(true)
    }
}
struct Envelope {
    revision: u64,
    hash: Hash256,
    height: u64,
    key: bool,
    delivery: Option<Delivery>,
    removed: Option<u64>,
    gap: Option<Gap>,
}
impl Envelope {
    fn settled(&self, lane: Subscriber) -> bool {
        self.removed.is_some() || self.delivery.as_ref().is_none_or(|d| d.completed(lane))
    }
    fn complete(&self) -> bool {
        Subscriber::ALL.into_iter().all(|lane| self.settled(lane))
    }
}
// Exclusive warm-custody state. Fixed scalar envelopes only: never stores a
// repository View, decoded block/transaction, Effect vector or publisher Job.
#[derive(Default)]
pub(in crate::monitor) struct Window {
    dispatch: Option<Anchor>,
    entries: VecDeque<Envelope>,
    gap: Option<Gap>,
    turn: usize,
    recovery_turn: Option<u64>,
    snapshot: Option<u64>,
    used: [Option<u64>; 3],
    errors: [Option<Error>; 5],
    units: [usize; 5],
    work: Work,
}
#[derive(Default)]
pub(super) struct Outcome {
    pub error: Option<Error>,
    pub removed: u64,
    pub partial: u64,
    pub last_removed: Option<Removed>,
    pub rebased: Option<(u64, u64)>, // skipped journal entries, exact witness
}
impl Window {
    pub(in crate::monitor) fn status(&self, retired: Option<u64>) -> Status {
        Status {
            snapshot_revision: self.snapshot,
            dispatched_revision: self.dispatch.as_ref().map(|a| a.revision),
            dispatched_height: self.dispatch.as_ref().map(|a| a.height),
            retired_revision: retired,
            dispatch_lag: self
                .snapshot
                .zip(self.dispatch.as_ref())
                .and_then(|(r, a)| r.checked_sub(a.revision)),
            retired_lag: self
                .snapshot
                .zip(retired)
                .and_then(|(r, b)| r.checked_sub(b)),
            occupancy: self.entries.len(),
            capacity: WINDOW_CAPACITY,
            backpressured: self.entries.len() == WINDOW_CAPACITY,
            work: self.work,
            last_work_units: self.units.iter().sum(),
            last_units_by_kind: self.units,
            frontiers: Subscriber::ALL.map(|lane| {
                let mut through = retired;
                let mut pending = None;
                for e in &self.entries {
                    if !e.settled(lane) {
                        pending = e.delivery.as_ref().map(|d| d.progress);
                        break;
                    }
                    through = Some(e.revision);
                }
                Frontier {
                    subscriber: lane,
                    completed_revision: through,
                    pending,
                    last_snapshot_revision: self.used[lane.index()],
                    error: self.errors[lane.index() + 1].clone(),
                }
            }),
            dispatcher_error: self.errors[0].clone(),
            recovery_error: self.errors[4].clone(),
            recovery_pending: self.recovering(),
        }
    }
    pub(in crate::monitor) fn oldest(&self) -> Option<Progress> {
        self.entries
            .front()
            .and_then(|e| e.delivery.as_ref())
            .map(|d| d.progress)
    }
    pub(in crate::monitor) fn recovering(&self) -> bool {
        self.gap.is_some() || self.entries.iter().any(|e| e.gap.is_some())
    }
    pub(in crate::monitor) fn accepts_statistics(&self, query: StatisticsQuery) -> bool {
        self.entries.iter().any(|e| {
            e.removed.is_none()
                && e.delivery
                    .as_ref()
                    .is_some_and(|d| d.accepts_statistics(query))
        })
    }
    pub(in crate::monitor) fn statistics_error(
        &mut self,
        query: StatisticsQuery,
        error: Error,
    ) -> bool {
        let Some(delivery) = self
            .entries
            .iter_mut()
            .filter(|e| e.removed.is_none())
            .filter_map(|e| e.delivery.as_mut())
            .find(|d| d.accepts_statistics(query))
        else {
            return false;
        };
        if error == Error::StatisticsChildExited {
            delivery.interrupted_statistics = true;
        }
        self.errors[3] = Some(error);
        true
    }
    fn frontier(&self, lane: Subscriber) -> Option<usize> {
        self.entries.iter().position(|e| !e.settled(lane))
    }
    fn retire(&mut self, revision: &mut Option<u64>, height: &mut Option<u64>) {
        while self.entries.front().is_some_and(Envelope::complete) {
            let e = self.entries.pop_front().expect("front exists");
            *revision = Some(e.revision);
            *height = Some(e.height);
        }
    }
    fn ingest<S: repo::Read>(&mut self, view: &repo::View<S>) -> Result<(), Error> {
        let anchor = self.dispatch.as_ref().expect("baseline");
        let next = anchor.revision.checked_add(1).ok_or(Error::Capacity)?;
        let change = view
            .event(next)
            .map_err(data)?
            .ok_or(Error::Data("missing monitor journal event"))?;
        let (height, key, delivery) = if change.old_tip == Some(change.new_tip) {
            (anchor.height, false, None)
        } else {
            let Some(header) = view.header(change.new_tip).map_err(data)? else {
                self.gap = Some(Gap::new(anchor.revision, change.revision, change.new_tip));
                return Ok(());
            };
            let height = header.common().height;
            (
                height,
                matches!(header, ae_codec::headers::Header::Key(_)),
                Some(Delivery::new(
                    change.revision,
                    change.new_tip,
                    anchor.height,
                    height,
                )),
            )
        };
        self.entries.push_back(Envelope {
            revision: change.revision,
            hash: change.new_tip,
            height,
            key,
            delivery,
            removed: None,
            gap: None,
        });
        self.dispatch = Some(Anchor {
            revision: change.revision,
            height,
        });
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn callback<S: repo::Read>(
        &mut self,
        lane: Subscriber,
        view: &repo::View<S>,
        seen: &mut Vec<Hash256>,
        accounts: super::ObserverAccounts,
        clock: &mut impl FnMut() -> Result<u128, Error>,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
        statistics: &mut impl Acquisition<S>,
        blocked: &mut [bool; 5],
        statistics_pending: &mut bool,
        remaining: usize,
        validated: &mut BTreeSet<u64>,
    ) {
        let index = self.frontier(lane).expect("eligible frontier");
        let paired = statistics.can_share()
            && remaining >= 2
            && lane != Subscriber::Watcher
            && !blocked[1]
            && !blocked[3]
            && self.frontier(Subscriber::OnChain) == Some(index)
            && self.frontier(Subscriber::Statistics) == Some(index)
            && self.entries[index]
                .delivery
                .as_ref()
                .is_some_and(Delivery::pair_ready);
        let e = &mut self.entries[index];
        let read = (|| {
            // A single event can carry thousands of attached hashes. Decode
            // that path once per immutable poll, never caching a failed read.
            if !validated.contains(&e.revision) {
                let change = view
                    .event(e.revision)
                    .map_err(data)?
                    .ok_or(Error::Data("missing pending monitor journal event"))?;
                if change.new_tip != e.hash || change.old_tip == Some(change.new_tip) {
                    return Err(Error::Data("monitor pending event changed"));
                }
                validated.insert(e.revision);
            }
            view.block(e.hash).map_err(data)
        })();
        let block = match read {
            Ok(Some(block)) => block,
            result => {
                self.units[lane.index() + 1] += 1;
                self.used[lane.index()] = Some(view.status().revision);
                let error = match result {
                    Ok(None) => {
                        e.gap = Some(Gap::new(e.revision - 1, e.revision, e.hash));
                        None
                    }
                    Err(error) => Some(error),
                    Ok(Some(_)) => unreachable!(),
                };
                blocked[lane.index() + 1] = true;
                self.errors[lane.index() + 1] = error;
                return;
            }
        };
        let delivery = e.delivery.as_mut().expect("callback envelope");
        if !delivery.matches(e.revision, e.hash, block.header().common().height)
            || e.key != matches!(block, ae_chain::block::Block::Key(_))
        {
            self.units[lane.index() + 1] += 1;
            blocked[lane.index() + 1] = true;
            self.errors[lane.index() + 1] = Some(Error::Data("monitor pending event changed"));
            return;
        }
        let step = delivery.step(
            lane,
            paired,
            view,
            &block,
            seen,
            accounts,
            clock,
            before_query,
            effects,
            statistics,
        );
        debug_assert_eq!(step.units, step.attempted.iter().filter(|b| **b).count());
        blocked[3] |= step.pending;
        *statistics_pending |= step.pending;
        for (i, error) in step.errors.into_iter().enumerate() {
            if step.attempted[i] {
                self.units[i + 1] += 1;
                self.used[i] = Some(view.status().revision);
                blocked[i + 1] |= error.is_some();
                // Pending has no new result: retain the last observable error
                // without reporting it again or treating it as success.
                if i != 2 || !step.pending {
                    self.errors[i + 1] = error;
                }
            }
        }
    }
    fn recovery_index(&self) -> Option<usize> {
        self.entries
            .iter()
            .enumerate()
            .filter(|(_, e)| e.gap.is_some())
            .find(|(_, e)| self.recovery_turn.is_none_or(|r| e.revision > r))
            .map(|(i, _)| i)
            .or_else(|| self.entries.iter().position(|e| e.gap.is_some()))
    }
    fn recover<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        revision: &mut Option<u64>,
        height: &mut Option<u64>,
        seen: &mut Vec<Hash256>,
        out: &mut Outcome,
    ) -> Result<(), Error> {
        // Alternate admitted missing envelopes in revision order. Dispatcher
        // repair waits until they are settled, then until all retained work drains.
        if let Some(index) = self.recovery_index() {
            let e = &mut self.entries[index];
            self.recovery_turn = Some(e.revision);
            if view.header(e.hash).map_err(data)?.is_some() {
                e.gap = None;
                return Ok(());
            }
            if e.gap.as_mut().expect("selected gap").scan(view)? {
                let witness = e
                    .gap
                    .as_ref()
                    .and_then(|g| g.witness)
                    .expect("validated witness");
                out.removed = out.removed.saturating_add(1);
                out.partial = out.partial.saturating_add(u64::from(
                    e.delivery.as_ref().is_some_and(Delivery::started),
                ));
                out.last_removed = Some(Removed {
                    revision: e.revision,
                    block: e.hash,
                    witness,
                    unfinished_subscribers: Subscriber::ALL.map(|lane| !e.settled(lane)),
                });
                // Do not mutate completion ordinals or seen. Only this exact
                // envelope's unfinished subscriber dispositions are settled.
                e.removed = Some(witness);
                e.gap = None;
            }
            return Ok(());
        }
        let gap = self.gap.as_mut().expect("eligible dispatcher gap");
        if view.header(gap.hash).map_err(data)?.is_some() {
            self.gap = None;
            return Ok(());
        }
        if gap.scan(view)? && self.entries.is_empty() {
            let height_now = top_key_height(view)?;
            let witness = gap.witness.expect("validated witness");
            let skipped = view
                .status()
                .revision
                .checked_sub(gap.before)
                .ok_or(Error::Data("monitor journal revision regressed"))?;
            *revision = Some(view.status().revision);
            *height = Some(height_now);
            self.dispatch = Some(Anchor {
                revision: view.status().revision,
                height: height_now,
            });
            self.gap = None;
            seen.clear();
            out.rebased = Some((skipped, witness));
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn poll_with_statistics<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        revision: &mut Option<u64>,
        height: &mut Option<u64>,
        seen: &mut Vec<Hash256>,
        accounts: super::ObserverAccounts,
        mut clock: impl FnMut() -> Result<u128, Error>,
        mut before_query: impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
        statistics: &mut impl Acquisition<S>,
    ) -> Outcome {
        self.poll_with_budget_and_statistics(
            view,
            revision,
            height,
            seen,
            accounts,
            &mut clock,
            &mut before_query,
            effects,
            statistics,
            WORK_QUANTUM,
        )
    }
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn poll_with_budget<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        revision: &mut Option<u64>,
        height: &mut Option<u64>,
        seen: &mut Vec<Hash256>,
        public_key: AccountPublicKey,
        clock: &mut impl FnMut() -> Result<u128, Error>,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
        budget: usize,
    ) -> Outcome {
        self.poll_with_budget_and_statistics(
            view,
            revision,
            height,
            seen,
            public_key,
            clock,
            before_query,
            effects,
            &mut crate::monitor::statistics_owner::Inline,
            budget,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn poll_with_budget_and_statistics<S: repo::Read>(
        &mut self,
        view: &repo::View<S>,
        revision: &mut Option<u64>,
        height: &mut Option<u64>,
        seen: &mut Vec<Hash256>,
        accounts: impl Into<super::ObserverAccounts>,
        clock: &mut impl FnMut() -> Result<u128, Error>,
        before_query: &mut impl FnMut(Query) -> Result<(), Error>,
        effects: &mut impl Effects,
        statistics: &mut impl Acquisition<S>,
        budget: usize,
    ) -> Outcome {
        let accounts = accounts.into();
        let mut out = Outcome::default();
        self.units = [0; 5];
        if self.snapshot.is_some_and(|r| r > view.status().revision)
            || revision.is_some_and(|r| r > view.status().revision)
        {
            out.error = Some(Error::Data("monitor journal revision regressed"));
            return out;
        }
        self.snapshot = Some(view.status().revision);
        if self.dispatch.is_none() {
            self.dispatch = Some(Anchor {
                revision: revision.expect("observer baseline"),
                height: height.expect("observer baseline"),
            });
        }
        if self
            .dispatch
            .as_ref()
            .is_some_and(|a| a.revision > view.status().revision)
        {
            out.error = Some(Error::Data("monitor dispatch revision regressed"));
            return out;
        }
        // At most one entry per work unit. Every new poll revalidates
        // pending journal events, even when the revision has not advanced.
        let mut validated = BTreeSet::new();
        let mut blocked = [false; 5];
        let mut statistics_pending = false;
        let mut idle = 0;
        while self.units.iter().sum::<usize>() < budget && idle < 5 {
            let turn = self.turn;
            self.turn = (self.turn + 1) % 5;
            let eligible = !blocked[turn]
                && match turn {
                    0 => {
                        self.gap.is_none()
                            && self.entries.len() < WINDOW_CAPACITY
                            && self
                                .dispatch
                                .as_ref()
                                .is_some_and(|a| a.revision < view.status().revision)
                    }
                    1..=3 => self
                        .frontier(Subscriber::ALL[turn - 1])
                        .is_some_and(|i| self.entries[i].gap.is_none()),
                    4 => self.recovering(),
                    _ => unreachable!(),
                };
            if !eligible {
                idle += 1;
                continue;
            }
            idle = 0;
            match turn {
                0 => {
                    self.units[0] += 1;
                    self.errors[0] = self.ingest(view).err();
                    blocked[0] = self.errors[0].is_some();
                }
                1..=3 => self.callback(
                    Subscriber::ALL[turn - 1],
                    view,
                    seen,
                    accounts,
                    clock,
                    before_query,
                    effects,
                    statistics,
                    &mut blocked,
                    &mut statistics_pending,
                    budget - self.units.iter().sum::<usize>(),
                    &mut validated,
                ),
                4 => {
                    self.units[4] += 1;
                    self.errors[4] = self.recover(view, revision, height, seen, &mut out).err();
                    blocked[4] = self.errors[4].is_some();
                }
                _ => unreachable!(),
            }
            self.retire(revision, height);
            statistics.retain(|query| self.accepts_statistics(query));
            // A child now owns this Reader. No later operation in this poll
            // may enqueue behind its backend read; next tick captures a new view.
            if statistics.yielded() {
                break;
            }
        }
        statistics.retain(|query| self.accepts_statistics(query));
        self.work = if !self.entries.is_empty()
            || self.recovering()
            || self
                .dispatch
                .as_ref()
                .is_some_and(|a| a.revision < view.status().revision)
        {
            Work::Pending
        } else {
            Work::Idle
        };
        // Preserve the former block/watcher/generation preference for reporting,
        // while no returned error stopped another eligible subscriber's work.
        out.error = [1, 2, 3, 0, 4].into_iter().find_map(|i| {
            if blocked[i] && !(i == 3 && statistics_pending) {
                self.errors[i].clone()
            } else {
                None
            }
        });
        out
    }
}
