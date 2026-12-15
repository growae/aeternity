use super::*;

enum Lookup {
    Strict,
    Watcher,
}

fn closes(event: &Event) -> bool {
    matches!(
        event.kind,
        TransactionKind::ChannelCloseMutual | TransactionKind::ChannelSettle
    )
}

// Only the latest matching transaction is needed for a report. Keep the
// observed state while walking its immutable ancestry in bounded pages;
// rebuilding every older history row would impose a channel-age limit.
#[derive(Clone)]
pub struct Cursor {
    top: BlockInfo,
    channel: [u8; 32],
    index: Index,
    events: Arc<[Event]>,
    state: Option<Arc<ae_state::channels::Channel>>,
    current_events_only: bool,
    search: history::LatestCursor,
    selected: Option<Option<history::index::Latest>>,
    complete: bool,
}
impl Cursor {
    // Native close/unlock checks return an absent channel directly from
    // get_basic_ch_status_. Only watch reports recover its closing transaction.
    // Existing channels still need their latest transaction for status payloads.
    pub fn for_status<S: Read>(
        view: &View<S>,
        revision: u64,
        top: BlockInfo,
        channel: [u8; 32],
        index: Index,
        events: Vec<Event>,
    ) -> Result<Self, Error> {
        Self::new(view, revision, top, channel, index, events).map(Self::status_only)
    }
    fn status_only(mut self) -> Self {
        if self.state.is_none() {
            self.selected = Some(None);
        }
        self
    }
    pub fn new<S: Read>(
        view: &View<S>,
        revision: u64,
        top: BlockInfo,
        channel: [u8; 32],
        index: Index,
        events: Vec<Event>,
    ) -> Result<Self, Error> {
        Self::start(view, revision, top, channel, index, events, Lookup::Strict)
    }
    // aesc_chain_watcher_support:get_channel/2 returns undefined when a
    // known block has no state trees. Keep replay and reconnect strict.
    pub fn for_watcher<S: Read>(
        view: &View<S>,
        revision: u64,
        top: BlockInfo,
        channel: [u8; 32],
        index: Index,
        events: Vec<Event>,
    ) -> Result<Self, Error> {
        Self::start(view, revision, top, channel, index, events, Lookup::Watcher)
    }
    pub fn for_watcher_status<S: Read>(
        view: &View<S>,
        revision: u64,
        top: BlockInfo,
        channel: [u8; 32],
        index: Index,
        events: Vec<Event>,
    ) -> Result<Self, Error> {
        Self::for_watcher(view, revision, top, channel, index, events).map(Self::status_only)
    }
    fn start<S: Read>(
        view: &View<S>,
        revision: u64,
        top: BlockInfo,
        channel: [u8; 32],
        mut index: Index,
        published: Vec<Event>,
        lookup: Lookup,
    ) -> Result<Self, Error> {
        let limits = channel::Limits::default();
        let view = point::view(view, limits.reads)?;
        if view.status().revision < revision || metadata(&view, top.hash)? != top {
            return Err(repo::Error::Corrupt("watcher event state binding").into());
        }
        let journal = view.channel_events(top.hash)?;
        // Only has_tx supplies history when the live watcher cannot obtain
        // state. A journal replayed during a fork audit must not seed its index.
        // Strict replay keeps its original journal, index, then state ordering.
        let read_state = || channel::Reader::new(&view, limits)?.query_at(channel, top.hash);
        let observed = matches!(lookup, Lookup::Watcher).then(read_state);
        let current_events_only = matches!(observed, Some(Err(channel::Error::NoStateTrees)));
        let source = if current_events_only {
            published.as_slice()
        } else {
            journal.as_deref().unwrap_or(&published)
        };
        let events: Arc<[Event]> = source
            .iter()
            .filter(|event| event.channel == channel)
            .copied()
            .collect::<Vec<_>>()
            .into();
        for event in events.iter() {
            index
                .record(channel, top.height.into(), top.hash, &[event.transaction])
                .map_err(Error::Index)?;
        }
        let state = match observed.unwrap_or_else(read_state) {
            Ok(state) => Some(Arc::new(state)),
            Err(channel::Error::NotPresent) => None,
            Err(channel::Error::NoStateTrees) if current_events_only => None,
            Err(error) => return Err(Error::Channel(error)),
        };
        let state_credit = state
            .as_ref()
            .map(|state| {
                credit(
                    state
                        .serialize()
                        .map_err(|_| Error::Channel(channel::Error::InvalidObject))?
                        .len(),
                )
            })
            .transpose()?
            .unwrap_or(0);
        index
            .retained_bytes()
            .checked_add(state_credit)
            .and_then(|bytes| {
                events
                    .len()
                    .checked_mul(std::mem::size_of::<Event>())
                    .and_then(|events| bytes.checked_add(events))
            })
            .filter(|bytes| *bytes <= CALLBACK_BYTES)
            .ok_or(Error::Capacity)?;
        let search = history::LatestCursor::new(&view, top.hash, channel, limits.reads)
            .map_err(Error::History)?;
        // A live fork audit has no has_tx input. If state is missing, only
        // consider closes observed live and consistent with the top journal.
        let skip_close = current_events_only && {
            let mut live = events.iter().filter(|event| closes(event)).peekable();
            live.peek().is_none()
                || journal.as_ref().is_some_and(|recorded| {
                    !live.eq(recorded
                        .iter()
                        .filter(|event| event.channel == channel && closes(event)))
                })
        };
        Ok(Self {
            top,
            channel,
            index,
            events,
            state,
            current_events_only,
            search,
            selected: skip_close.then_some(None),
            complete: false,
        })
    }
    pub fn is_complete(&self) -> bool {
        self.complete
    }
    pub fn is_ready(&self) -> bool {
        self.selected.is_some() && !self.complete
    }

    // None is a successfully completed page that has not found an answer yet.
    // Failures leave the cursor reusable; pages retain no database snapshot.
    pub fn next_page<S: Read>(
        &mut self,
        view: &View<S>,
        limits: history::Limits,
    ) -> Result<Option<Resolved>, Error> {
        if self.complete {
            return Err(Error::History(history::Error::Completed));
        }
        if limits.blocks == 0 || limits.transactions == 0 || limits.results == 0 {
            return Err(Error::History(history::Error::InvalidPageLimits));
        }
        let view = point::view(view, limits.reads)?;
        self.search.check(&view).map_err(Error::History)?;
        if let Some(selected) = &self.selected {
            let resolved = self.finish(&view, selected.clone())?;
            self.complete = true;
            return Ok(Some(resolved));
        }
        if self.state.is_some()
            && let Some(event) = self.events.last()
        {
            let latest = history::index::Latest {
                height: self.top.height.into(),
                entry: history::Entry {
                    block: self.top.hash,
                    transaction: event.transaction,
                },
            };
            let resolved = self.finish(&view, Some(latest))?;
            self.complete = true;
            return Ok(Some(resolved));
        }
        if self.state.is_none() && (self.current_events_only || !self.events.is_empty()) {
            let mut notifications = Vec::new();
            let mut total = 0usize;
            for event in self.events.iter().copied() {
                if self.current_events_only && !closes(&event) {
                    continue;
                }
                let Some(report) =
                    closure::from_event(&view, event, self.top.hash, self.top.height.into())?
                else {
                    continue;
                };
                let bytes = credit(report.transaction.encode().len())?;
                total = total
                    .checked_add(bytes)
                    .filter(|bytes| *bytes <= CALLBACK_BYTES)
                    .ok_or(Error::Capacity)?;
                notifications.push((
                    Notification::Closed {
                        channel: self.channel,
                        report,
                    },
                    bytes,
                ));
            }
            if self.current_events_only || !notifications.is_empty() {
                self.complete = true;
                return Ok(Some(Resolved {
                    index: self.index.clone(),
                    notifications,
                    status: None,
                    status_credit: 0,
                }));
            }
        }
        let mut search = self.search.clone();
        let page = search
            .next_page(&view, Some(&self.index), limits)
            .map_err(Error::History)?;
        if !page.complete {
            self.search = search;
            return Ok(None);
        }
        // Loading a full signed envelope must not compete with a nearly spent
        // scan budget. A fresh page completes the report after selection.
        self.search = search;
        self.selected = Some(page.latest);
        Ok(None)
    }
    fn finish<S: Read>(
        &self,
        view: &View<S>,
        latest: Option<history::index::Latest>,
    ) -> Result<Resolved, Error> {
        let mut index = self.index.clone();
        let mut notifications = Vec::new();
        let mut status = None;
        let mut status_credit = 0;
        if let Some(state) = &self.state {
            let latest = latest.ok_or(Error::MissingLatest)?;
            index
                .record(
                    self.channel,
                    latest.height,
                    latest.entry.block,
                    &[latest.entry.transaction],
                )
                .map_err(Error::Index)?;
            let transaction = Arc::new(
                view.transaction(latest.entry.transaction)?
                    .ok_or(Error::MissingLatest)?,
            );
            let size = state
                .serialize()
                .map_err(|_| Error::Channel(channel::Error::InvalidObject))?
                .len()
                .checked_add(transaction.encode().len())
                .ok_or(Error::Capacity)?;
            let mut observed = report::Status::basic(state.clone(), &report::Previous::Stored);
            observed.latest = Some(report::Latest {
                block: latest.entry.block,
                transaction,
            });
            let change = observed
                .change(self.channel)
                .map_err(|_| Error::MissingLatest)?
                .ok_or(Error::MissingLatest)?;
            status_credit = credit(size)?;
            notifications.push((Notification::Change(change), status_credit));
            status = Some(observed);
        } else if let Some(latest) = latest
            && let Some(report) = closure::from_latest(view, self.channel, latest)?
        {
            let bytes = credit(report.transaction.encode().len())?;
            index
                .record(
                    self.channel,
                    report.fields.height.clone(),
                    report.fields.block,
                    &[report.fields.transaction_hash],
                )
                .map_err(Error::Index)?;
            notifications.push((
                Notification::Closed {
                    channel: self.channel,
                    report,
                },
                bytes,
            ));
        }
        Ok(Resolved {
            index,
            notifications,
            status,
            status_credit,
        })
    }
}
