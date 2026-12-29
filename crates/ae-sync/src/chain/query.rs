use super::*;
use ae_codec::headers::Header;
use ae_storage::events::{Cursor, Reader};

pub mod accounts;
pub mod blocks;
pub mod channels;
pub mod contracts;
mod ends;
mod forks;
pub mod gas_prices;
mod header;
pub mod names;
pub mod oracles;
mod split_check;
mod state_scan;
pub mod supply;
pub use header::CurrentHeader;
mod service;
pub use service::ServiceWork;
pub mod http_cache;
mod key_submission;
pub mod transactions;
pub mod whitelist;
pub use key_submission::KeyBlockRules;

pub(super) struct Height {
    reader: Reader,
    records: usize,
    state: Mutex<(Cursor, Option<u64>)>,
}
impl Height {
    pub fn new(db: &Database) -> Result<Self, Error> {
        let (view, cursor) = db.event_snapshot()?;
        let height = view
            .require_header(view.status().tip.ok_or(repository::Error::Uninitialized)?)?
            .common()
            .height;
        let reader = db.events();
        let records = reader.info().limits.records;
        Ok(Self {
            reader,
            records,
            state: Mutex::new((cursor, Some(height))),
        })
    }
    fn seed(&self, cursor: Cursor, height: u64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // A delayed request cannot move the event consumer back in time.
        if cursor.revision() >= state.0.revision() {
            *state = (cursor, Some(height));
        }
    }
    fn get(&self) -> Option<u64> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Catch up to the retained source snapshot in one bounded batch. An
        // arbitrary smaller batch would report a stale marker on a quiet chain
        // after a burst, even though every required event remains available.
        match self.reader.after(&state.0, self.records) {
            Ok(batch) if !batch.closed => {
                for payload in batch.records {
                    let context = payload.context();
                    if context.origin == ae_chain::publication::Origin::Rollback {
                        state.1 = None;
                    } else if matches!(
                        context.origin,
                        ae_chain::publication::Origin::Created
                            | ae_chain::publication::Origin::Received
                            | ae_chain::publication::Origin::Synced
                    ) && payload.change().old_tip != Some(payload.change().new_tip)
                    {
                        state.1 = context.block.map(|block| block.height);
                    }
                }
                state.0 = batch.cursor;
            }
            Err(ae_storage::events::Error::Gap { resume, .. }) => {
                *state = (resume, None);
            }
            _ => state.1 = None,
        }
        state.1
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Current {
    pub revision: u64,
    pub top: Hash256,
    pub key: Hash256,
    pub height: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Key {
    pub selected: Current,
    pub header: ae_codec::headers::KeyHeader,
    pub algorithm: ae_protocol::ConsensusAlgorithm,
    pub genesis: Hash256,
    pub network: ae_protocol::NetworkProfile,
}

pub struct Ticket<T = Current> {
    pending: blocking::Pending<Result<T, Error>>,
    timeout: Duration,
}
// Retain the read job's capacity through serialization and socket ownership.
// Dropping the guard returns both its job slot and byte reservation.
pub struct ReadCredits {
    _credits: blocking::Credits,
}
pub struct Retained<T> {
    pub value: T,
    pub credits: ReadCredits,
}
// Reserve the header reader before requesting candidate construction. The
// reservation and resulting receipt remain bound to this exact importer.
pub struct PendingHeader<O> {
    context: Arc<Context<O>>,
    reservation: blocking::Reservation,
    timeout: Duration,
}
impl<O: MapOrder + Send + Sync + 'static> PendingHeader<O> {
    pub fn submit(
        self,
        header: Arc<ae_codec::headers::KeyHeader>,
    ) -> Result<Ticket<Option<blocks::ClientHeader>>, Error> {
        let context = self.context;
        let pending = self.reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let view = context.db.view()?;
            let Some(previous) = view.header(Hash256(header.common.previous_hash))? else {
                return Ok(None);
            };
            let previous = match previous {
                Header::Key(_) => blocks::Kind::Key,
                Header::Micro(_) => blocks::Kind::Micro,
            };
            context.check(&cancel, None)?;
            Ok(Some(blocks::ClientHeader {
                header: Header::Key(header.as_ref().clone()),
                previous,
                seal_present: None,
            }))
        })?;
        Ok(Ticket {
            pending,
            timeout: self.timeout,
        })
    }
}
impl<T> Ticket<T> {
    pub async fn wait_retained(self) -> Result<Retained<T>, Error> {
        let held = tokio::time::timeout(self.timeout, self.pending.retained())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::from)?;
        Ok(Retained {
            value: held.value?,
            credits: ReadCredits {
                _credits: held.credits,
            },
        })
    }
    pub async fn wait(self) -> Result<T, Error> {
        tokio::time::timeout(self.timeout, self.pending)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::from)?
    }
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub fn pending_header_query(&self) -> Result<PendingHeader<O>, Error> {
        Ok(PendingHeader {
            context: self.context.clone(),
            reservation: self.reserve_header()?,
            timeout: self.context.config.timeout,
        })
    }
    // Only retry admission, never the submitted operation. Waiting owns no
    // snapshot, queue slot or partial byte permit. A fair multi-permit wait
    // would withhold the spare bytes needed by status and header reads.
    pub async fn admit_read<T>(
        &self,
        timeout: Duration,
        reserve: impl Fn() -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut downloads = self.context.downloads.subscribe();
        let mut reads = self.download_reads.as_ref().map(|r| r.active.subscribe());
        let mut stopped = self.context.shutdown.subscribe();
        let wait = async {
            loop {
                let active = *downloads.borrow_and_update();
                self.check_open()?;
                match reserve() {
                    // A download can hold the last ordinary job. A snapshot
                    // slot or the download itself can still finish before
                    // the deadline, including on a single-job importer.
                    Err(Error::Busy) if active > 0 => (),
                    result => return result,
                }
                tokio::select! {
                    _ = stopped.changed() => return Err(Error::Closed),
                    _ = downloads.changed() => (),
                    // Either reader can release a retained reply while
                    // the very same download is still in flight.
                    _ = async {
                        match &mut reads {
                            Some(active) => { let _ = active.changed().await; }
                            None => std::future::pending().await,
                        }
                    } => (),
                }
            }
        };
        tokio::time::timeout(timeout.min(self.context.config.timeout), wait)
            .await
            .map_err(|_| Error::Busy)?
    }
    // A normal read can occupy the last bytes left by a generation, even
    // when it was admitted before the download. Wake snapshot waiters when
    // its credits return without counting the read as a download.
    fn track_read(&self, reservation: blocking::Reservation) -> blocking::Reservation {
        match &self.download_reads {
            Some(reads) => reservation.tracked(&reads.active),
            None => reservation,
        }
    }
    fn reserve_snapshot(&self, weight: usize) -> Result<blocking::Reservation, Error> {
        let result = self.jobs.reserve(weight);
        if matches!(result, Err(blocking::Error::Busy))
            && let Some(reads) = &self.download_reads
            && *self.context.downloads.borrow() != 0
        {
            return Ok(reads.jobs.reserve(weight)?.tracked(&reads.active));
        }
        Ok(self.track_read(result?))
    }
    // A large diagnostic reads one committed view. During a download it
    // may exceed the remaining import credit even for an empty result.
    // Keep it separate from the public snapshot worker and never admit
    // more than one fallback request, including a retained reply.
    fn reserve_diagnostic(&self, weight: usize) -> Result<blocking::Reservation, Error> {
        match self.jobs.reserve(weight) {
            Err(blocking::Error::Busy)
                if let Some(reads) = &self.download_reads
                    && *self.context.downloads.borrow() != 0 =>
            {
                Ok(reads.diagnostics.reserve(weight)?)
            }
            result => Ok(self.track_read(result?)),
        }
    }
    fn reserve_header(&self) -> Result<blocking::Reservation, Error> {
        self.check_open()?;
        let weight = self.context.db.read_config().header_read_weight()?;
        Ok(self.track_read(self.jobs.reserve(weight)?))
    }
    async fn reserve_status_header(&self, wait: Duration) -> Result<blocking::Reservation, Error> {
        self.admit_read(wait, || {
            let weight = self.context.db.read_config().header_read_weight()?;
            self.reserve_snapshot(weight)
        })
        .await
    }
    // Seeded at owner creation, then advanced only by acknowledged selected
    // top events. A missing/gapped/failed source is unknown, never height zero.
    // This hot path uses no storage-work slot, including under HTTP overload.
    pub fn cached_height(&self) -> Option<u64> {
        self.check_open().ok()?;
        self.context.height.get()
    }
    // The accepted read belongs to this exact importer. It shares its bounded,
    // joined worker, cancellation and recovery checks with ledger operations.
    // No snapshot or database job is run on the async executor.
    pub fn current(&self) -> Result<Ticket, Error> {
        self.current_from(self.reserve_header()?)
    }
    // GetStatus samples the selected top a second time after querying
    // other services. Never retain a read credit across those calls.
    pub async fn status_current(&self, wait: Duration) -> Result<Current, Error> {
        self.current_from(self.reserve_status_header(wait).await?)?
            .wait()
            .await
    }
    fn current_from(&self, reservation: blocking::Reservation) -> Result<Ticket, Error> {
        let context = self.context.clone();
        let pending = reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let (view, cursor) = context.db.event_snapshot()?;
            let status = view.status();
            let top = status.tip.ok_or(repository::Error::Uninitialized)?;
            let block = view.require_header(top)?;
            let height = block.common().height;
            let key = match block {
                Header::Key(_) => top,
                Header::Micro(micro) => Hash256(micro.common.previous_key_hash),
            };
            context.check(&cancel, None)?;
            context.height.seed(cursor, height);
            Ok(Current {
                revision: status.revision,
                top,
                key,
                height,
            })
        })?;
        Ok(Ticket {
            pending,
            timeout: self.context.config.timeout,
        })
    }
    // The selected top can be a microblock. Resolve its key header in the
    // same bounded storage job and snapshot. Select the algorithm at that
    // header's height while retaining the fixed network/genesis identity.
    // This does not sample other node services.
    pub fn top_key(&self) -> Result<Ticket<Key>, Error> {
        self.top_key_from(self.reserve_header()?)
    }
    pub async fn status_top_key(&self, wait: Duration) -> Result<Key, Error> {
        self.top_key_from(self.reserve_status_header(wait).await?)?
            .wait()
            .await
    }
    fn top_key_from(&self, reservation: blocking::Reservation) -> Result<Ticket<Key>, Error> {
        let context = self.context.clone();
        let pending = reservation.submit(move |cancel| {
            context.check(&cancel, None)?;
            let (view, cursor) = context.db.event_snapshot()?;
            let status = view.status();
            let top = status.tip.ok_or(repository::Error::Uninitialized)?;
            let block = view.require_header(top)?;
            let height = block.common().height;
            let (hash, header) = match block {
                Header::Key(header) => (top, header),
                Header::Micro(micro) => {
                    let hash = Hash256(micro.common.previous_key_hash);
                    let Header::Key(header) = view.require_header(hash)? else {
                        return Err(
                            repository::Error::Corrupt("selected key is not a key block").into(),
                        );
                    };
                    (hash, header)
                }
            };
            context.check(&cancel, None)?;
            context.height.seed(cursor, height);
            let algorithm = view.identity().algorithm_at(header.common.height);
            Ok(Key {
                selected: Current {
                    revision: status.revision,
                    top,
                    key: hash,
                    height,
                },
                header,
                algorithm,
                genesis: context.strategy.genesis(),
                network: context.strategy.network().clone(),
            })
        })?;
        Ok(Ticket {
            pending,
            timeout: self.context.config.timeout,
        })
    }
}
