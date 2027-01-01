use super::super::Direction;
use super::*;
use agreement::{Probe, Search, Step};
mod coordinated;

struct Session<O> {
    context: Arc<Context<O>>,
    pool_start: peer::PoolStart,
    client: net::Client,
    progress: Progress,
    published: watch::Sender<Progress>,
    continuation: Option<crate::jobs::Lease>,
}
impl<O: MapOrder + Send + Sync + 'static> Session<O> {
    fn publish(&self) {
        if *self.published.borrow() != self.progress {
            self.published.send_replace(self.progress.clone());
            self.context.wake.send_replace(());
        }
    }
    fn phase(&mut self, phase: Phase) {
        self.progress.phase = phase;
        self.publish();
    }
    async fn agree(&mut self, target: Point) -> Result<Point, Error> {
        self.phase(Phase::Agreement);
        let local = self.context.selected().await?;
        self.progress.selected = Some(local);
        let genesis = self.context.importer.context.strategy.genesis();
        let mut search = Search::new(local.height, target, genesis);
        for _ in 0..self.context.config.probes {
            let hash = match search.next() {
                Step::Agreed(point) => return Ok(point),
                Step::Probe(Probe::Known(point)) => point.hash,
                Step::Probe(Probe::Header(height)) => {
                    self.progress.queries = self.progress.queries.saturating_add(1);
                    self.publish();
                    self.context
                        .header_by_height(&self.client, height, target.hash)
                        .await?
                }
            };
            // Presence of validated fork metadata is the native predicate.
            // A persisted noncanonical branch is also connected to genesis.
            let connected = self
                .context
                .read(move |db| Ok(db.view()?.record(hash)?.is_some()))
                .await?;
            search
                .observe(hash, connected)
                .map_err(|_| Error::NoProgress)?;
        }
        match search.next() {
            Step::Agreed(point) => Ok(point),
            _ => Err(Error::ResourceLimit),
        }
    }
    fn accepted(&mut self, report: &super::super::Report) {
        for accepted in &report.accepted {
            match accepted.outcome {
                Outcome::Present => self.progress.present = self.progress.present.saturating_add(1),
                Outcome::Committed { .. } => {
                    self.progress.committed = self.progress.committed.saturating_add(1)
                }
            }
        }
    }
    async fn retry_capacity(
        &mut self,
        released: impl std::future::Future<Output = ()>,
        deadline: tokio::time::Instant,
    ) -> Result<(), Error> {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::Busy);
        }
        self.progress.retries = self.progress.retries.saturating_add(1);
        self.publish();
        // A release is a hint. Only normal admission can grant the slot
        // and bytes, and a competing policy update may acquire them first.
        let retry = (now + self.context.config.retry_delay).min(deadline);
        tokio::select! {
            _ = released => (),
            _ = tokio::time::sleep_until(retry) => (),
        }
        Ok(())
    }
    async fn generation(&mut self, hash: Hash256, direction: Direction) -> Result<(), Error> {
        self.phase(if direction == Direction::Forward {
            Phase::Forward
        } else {
            Phase::Generation
        });
        let context = self.context.clone();
        let deadline = tokio::time::Instant::now() + self.context.config.capacity_timeout;
        loop {
            self.context.live(&self.client).await?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| Error::Clock)?
                .as_millis()
                .try_into()
                .map_err(|_| Error::Clock)?;
            let released = context.importer.jobs.released();
            let result = match context.importer.try_fetch(
                &context.network,
                self.client.clone(),
                hash,
                direction,
                now,
            ) {
                Ok(fetch) => fetch.await,
                Err(failure) if failure.error == super::super::Error::Busy => {
                    self.retry_capacity(released, deadline).await?;
                    continue;
                }
                Err(failure) => Err(failure),
            };
            match result {
                Ok(report) => {
                    self.accepted(&report);
                    self.progress.generations = self.progress.generations.saturating_add(1);
                    self.progress.selected = Some(self.context.selected().await?);
                    self.publish();
                    return Ok(());
                }
                Err(failure)
                    if failure.error == super::super::Error::Busy
                        && failure
                            .progress
                            .as_ref()
                            .is_some_and(|r| r.accepted.is_empty()) =>
                {
                    // Admission succeeded. Do not wake on our own release
                    // if a later stage was busy before accepting any blocks.
                    self.retry_capacity(std::future::pending(), deadline)
                        .await?;
                }
                Err(failure) => {
                    if let Some(report) = &failure.progress {
                        self.accepted(report);
                    }
                    self.publish();
                    return Err(Error::Import(failure));
                }
            }
        }
    }
    async fn start(&mut self, announced: Hash256) -> Result<Finish, Error> {
        self.phase(Phase::Header);
        self.progress.queries = self.progress.queries.saturating_add(1);
        let header = self.context.header_by_hash(&self.client, announced).await?;
        self.coordinate(header).await
    }
    async fn operation(&mut self, action: Action) -> Result<Finish, Error> {
        // Native initial Start/Forward callbacks use raw jobs:run on this same
        // queue. Only later delayed continuations publish wrapper outcomes.
        self.continuation = Some(self.context.regulator.raw().await?);
        match action {
            Action::Start(hash) => self.start(hash).await,
            Action::Forward(hash) => {
                self.generation(hash, Direction::Forward).await?;
                Ok(Finish::Forward { requested: hash })
            }
        }
    }
}
pub(super) async fn run<O: MapOrder + Send + Sync + 'static>(
    context: Arc<Context<O>>,
    pool_start: peer::PoolStart,
    client: net::Client,
    action: Action,
    published: watch::Sender<Progress>,
) -> Completion {
    let mut session = Session {
        context,
        pool_start,
        client,
        progress: Progress::default(),
        published,
        continuation: None,
    };
    let result = session.operation(action).await;
    // jobs:done follows callback return, before unrelated transport teardown.
    drop(session.continuation.take());
    // A cancelled/expired wire request closes its generation. Observe the
    // driver teardown before reporting that this task has finished.
    if session.client.is_closed() {
        session.client.monitor().wait().await;
    }
    session.phase(Phase::Finished);
    Completion {
        peer: session.client.peer(),
        generation: session.client.generation().clone(),
        progress: session.progress,
        result,
    }
}
