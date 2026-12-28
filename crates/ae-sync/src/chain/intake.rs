use super::*;
use pow::producer::intake::{Request, Route, Writing};

type Task = blocking::Deferred<Result<Report, Failure>>;
pub(super) enum Material {
    Encoded(Vec<u8>, ledger::Origin),
    Block(Box<Block>, ledger::Origin),
    Generation(Input, Hash256, Direction, tokio::time::Instant),
}
struct Job<O> {
    context: Arc<Context<O>>,
    reads: blocking::Executor,
    writes: blocking::Executor,
    blocks: std::vec::IntoIter<Block>,
    origin: ledger::Origin,
    now: u64,
    progress: Report,
    deadline: deadline::Deadline,
    client: Option<net::Client>,
    held: Vec<Box<dyn Send>>,
    route: Route,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    pub(super) fn intake(
        &self,
        reservation: blocking::Reservation,
        material: Material,
        now: u64,
        client: Option<net::Client>,
        held: Vec<Box<dyn Send>>,
    ) -> Result<Ticket, Error> {
        // A reservation is not yet an accepted write. Keep this fence through
        // job submission so every returned ticket enters graceful draining,
        // without waiting for download or service leases never submitted.
        let accepting = self
            .context
            .intake_accepting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !*accepting {
            return Err(Error::Closed);
        }
        self.check_open()?;
        let context = self.context.clone();
        let route = self
            .context
            .intake
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let deadline = match &material {
            Material::Generation(_, _, _, first) => {
                deadline::Deadline::generation(context.config.timeout, *first)
            }
            _ => deadline::Deadline::Single(context.config.timeout),
        };
        let clock = deadline.clone();
        let Some(route) = route else {
            let pending = reservation.submit(move |cancel| {
                let result = match material {
                    Material::Encoded(bytes, origin) => {
                        context.apply_block(bytes, now, cancel, origin)
                    }
                    Material::Block(block, origin) => context.apply_received_block_with_origin(
                        *block,
                        now,
                        cancel,
                        client.as_ref(),
                        origin,
                    ),
                    Material::Generation(input, requested, direction, _) => {
                        context.apply(input, requested, direction, now, cancel, &clock)
                    }
                };
                drop(held);
                result
            })?;
            return Ok(Ticket { pending, deadline });
        };
        let reads = self.jobs.executor();
        let writes = self.writes.executor();
        let pending = reservation.deferred(move |task| {
            let cancel = task.cancellation();
            let mut job = Job {
                context,
                reads,
                writes,
                blocks: vec![].into_iter(),
                origin: ledger::Origin::Sync,
                now,
                progress: Report::default(),
                deadline: clock,
                client,
                held,
                route,
            };
            let decoded = (|| {
                job.context.check(&cancel, job.client.as_ref())?;
                match material {
                    Material::Encoded(bytes, origin) => {
                        let view = job.context.db.view()?;
                        let block =
                            Block::decode(&bytes, view.config().block()).map_err(Error::Block)?;
                        job.origin = origin;
                        Ok(vec![block])
                    }
                    Material::Block(block, origin) => {
                        job.origin = origin;
                        Ok(vec![*block])
                    }
                    Material::Generation(input, requested, direction, _) => {
                        let generation = job
                            .context
                            .decode(&input, requested, direction, now, &cancel)?;
                        if let Input::Live(live) = &input {
                            job.client = Some(live.client.clone());
                        }
                        job.held.push(Box::new(input));
                        Ok(generation.into_blocks())
                    }
                }
            })();
            match decoded {
                Ok(blocks) => {
                    job.blocks = blocks.into_iter();
                    job.advance(task);
                }
                Err(error) => job.fail(task, error),
            }
        })?;
        Ok(Ticket { pending, deadline })
    }
    pub(super) fn created_reservation(&self) -> Result<blocking::Reservation, Error> {
        self.check_open()?;
        let weight =
            self.context.config.messages.body_bytes + self.context.config.messages.work_bytes;
        if self
            .context
            .intake
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
        {
            Ok(self.writes.reserve(weight)?)
        } else {
            Ok(self.jobs.reserve(weight)?)
        }
    }
}
impl<O: MapOrder + Send + Sync + 'static> Job<O> {
    fn fail(self, task: Task, error: Error) {
        task.complete(Err(Failure {
            progress: Some(self.progress),
            error,
        }));
    }
    fn advance(mut self, task: Task) {
        let Some(block) = self.blocks.next() else {
            task.complete(Ok(self.progress));
            return;
        };
        let cancel = task.cancellation();
        // Native callers validate before entering the conductor. A separate
        // blocking lane keeps those rejections independent of an active write.
        if let Err(error) =
            self.context
                .validate_external(&block, self.now, &cancel, self.client.as_ref())
        {
            self.fail(task, error);
            return;
        }
        // A producer replacement cannot redirect the remainder of an
        // already accepted generation into a different owner lifetime.
        let route = self.route.clone();
        let context = self.context.clone();
        let request = Request::new(
            cancel,
            Box::new(move |writing| match writing {
                Ok(writing) => self.write(task, block, writing),
                Err(error) => self.fail(task, error),
            }),
        );
        if context
            .intake_requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .register(&request)
        {
            route.enqueue(request);
        }
    }
    fn write(mut self, task: Task, block: Block, writing: Writing) {
        let executor = self.writes.clone();
        task.schedule(&executor, move |task| {
            let result = self.context.apply_received_block_with_origin(
                block,
                self.now,
                task.cancellation(),
                self.client.as_ref(),
                self.origin,
            );
            let resume_result = result.clone();
            let resume: Box<dyn FnOnce() + Send> = Box::new(move || match resume_result {
                Ok(report) => {
                    self.progress.accepted.extend(report.accepted);
                    self.deadline.acknowledged();
                    if self.blocks.len() == 0 {
                        // The actual last write result survives importer stop;
                        // no fresh worker submission is needed to deliver it.
                        task.complete(Ok(self.progress));
                    } else if let Err(error) = self
                        .context
                        .check(&task.cancellation(), self.client.as_ref())
                    {
                        self.fail(task, error);
                    } else {
                        let executor = self.reads.clone();
                        task.schedule(&executor, move |task| self.advance(task));
                    }
                }
                Err(mut failure) => {
                    if let Some(report) = failure.progress {
                        self.progress.accepted.extend(report.accepted);
                        failure.progress = Some(self.progress);
                    }
                    task.complete(Err(failure));
                }
            });
            writing.finish(result, resume);
        });
    }
}
