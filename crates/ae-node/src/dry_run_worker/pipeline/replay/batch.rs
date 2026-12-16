// Ordered generation replay under one admitted job and captured source.
use super::*;

pub struct BatchCompleted<S: Source, C = (), R = Response> {
    pub context: Option<C>,
    pub captured: Option<Captured<S>>,
    pub selected: Vec<Selected<S>>,
    pub repositories: Vec<super::super::super::repository::Selection>,
    pub response: Result<R, Error<S::Error, S::SelectionError>>,
    pub usage: Option<BatchUsage>,
}
#[derive(Debug, Clone, Copy, Default)]
pub struct BatchUsage {
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub read_requests: usize,
    pub read_bytes: u64,
    pub rendering: super::super::super::replay::Usage,
}
pub(crate) struct Reads {
    pub requests: usize,
    pub bytes: u64,
}
pub(crate) struct Budget {
    pub work: usize,
    pub results: usize,
    pub output_limit: usize,
    rendering: http::response::Limits,
    pub input: usize,
    pub output: usize,
    pub reads: Reads,
    events: usize,
    operations: usize,
    json: usize,
}
pub(super) struct Meter<'a, A, C> {
    pub inner: super::super::super::Broker<A, C>,
    pub budget: &'a mut Reads,
}
impl<A: NodeReader, C: NodeReader> process::Broker for Meter<'_, A, C> {
    type Error = super::super::super::ReadError;
    fn read(&mut self, query: &[u8]) -> Result<Vec<u8>, Self::Error> {
        use super::super::super::ReadError;
        self.budget.requests = self
            .budget
            .requests
            .checked_sub(1)
            .ok_or(ReadError::Capacity)?;
        self.budget.bytes = self
            .budget
            .bytes
            .checked_sub(query.len() as u64)
            .ok_or(ReadError::Capacity)?;
        // A repository backend receives the remaining response allowance before
        // copying a value; reserve the protocol's presence byte as well.
        self.inner.node_bytes = self
            .inner
            .node_bytes
            .min(usize::try_from(self.budget.bytes.saturating_sub(1)).unwrap_or(usize::MAX));
        let reply = self.inner.read(query)?;
        self.budget.bytes = self
            .budget
            .bytes
            .checked_sub(reply.len() as u64)
            .ok_or(ReadError::Capacity)?;
        Ok(reply)
    }
}
impl<S> Captured<S> {
    // aeapi:balance_change_events_in_block replays one microblock per
    // invocation of format_txs. Only the composed generation opts in.
    pub fn with_generation_replay(mut self) -> Self {
        self.generation_replay = true;
        self
    }
}
impl Budget {
    fn new<S>(config: &Config, captured: &Captured<S>) -> Self {
        let p = &captured.parameters;
        Self {
            work: p.preparation.work_bytes,
            // Each rendered transaction consumes at least this much JSON
            // work. The same budget covers all children and synthetic effects.
            results: if captured.generation_replay {
                p.rendering.json_bytes / super::super::super::replay::TRANSACTION_BYTES
            } else {
                p.rendering.results
            },
            output_limit: config.process.output_bytes,
            rendering: p.rendering,
            input: config.process.input_bytes,
            output: config.process.output_bytes,
            reads: Reads {
                requests: config.process.read_requests,
                bytes: config.process.read_bytes,
            },
            events: p.rendering.events,
            operations: p.rendering.events,
            json: p.rendering.json_bytes,
        }
    }
    pub fn render_limits(&self) -> http::response::Limits {
        http::response::Limits {
            results: self.results.min(self.rendering.results),
            events: self.events.min(self.operations),
            json_bytes: self.json,
            ..self.rendering
        }
    }
    pub fn charge_render<E, T>(
        &mut self,
        usage: super::super::super::replay::Usage,
    ) -> Result<(), Error<E, T>> {
        self.events = self
            .events
            .checked_sub(usage.events)
            .ok_or(Error::Capacity)?;
        self.operations = self
            .operations
            .checked_sub(usage.operations)
            .ok_or(Error::Capacity)?;
        self.json = self.json.checked_sub(usage.bytes).ok_or(Error::Capacity)?;
        Ok(())
    }
    fn usage(&self, config: &Config) -> BatchUsage {
        BatchUsage {
            input_bytes: config.process.input_bytes - self.input,
            output_bytes: config.process.output_bytes - self.output,
            read_requests: config.process.read_requests - self.reads.requests,
            read_bytes: config.process.read_bytes - self.reads.bytes,
            rendering: super::super::super::replay::Usage {
                events: self.rendering.events - self.events,
                operations: self.rendering.events - self.operations,
                bytes: self.rendering.json_bytes - self.json,
            },
        }
    }
}
impl Reservation {
    pub fn submit_replay_batch<S: Source>(
        self,
        capture: impl FnOnce(&Control) -> Result<(Captured<S>, Vec<Plan>), S::Error> + Send + 'static,
    ) -> Result<Ticket<BatchCompleted<S>>, admission::Error>
    where
        S::Error: Send + 'static,
    {
        self.submit_replay_composed(
            capture,
            |_, plans, _, _| Ok((plans, ())),
            |_, _, (), transactions, budget| {
                if budget.json == budget.rendering.json_bytes {
                    budget.charge_render(super::super::super::replay::Usage {
                        bytes: 32,
                        ..Default::default()
                    })?;
                }
                encoded(200, &Value::Array(transactions), budget.output_limit)
            },
        )
    }
    // Both callbacks run inside the same admission as replay. Preparation may
    // select a generation; finalization may read synthetic effects and render
    // its envelope. They consume the remaining request budgets, never recapture.
    pub(crate) fn submit_replay_composed<S: Source, I, C: Send + 'static, R: Send + 'static>(
        self,
        capture: impl FnOnce(&Control) -> Result<(Captured<S>, I), S::Error> + Send + 'static,
        prepare: impl FnOnce(&Captured<S>, I, &Control, &mut Budget) -> Result<(Vec<Plan>, C), R>
        + Send
        + 'static,
        finish: impl FnOnce(
            &Captured<S>,
            &Control,
            &C,
            Vec<Value>,
            &mut Budget,
        ) -> Result<R, Error<S::Error, S::SelectionError>>
        + Send
        + 'static,
    ) -> Result<Ticket<BatchCompleted<S, C, R>>, admission::Error>
    where
        S::Error: Send + 'static,
    {
        self.reservation.submit_phased(move |control| {
            let mut completed = BatchCompleted {
                context: None,
                captured: None,
                selected: vec![],
                repositories: vec![],
                response: Err(Error::Capacity),
                usage: None,
            };
            completed.response = (|| {
                control.check().map_err(Error::Control)?;
                let (captured, input) = capture(&control).map_err(Error::Capture)?;
                completed.captured = Some(captured);
                control.check().map_err(Error::Control)?;
                let captured = completed.captured.as_mut().expect("captured batch source");
                if captured.parameters.preparation.work_bytes > self.config.work_bytes {
                    return Err(Error::Capacity);
                }
                let mut budget = Budget::new(&self.config, captured);
                let prepared = prepare(captured, input, &control, &mut budget);
                control.check().map_err(Error::Control)?;
                let (plans, context) = match prepared {
                    Ok(v) => v,
                    Err(response) => return Ok(response),
                };
                completed.context = Some(context);
                let transactions = replay(
                    &self.config,
                    captured,
                    plans,
                    control.clone(),
                    &mut completed.selected,
                    &mut completed.repositories,
                    &mut budget,
                )?;
                control.check().map_err(Error::Control)?;
                let response = finish(
                    captured,
                    &control,
                    completed.context.as_ref().expect("batch context"),
                    transactions,
                    &mut budget,
                )?;
                control.check().map_err(Error::Control)?;
                completed.usage = Some(budget.usage(&self.config));
                Ok(response)
            })();
            completed
        })
    }
}
fn replay<S: Source>(
    config: &Config,
    captured: &mut Captured<S>,
    plans: Vec<Plan>,
    mut control: Control,
    selected_views: &mut Vec<Selected<S>>,
    repositories: &mut Vec<super::super::super::repository::Selection>,
    budget: &mut Budget,
) -> Result<Vec<Value>, Error<S::Error, S::SelectionError>> {
    let p = &captured.parameters;
    if p.preparation.work_bytes > config.work_bytes || plans.len() > p.preparation.requests {
        return Err(Error::Capacity);
    }
    let mut count = 0usize;
    let mut work = budget.work;
    let mut signed = config.process.input_bytes.min(work);
    work = work
        .checked_sub(
            plans
                .len()
                .checked_mul(
                    std::mem::size_of::<Plan>()
                        + std::mem::size_of::<Selected<S>>()
                        + std::mem::size_of::<super::super::super::repository::Selection>(),
                )
                .ok_or(Error::Capacity)?,
        )
        .ok_or(Error::Capacity)?;
    for plan in &plans {
        count = count
            .checked_add(plan.transactions.len())
            .ok_or(Error::Capacity)?;
        let requests = if captured.generation_replay {
            plan.transactions.len()
        } else {
            count
        };
        if requests > p.preparation.requests
            || requests > captured.options.max_transactions
            || requests > p.rendering.results
            || count > budget.results
        {
            return Err(Error::Capacity);
        }
        for tx in &plan.transactions {
            control.check().map_err(Error::Control)?;
            let view = tx.transaction().view();
            if view.layers().len() > p.preparation.transaction.max_layers
                || view.wire_size() > p.preparation.encoded_bytes
            {
                return Err(Error::Capacity);
            }
            signed = signed
                .checked_sub(view.wire_size())
                .and_then(|n| n.checked_sub(tx.signatures().len().checked_mul(64)?))
                .ok_or(Error::Capacity)?;
            for size in std::iter::once(view.leaf().wire_size())
                .chain(view.layers().iter().map(|layer| layer.wire_size()))
            {
                work = work.checked_sub(size).ok_or(Error::Capacity)?;
            }
            let prepared = view
                .wire_size()
                .checked_mul(16)
                .and_then(|n| n.checked_add(512 + std::mem::size_of::<core::prepare::Owned>()))
                .ok_or(Error::Capacity)?;
            work = work.checked_sub(prepared).ok_or(Error::Capacity)?;
        }
    }
    budget.work = work;
    selected_views
        .try_reserve(plans.len())
        .map_err(|_| Error::Capacity)?;
    repositories
        .try_reserve(plans.len())
        .map_err(|_| Error::Capacity)?;
    let mut transactions = Vec::new();
    transactions
        .try_reserve(count)
        .map_err(|_| Error::Capacity)?;
    if plans.is_empty() {
        return Ok(transactions);
    }
    let timeout = match captured.timeout_policy.take() {
        Some(read) => Some(read(core::Profile::Replay).map_err(Error::Configuration)?),
        None => captured.native_timeout,
    };
    if let Some(timeout) = timeout {
        control.start_native(timeout).map_err(Error::Control)?;
    }
    let heap = match captured.heap.take() {
        Some(read) => {
            if config.process.heap.source != ae_worker_heap::Source::Service {
                return Err(Error::Control(admission::Error::Configuration));
            }
            let heap = read().map_err(Error::Configuration)?;
            if matches!(heap, Some(0 | usize::MAX)) {
                return Err(Error::Control(admission::Error::Configuration));
            }
            heap
        }
        None => None,
    };
    let policy = Policy { timeout, heap };
    for (index, plan) in plans.into_iter().enumerate() {
        control.check().map_err(Error::Control)?;
        if index > 0
            && let Some(timeout) = timeout
        {
            control = control.next_native_phase().map_err(Error::Control)?;
            control.start_native(timeout).map_err(Error::Control)?;
        }
        let rendering = budget.render_limits();
        let expected = plan.transactions.len();
        let mut selected = None;
        let mut repository = None;
        let result = execute(
            config,
            captured,
            plan,
            &control,
            policy,
            rendering,
            &mut selected,
            &mut repository,
            Some(budget),
        );
        selected_views.extend(selected);
        repositories.extend(repository);
        let result = result?;
        let usage = result
            .replay_usage
            .ok_or(Error::Process(process::Error::Protocol))?;
        budget.charge_render(usage)?;
        budget.results = budget
            .results
            .checked_sub(expected)
            .ok_or(Error::Capacity)?;
        let Value::Array(mut body) = result.body else {
            return Err(Error::Process(process::Error::Protocol));
        };
        if body.len() != expected {
            return Err(Error::Process(process::Error::Protocol));
        }
        transactions.append(&mut body);
    }
    Ok(transactions)
}
