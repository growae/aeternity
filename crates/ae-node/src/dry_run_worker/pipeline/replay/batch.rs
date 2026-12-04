// Ordered generation replay under one admitted job and captured source.
use super::*;

pub struct BatchCompleted<S: Source> {
    pub captured: Option<Captured<S>>,
    pub selected: Vec<Selected<S>>,
    pub repositories: Vec<super::super::super::repository::Selection>,
    pub response: Result<Response, Error<S::Error, S::SelectionError>>,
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
pub(super) struct Reads {
    requests: usize,
    bytes: u64,
}
pub(super) struct Budget {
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
impl Reservation {
    pub fn submit_replay_batch<S: Source>(
        self,
        capture: impl FnOnce(&Control) -> Result<(Captured<S>, Vec<Plan>), S::Error> + Send + 'static,
    ) -> Result<Ticket<BatchCompleted<S>>, admission::Error>
    where
        S::Error: Send + 'static,
    {
        self.reservation.submit_phased(move |control| {
            let mut completed = BatchCompleted {
                captured: None,
                selected: vec![],
                repositories: vec![],
                response: Err(Error::Capacity),
                usage: None,
            };
            completed.response = run(&self.config, capture, control, &mut completed);
            completed
        })
    }
}
fn run<S: Source>(
    config: &Config,
    capture: impl FnOnce(&Control) -> Result<(Captured<S>, Vec<Plan>), S::Error>,
    mut control: Control,
    completed: &mut BatchCompleted<S>,
) -> Result<Response, Error<S::Error, S::SelectionError>> {
    control.check().map_err(Error::Control)?;
    let (captured, plans) = capture(&control).map_err(Error::Capture)?;
    completed.captured = Some(captured);
    control.check().map_err(Error::Control)?;
    let captured = completed.captured.as_mut().expect("captured batch source");
    let p = &captured.parameters;
    if p.preparation.work_bytes > config.work_bytes || plans.len() > p.preparation.requests {
        return Err(Error::Capacity);
    }
    let mut count = 0usize;
    let mut work = p.preparation.work_bytes;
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
        if count > p.preparation.requests
            || count > captured.options.max_transactions
            || count > p.rendering.results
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
    // Even empty microblocks have their own selection and native failure path.
    // A generation with no microblocks performs no native dry-run at all.
    if plans.is_empty() {
        if p.rendering.json_bytes < 32 {
            return Err(Error::Capacity);
        }
        let response = encoded(200, &Value::Array(vec![]), config.process.output_bytes)?;
        completed.usage = Some(BatchUsage {
            rendering: super::super::super::replay::Usage {
                bytes: 32,
                ..Default::default()
            },
            ..Default::default()
        });
        return Ok(response);
    }
    completed
        .selected
        .try_reserve(plans.len())
        .map_err(|_| Error::Capacity)?;
    completed
        .repositories
        .try_reserve(plans.len())
        .map_err(|_| Error::Capacity)?;
    let mut transactions = Vec::new();
    transactions
        .try_reserve(count)
        .map_err(|_| Error::Capacity)?;
    let mut budget = Budget {
        input: config.process.input_bytes,
        output: config.process.output_bytes,
        reads: Reads {
            requests: config.process.read_requests,
            bytes: config.process.read_bytes,
        },
        events: p.rendering.events,
        operations: p.rendering.events,
        json: p.rendering.json_bytes,
    };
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
        let rendering = http::response::Limits {
            events: budget.events.min(budget.operations),
            json_bytes: budget.json,
            ..captured.parameters.rendering
        };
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
            Some(&mut budget),
        );
        completed.selected.extend(selected);
        completed.repositories.extend(repository);
        let result = result?;
        let usage = result
            .replay_usage
            .ok_or(Error::Process(process::Error::Protocol))?;
        budget.events = budget
            .events
            .checked_sub(usage.events)
            .ok_or(Error::Capacity)?;
        budget.operations = budget
            .operations
            .checked_sub(usage.operations)
            .ok_or(Error::Capacity)?;
        budget.json = budget
            .json
            .checked_sub(usage.bytes)
            .ok_or(Error::Capacity)?;
        let Value::Array(mut body) = result.body else {
            return Err(Error::Process(process::Error::Protocol));
        };
        if body.len() != expected {
            return Err(Error::Process(process::Error::Protocol));
        }
        transactions.append(&mut body);
    }
    control.check().map_err(Error::Control)?;
    let response = encoded(
        200,
        &Value::Array(transactions),
        config.process.output_bytes,
    )?;
    completed.usage = Some(BatchUsage {
        input_bytes: config.process.input_bytes - budget.input,
        output_bytes: config.process.output_bytes - budget.output,
        read_requests: config.process.read_requests - budget.reads.requests,
        read_bytes: config.process.read_bytes - budget.reads.bytes,
        rendering: super::super::super::replay::Usage {
            events: captured.parameters.rendering.events - budget.events,
            operations: captured.parameters.rendering.events - budget.operations,
            bytes: captured.parameters.rendering.json_bytes - budget.json,
        },
    });
    Ok(response)
}
