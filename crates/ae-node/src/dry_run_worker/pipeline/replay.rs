// aeapi:format_txs; replay executes at the historical state/protocol.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_mempool::pool::Signed;

mod batch;
pub(crate) use batch::Budget;
pub use batch::{BatchCompleted, BatchUsage};

#[derive(Debug, Clone, Copy)]
pub enum Point {
    Hash(Hash256),
    InMicro(Hash256),
}
impl Point {
    pub fn selector(self) -> ae_chain::dry_run::Selector {
        match self {
            Self::Hash(h) => ae_chain::dry_run::Selector::Hash(h),
            Self::InMicro(h) => ae_chain::dry_run::Selector::InMicro(h),
        }
    }
}
pub struct Plan {
    pub point: Point,
    pub transactions: Vec<Arc<Signed>>,
}
pub trait Source: super::Source {
    fn replay_selection(&self, _: Point) -> Option<super::super::repository::Selection> {
        None
    }
    fn select_replay(
        &mut self,
        point: Point,
    ) -> Result<Selected<Self>, ae_chain::dry_run::Error<Self::SelectionError>>;
}
impl Reservation {
    // The plan and its immutable reader are captured inside the same admitted
    // job. The caller chooses pending-prefix, microblock-prefix, or whole-micro
    // semantics before the child runs; no live relookup occurs during replay.
    pub fn submit_replay<S: Source>(
        self,
        capture: impl FnOnce(&Control) -> Result<(Captured<S>, Plan), S::Error> + Send + 'static,
    ) -> Result<Ticket<Completed<S>>, admission::Error>
    where
        S::Error: Send + 'static,
    {
        self.reservation.submit_phased(move |control| {
            let mut retained = None;
            let mut selected = None;
            let mut repository = None;
            let response = run(
                &self.config,
                capture,
                &control,
                &mut retained,
                &mut selected,
                &mut repository,
            );
            Completed {
                captured: retained,
                selected,
                repository,
                response,
            }
        })
    }
}
fn run<S: Source>(
    config: &Config,
    capture: impl FnOnce(&Control) -> Result<(Captured<S>, Plan), S::Error>,
    control: &Control,
    retained: &mut Option<Captured<S>>,
    selected: &mut Option<Selected<S>>,
    repository: &mut Option<super::super::repository::Selection>,
) -> Result<Response, Error<S::Error, S::SelectionError>> {
    control.check().map_err(Error::Control)?;
    let (captured, plan) = capture(control).map_err(Error::Capture)?;
    *retained = Some(captured);
    control.check().map_err(Error::Control)?;
    let captured = retained.as_mut().expect("captured replay source");
    let p = &captured.parameters;
    if p.preparation.work_bytes > config.work_bytes
        || plan.transactions.len() > p.preparation.requests
        || plan.transactions.len() > captured.options.max_transactions
        || plan.transactions.len() > p.rendering.results
    {
        return Err(Error::Capacity);
    }
    let mut bytes_left = config.process.input_bytes.min(p.preparation.work_bytes);
    for tx in &plan.transactions {
        let view = tx.transaction().view();
        if view.layers().len() > p.preparation.transaction.max_layers
            || view.wire_size() > p.preparation.encoded_bytes
        {
            return Err(Error::Capacity);
        }
        // Canonical signed hashing also traverses signatures. Bound it before
        // hashing, then let prepare enforce cumulative unsigned wrapper work.
        bytes_left = bytes_left
            .checked_sub(view.wire_size())
            .and_then(|n| n.checked_sub(tx.signatures().len().checked_mul(64)?))
            .ok_or(Error::Capacity)?;
    }
    let native_timeout = match captured.timeout_policy.take() {
        Some(read) => Some(read(core::Profile::Replay).map_err(Error::Configuration)?),
        None => captured.native_timeout,
    };
    if let Some(timeout) = native_timeout {
        control.start_native(timeout).map_err(Error::Control)?;
    }
    let heap = if let Some(read) = captured.heap.take() {
        if config.process.heap.source != ae_worker_heap::Source::Service {
            return Err(Error::Control(admission::Error::Configuration));
        }
        let bytes = read().map_err(Error::Configuration)?;
        if matches!(bytes, Some(0 | usize::MAX)) {
            return Err(Error::Control(admission::Error::Configuration));
        }
        bytes
    } else {
        None
    };
    let rendering = captured.parameters.rendering;
    let done = execute(
        config,
        captured,
        plan,
        control,
        Policy {
            timeout: native_timeout,
            heap,
        },
        rendering,
        selected,
        repository,
        None,
    )?;
    encoded(200, &done.body, config.process.output_bytes)
}
#[derive(Clone, Copy)]
struct Policy {
    timeout: Option<Timeout>,
    heap: Option<usize>,
}
#[allow(clippy::too_many_arguments)]
fn execute<S: Source>(
    config: &Config,
    captured: &mut Captured<S>,
    plan: Plan,
    control: &Control,
    policy: Policy,
    rendering: http::response::Limits,
    selected: &mut Option<Selected<S>>,
    repository: &mut Option<super::super::repository::Selection>,
    budget: Option<&mut batch::Budget>,
) -> Result<super::super::ResultBody, Error<S::Error, S::SelectionError>> {
    let p = &captured.parameters;
    control.check().map_err(Error::Control)?;
    let initial = if let Some(selection) = captured.source.replay_selection(plan.point) {
        *repository = Some(selection.clone());
        super::super::Initial::Repository(selection)
    } else {
        let view = captured
            .source
            .select_replay(plan.point)
            .map_err(Error::Selection)?;
        *selected = Some(view.clone());
        super::super::Initial::Selected(view)
    };
    control.check().map_err(Error::Control)?;
    let hashes = plan.transactions.iter().map(|tx| tx.hash()).collect();
    let mut options = captured.options.clone();
    options.profile = core::Profile::Replay;
    options.tx_events = true;
    let input = super::super::Request {
        inputs: plan
            .transactions
            .iter()
            .map(|tx| core::prepare::Input::Transaction(Box::new(tx.transaction().clone())))
            .collect(),
        funding: vec![],
        options,
    };
    let (bytes, broker) = p
        .execution
        .with_config(|execution| {
            super::super::prepare(
                &config.process,
                initial,
                input,
                Parameters {
                    execution,
                    preparation: p.preparation,
                    state: ae_state::transport::Config {
                        limits: p.state,
                        existing_name_status_atoms: p.atoms.as_ref(),
                    },
                    overlays: p.overlays,
                    node_decode: p.node_decode,
                    rendering,
                    reporting_floor: None,
                },
                super::super::Policies {
                    native: policy.timeout.map(|_| control.clone()),
                    heap: policy.heap,
                    pool_check: false,
                    replay_hashes: Some(hashes),
                    reporting: None,
                    metering: None,
                },
            )
        })
        .map_err(Error::Encoding)?;
    control.check().map_err(Error::Control)?;
    let done = if let Some(budget) = budget {
        budget.input = budget
            .input
            .checked_sub(bytes.len())
            .ok_or(Error::Capacity)?;
        let metered = batch::Meter {
            inner: broker,
            budget: &mut budget.reads,
        };
        let done = process::run(config.process.clone(), bytes, metered, control.clone());
        if let Ok(bytes) = &done.result {
            budget.output = budget
                .output
                .checked_sub(bytes.len())
                .ok_or(Error::Capacity)?;
        }
        process::Completed {
            broker: done.broker.inner,
            result: done.result,
            observation: done.observation,
        }
    } else {
        process::run(config.process.clone(), bytes, broker, control.clone())
    };
    control.check().map_err(Error::Control)?;
    if done
        .broker
        .completion
        .as_ref()
        .is_some_and(|c| !c.completed)
    {
        if done.result.is_ok() {
            return Err(Error::Process(process::Error::Protocol));
        }
        if policy.timeout.is_some() {
            control.finish_native().map_err(Error::Control)?;
        }
    }
    match done.result {
        Ok(bytes) => match super::super::decode_reply(&bytes).map_err(Error::Reply)? {
            super::super::Reply::Done(v) => Ok(*v),
            super::super::Reply::Failed(e) => Err(Error::Worker(Box::new(e))),
        },
        Err(e) => Err(Error::Process(e)),
    }
}
