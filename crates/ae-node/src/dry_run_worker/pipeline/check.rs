// aehttp_dispatch_int:GetCheckTxInPool with aec_dry_run's includability profile.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_mempool::pool::{Location, Signed};

pub trait PoolSource: Source {
    fn pool_transaction(
        &mut self,
        hash: Hash256,
    ) -> Result<Option<(Location, Arc<Signed>)>, Self::Error>;
}
impl Reservation {
    // The complete lookup, state selection and child execution share one
    // admitted job and immutable source. No nested admission or live relookup.
    pub fn submit_check<S: PoolSource>(
        self,
        hash: Hash256,
        capture: impl FnOnce(&Control) -> Result<Captured<S>, S::Error> + Send + 'static,
    ) -> Result<Ticket<Completed<S>>, admission::Error>
    where
        S::Error: Send + 'static,
    {
        self.reservation.submit_phased(move |control| {
            let mut captured = None;
            let mut selected = None;
            let mut repository = None;
            let response = run(
                &self.config,
                hash,
                capture,
                &control,
                &mut captured,
                &mut selected,
                &mut repository,
            );
            let response = match response {
                Err(Error::Configuration(_)) => {
                    status("unhandled", self.config.process.output_bytes)
                }
                Err(Error::Control(e)) if failure::native_admission(e).is_some() => {
                    status("unhandled", self.config.process.output_bytes)
                }
                other => other,
            };
            Completed {
                captured,
                selected,
                repository,
                response,
            }
        })
    }
}
fn status<E, S>(value: &str, maximum: usize) -> Result<Response, Error<E, S>> {
    encoded(200, &json!({"status":value}), maximum)
}
fn run<S: PoolSource>(
    config: &Config,
    hash: Hash256,
    capture: impl FnOnce(&Control) -> Result<Captured<S>, S::Error>,
    control: &Control,
    retained: &mut Option<Captured<S>>,
    selected: &mut Option<Selected<S>>,
    repository: &mut Option<super::super::repository::Selection>,
) -> Result<Response, Error<S::Error, S::SelectionError>> {
    let maximum = config.process.output_bytes;
    control.check().map_err(Error::Control)?;
    *retained = Some(capture(control).map_err(Error::Capture)?);
    control.check().map_err(Error::Control)?;
    let captured = retained.as_mut().expect("captured check source");
    if captured.parameters.preparation.work_bytes > config.work_bytes {
        return Err(Error::Capacity);
    }
    let tx = match captured
        .source
        .pool_transaction(hash)
        .map_err(Error::Capture)?
    {
        Some((Location::Block(_), _)) => return status("included", maximum),
        Some((Location::Pool, tx)) => tx,
        _ => return encoded(404, &json!({"reason":"tx_not_found"}), maximum),
    };
    control.check().map_err(Error::Control)?;
    let native_timeout = match captured.timeout_policy.take() {
        Some(read) => Some(read(core::Profile::Includability).map_err(Error::Configuration)?),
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
            return status("unhandled", maximum);
        }
        bytes
    } else {
        None
    };
    control.check().map_err(Error::Control)?;
    let Some(top) = captured.source.top_hash().map_err(Error::Capture)? else {
        return status("unhandled", maximum);
    };
    let initial = if let Some(selection) = captured.source.worker_selection(top) {
        *repository = Some(selection.clone());
        super::super::Initial::Repository(selection)
    } else {
        let view = match captured.source.select(top) {
            Ok(v) => v,
            Err(_) => return status("unhandled", maximum),
        };
        *selected = Some(view.clone());
        super::super::Initial::Selected(view)
    };
    let p = &captured.parameters;
    let mut options = captured.options.clone();
    options.profile = core::Profile::Includability;
    options.tx_events = false;
    let size = tx.transaction().view().wire_size();
    if tx.transaction().view().layers().len() > p.preparation.transaction.max_layers
        || size > p.preparation.encoded_bytes
        || size > p.preparation.work_bytes
        || size > config.process.input_bytes
    {
        return Err(Error::Capacity);
    }
    let input = super::super::Request {
        inputs: vec![core::prepare::Input::Transaction(Box::new(
            tx.transaction().clone(),
        ))],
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
                    rendering: p.rendering,
                    reporting_floor: None,
                },
                super::super::Policies {
                    native: native_timeout.map(|_| control.clone()),
                    heap,
                    reporting: None,
                    metering: None,
                    pool_check: true,
                    replay_hashes: None,
                },
            )
        })
        .map_err(Error::Encoding)?;
    control.check().map_err(Error::Control)?;
    let done = process::run(config.process.clone(), bytes, broker, control.clone());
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
        if native_timeout.is_some() {
            control.finish_native().map_err(Error::Control)?;
        }
    }
    match done.result {
        Ok(bytes) => match super::super::decode_reply(&bytes).map_err(Error::Reply)? {
            super::super::Reply::Done(v) => encoded(
                if v.body.get("status").is_some() {
                    200
                } else {
                    500
                },
                &v.body,
                maximum,
            ),
            super::super::Reply::Failed(e)
                if failure::worker(&e).is_some()
                    || (e.stage == super::super::Stage::State
                        && e.kind == super::super::Kind::Operational) =>
            {
                status("unhandled", maximum)
            }
            super::super::Reply::Failed(e) => Err(Error::Worker(Box::new(e))),
        },
        Err(e) if failure::process(&e).is_some() => status("unhandled", maximum),
        Err(e) => Err(Error::Process(e)),
    }
}
