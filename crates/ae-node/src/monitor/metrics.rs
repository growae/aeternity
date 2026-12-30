use crate::operational_log::{Handle, Level, Sink};
use ae_sync::{
    observe::registry::{self, Kind, Value},
    routing::{Name, Part},
};
use num_bigint::BigInt;

const STATISTICS: [(&str, u64); 3] = [
    ("gen_stats.tx.total", 3_600_000),
    ("gen_stats.tx.monitoring", 3_600_000),
    ("gen_stats.microblocks.total", 3_600_000),
];

#[derive(Default)]
pub(super) struct Registration {
    next: usize,
    ticket: Option<registry::Ticket<()>>,
}

#[derive(Default)]
pub(super) struct Metrics {
    client: Option<registry::Client>,
    logging: Option<Handle>,
    pub errors: u64,
}
fn name(suffix: &str) -> Name {
    ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect()
}
impl Metrics {
    pub fn attach(client: Option<registry::Client>, logging: Option<Handle>) -> Self {
        Self {
            client,
            logging,
            errors: 0,
        }
    }

    fn ensure_scalars(&mut self, metrics: &[(&str, Kind)]) {
        if let Some(c) = self.client.clone() {
            for &(suffix, kind) in metrics {
                if let Err(error) = c
                    .ensure(&name(suffix), kind, true)
                    .and_then(|t| t.blocking_wait())
                {
                    self.failure("create", suffix, error);
                }
            }
        }
    }

    // aemon_publisher creates this group on start. Neither a single_tx nor
    // a timer callback re-creates missing metrics between starts.
    pub fn start_publisher(&mut self) {
        self.ensure_scalars(&[
            ("publisher.balance", Kind::Gauge),
            ("publisher.post_tx.success", Kind::Counter),
            ("publisher.post_tx.max_adjustment", Kind::Counter),
            ("publisher.post_tx.nonce_too_low", Kind::Counter),
            ("publisher.post_tx.nonce_too_high", Kind::Counter),
        ]);
    }

    pub fn install(client: Option<registry::Client>, logging: Option<Handle>) -> Self {
        let mut out = Self::attach(client, logging);
        out.ensure_scalars(&[
            ("forks.micro.count", Kind::Counter),
            ("chain.top.difficulty", Kind::Gauge),
        ]);
        out.ensure_histograms(&[
            ("forks.micro.height", 3_600_000),
            ("confirmation.delay", 0),
            ("block.propagation_time.key", 3_600_000),
            ("block.propagation_time.micro", 600_000),
            ("block.time_since_prev.key", 3_600_000),
            ("block.time_since_prev.micro", 600_000),
            ("block.tx.total.micro", 600_000),
            ("block.gas.total.micro", 600_000),
            ("block.gas.per_tx.micro", 120_000),
            ("block.size.per_tx.micro", 120_000),
        ]);
        out.ensure_histograms(&STATISTICS);
        out.ensure_histograms(&[
            ("publisher.queue.size", 0),
            ("publisher.queue.ttl_expired", 0),
        ]);
        out
    }
    // On one-for-one restart, ensure in order but never wait on a registry
    // reply in the coordinator. Retain at most one credit across ticks.
    pub(super) fn poll_registration(&mut self, pending: &mut Registration) -> bool {
        use std::{
            future::Future,
            pin::Pin,
            task::{Context, Poll, Waker},
        };
        let Some(client) = self.client.clone() else {
            return true;
        };
        let mut cx = Context::from_waker(Waker::noop());
        while let Some(&(suffix, span)) = STATISTICS.get(pending.next) {
            let ticket = match pending.ticket.take() {
                Some(ticket) => Ok(ticket),
                None => {
                    let mut options = registry::HistogramOptions::default();
                    options.config.time_span_ms = span;
                    client.ensure_histogram(&name(suffix), &options)
                }
            };
            let result = match ticket {
                Ok(mut ticket) => match Pin::new(&mut ticket).poll(&mut cx) {
                    Poll::Ready(result) => result,
                    Poll::Pending => {
                        pending.ticket = Some(ticket);
                        return false;
                    }
                },
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                self.failure("create", suffix, error);
            }
            pending.next += 1;
        }
        true
    }
    fn ensure_histograms(&mut self, metrics: &[(&str, u64)]) {
        if let Some(c) = self.client.clone() {
            for &(suffix, span) in metrics {
                let mut options = registry::HistogramOptions::default();
                if span > 0 {
                    options.config.time_span_ms = span;
                }
                if let Err(error) = c
                    .ensure_histogram(&name(suffix), &options)
                    .and_then(|t| t.blocking_wait())
                {
                    self.failure("create", suffix, error);
                }
            }
        }
    }
    pub(super) fn post_failure(&mut self, error: &super::Error) {
        use ae_storage::pool::{Failure, worker};
        let suffix = match error {
            super::Error::MaximumFeeAdjustments => Some("max_adjustment"),
            super::Error::Pool(worker::Error::Service(Failure::Policy(reason))) => {
                crate::runtime::pool_push_reason(reason)
            }
            _ => None,
        };
        if let Some(suffix) = suffix {
            self.value(&format!("publisher.post_tx.{suffix}"), 1);
        }
    }
    pub fn value(&mut self, suffix: &str, value: impl Into<BigInt>) {
        if let Some(error) = self
            .client
            .as_ref()
            .and_then(|c| c.update(&name(suffix), &Value::Integer(value.into())).err())
        {
            self.failure("update", suffix, error);
        }
    }
}

impl Metrics {
    fn failure(&mut self, action: &str, suffix: &str, error: registry::Error) {
        self.errors = self.errors.saturating_add(1);
        if let Some(log) = &self.logging {
            // aemon_metrics:log_error returns ok even when metric work failed.
            // Keep that best-effort boundary: no output I/O or log admission
            // error may replay or interrupt metric/chain/publication work.
            // These names/actions are fixed monitor call sites, not payloads.
            let _ = log.record(
                Sink::General,
                Level::Error,
                &format!(
                    "Monitoring metric {action} failed: ae.epoch.aemon.{suffix}; error = {error:?}"
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests;
