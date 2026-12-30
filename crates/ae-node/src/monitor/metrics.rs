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
    on_chain_ready: bool,
    #[cfg(feature = "test-support")]
    pub(super) filter_started: bool,
    started: Option<std::time::Instant>,
    ticket: Option<registry::Ticket<()>>,
    #[cfg(feature = "test-support")]
    pub(super) hold: Option<std::sync::mpsc::Receiver<()>>,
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

    // Start is a serial publisher operation. A registry reply must not
    // stall TTL, chain observation or shutdown on the shared coordinator.
    pub(super) fn poll_publisher(
        &mut self,
        pending: &mut Registration,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), super::Error>> {
        self.poll_group(
            pending,
            cx,
            [
                ("publisher.balance", Kind::Gauge),
                ("publisher.post_tx.success", Kind::Counter),
                ("publisher.post_tx.max_adjustment", Kind::Counter),
                ("publisher.post_tx.nonce_too_low", Kind::Counter),
                ("publisher.post_tx.nonce_too_high", Kind::Counter),
            ],
            |client, suffix, kind| client.ensure(&name(suffix), kind, true),
            super::Error::PublisherMetricConflict,
        )
    }

    // Keep serial startup order without blocking shutdown on registry I/O.
    // The observer and publisher cannot run before this group completes.
    pub(super) fn poll_observers(
        &mut self,
        pending: &mut Registration,
        on_chain: impl FnOnce() -> std::task::Poll<Result<(), super::Error>>,
    ) -> std::task::Poll<Result<(), super::Error>> {
        #[derive(Clone, Copy)]
        enum Entry {
            Scalar(Kind),
            Histogram(u64),
        }
        use Entry::{Histogram, Scalar};
        let initial = [
            ("publisher.queue.size", Histogram(0)),
            ("publisher.queue.ttl_expired", Histogram(0)),
            ("forks.micro.count", Scalar(Kind::Counter)),
            ("forks.micro.height", Histogram(3_600_000)),
            ("confirmation.delay", Histogram(0)),
            ("block.propagation_time.key", Histogram(3_600_000)),
            ("block.propagation_time.micro", Histogram(600_000)),
            ("block.time_since_prev.key", Histogram(3_600_000)),
            ("block.time_since_prev.micro", Histogram(600_000)),
            ("block.tx.total.micro", Histogram(600_000)),
            ("block.gas.total.micro", Histogram(600_000)),
            ("block.gas.per_tx.micro", Histogram(120_000)),
            ("block.size.per_tx.micro", Histogram(120_000)),
            ("chain.top.difficulty", Scalar(Kind::Gauge)),
        ];
        if !pending.on_chain_ready {
            std::task::ready!(self.poll_group(
                pending,
                &mut std::task::Context::from_waker(std::task::Waker::noop()),
                initial,
                |client, suffix, entry| match entry {
                    Scalar(kind) => client.ensure(&name(suffix), kind, true),
                    Histogram(span) => Self::histogram(client, suffix, span),
                },
                super::Error::StartupMetricConflict,
            ))?;
            std::task::ready!(on_chain())?;
            pending.on_chain_ready = true;
            pending.next = 0;
        }
        self.poll_group(
            pending,
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
            STATISTICS,
            Self::histogram,
            super::Error::StartupMetricConflict,
        )
    }

    #[cfg(test)]
    pub(super) fn poll_install(
        &mut self,
        pending: &mut Registration,
    ) -> std::task::Poll<Result<(), super::Error>> {
        self.poll_observers(pending, || std::task::Poll::Ready(Ok(())))
    }

    #[cfg(test)]
    fn install(&mut self) -> Result<(), super::Error> {
        self.drive_registration(Self::poll_install)
    }

    #[cfg(test)]
    fn start_publisher(&mut self) -> Result<(), super::Error> {
        self.drive_registration(|metrics, pending| {
            metrics.poll_publisher(
                pending,
                &mut std::task::Context::from_waker(std::task::Waker::noop()),
            )
        })
    }

    #[cfg(test)]
    fn drive_registration(
        &mut self,
        poll: impl Fn(&mut Metrics, &mut Registration) -> std::task::Poll<Result<(), super::Error>>,
    ) -> Result<(), super::Error> {
        let mut pending = Registration::default();
        loop {
            if let std::task::Poll::Ready(result) = poll(self, &mut pending) {
                return result;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    fn histogram(
        client: &registry::Client,
        suffix: &str,
        span: u64,
    ) -> Result<registry::Ticket<()>, registry::Error> {
        let mut options = registry::HistogramOptions::default();
        if span > 0 {
            options.config.time_span_ms = span;
        }
        client.ensure_histogram(&name(suffix), &options)
    }
    // On one-for-one restart, ensure in order but never wait on a registry
    // reply in the coordinator. Retain at most one credit across ticks.
    pub(super) fn poll_registration(
        &mut self,
        pending: &mut Registration,
    ) -> std::task::Poll<Result<(), super::Error>> {
        self.poll_group(
            pending,
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
            STATISTICS,
            Self::histogram,
            super::Error::StatisticsMetricConflict,
        )
    }
    fn poll_group<T>(
        &mut self,
        pending: &mut Registration,
        cx: &mut std::task::Context<'_>,
        group: impl IntoIterator<Item = (&'static str, T)>,
        register: impl Fn(&registry::Client, &str, T) -> Result<registry::Ticket<()>, registry::Error>,
        conflict_error: fn(&'static str) -> super::Error,
    ) -> std::task::Poll<Result<(), super::Error>> {
        use std::{future::Future, pin::Pin, task::Poll};
        let Some(client) = self.client.clone() else {
            return Poll::Ready(Ok(()));
        };
        for (suffix, options) in group.into_iter().skip(pending.next) {
            // Each exometer_admin:ensure/3 is a separate five-second
            // gen_server:call/2. A full local queue means no call was sent.
            // Keep the entry and its original deadline until admitted.
            let elapsed = pending
                .started
                .get_or_insert_with(std::time::Instant::now)
                .elapsed();
            let expired = elapsed >= std::time::Duration::from_secs(5);
            let ticket = match pending.ticket.take() {
                Some(ticket) => Ok(ticket),
                None if expired => return self.registration_timeout(suffix),
                None => register(&client, suffix, options),
            };
            let result = match ticket {
                Ok(mut ticket) => match Pin::new(&mut ticket).poll(cx) {
                    // Prefer a completed reply if this observer tick ran late.
                    Poll::Ready(result) => result,
                    Poll::Pending if expired => return self.registration_timeout(suffix),
                    Poll::Pending => {
                        pending.ticket = Some(ticket);
                        return Poll::Pending;
                    }
                },
                Err(registry::Error::Busy) => return Poll::Pending,
                Err(error) => Err(error),
            };
            pending.started = None;
            if let Err(error) = result {
                self.failure("create", suffix, &error);
                // exometer_admin:ensure/3 exits on type mismatch or loss
                // of the admin process. An attached registry closing before
                // admission or dropping a queued reply aborts this worker.
                match error {
                    registry::Error::TypeMismatch => {
                        return Poll::Ready(Err(conflict_error(suffix)));
                    }
                    registry::Error::Closed => {
                        return Poll::Ready(Err(super::Error::MetricRegistrationUnavailable(
                            suffix,
                        )));
                    }
                    _ => (),
                }
            }
            pending.next += 1;
        }
        Poll::Ready(Ok(()))
    }
    fn registration_timeout(
        &mut self,
        suffix: &'static str,
    ) -> std::task::Poll<Result<(), super::Error>> {
        let error = super::Error::MetricRegistrationTimeout(suffix);
        self.failure("create", suffix, &error);
        std::task::Poll::Ready(Err(error))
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
    fn failure(&mut self, action: &str, suffix: &str, error: impl std::fmt::Debug) {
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
