use ae_sync::{
    observe::registry::{self, Kind, Value},
    routing::{Name, Part},
};
use num_bigint::BigInt;

#[derive(Default)]
pub(super) struct Metrics {
    client: Option<registry::Client>,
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
    pub fn install(client: Option<registry::Client>) -> Self {
        let mut out = Self { client, errors: 0 };
        if let Some(c) = &out.client {
            for (suffix, kind) in [
                ("forks.micro.count", Kind::Counter),
                ("chain.top.difficulty", Kind::Gauge),
                ("publisher.balance", Kind::Gauge),
                ("publisher.balance.not_found", Kind::Counter),
                ("publisher.post_tx.success", Kind::Counter),
                ("publisher.post_tx.error", Kind::Counter),
                ("publisher.post_tx.max_adjustment", Kind::Counter),
                ("publisher.post_tx.nonce_too_low", Kind::Counter),
                ("publisher.post_tx.nonce_too_high", Kind::Counter),
            ] {
                if c.ensure(&name(suffix), kind, true)
                    .and_then(|t| t.blocking_wait())
                    .is_err()
                {
                    out.errors += 1;
                }
            }
            for (suffix, span) in [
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
                ("gen_stats.tx.total", 3_600_000),
                ("gen_stats.tx.monitoring", 3_600_000),
                ("gen_stats.microblocks.total", 3_600_000),
                ("publisher.queue.size", 0),
                ("publisher.queue.ttl_expired", 0),
            ] {
                let mut options = registry::HistogramOptions::default();
                if span > 0 {
                    options.config.time_span_ms = span;
                }
                if c.ensure_histogram(&name(suffix), &options)
                    .and_then(|t| t.blocking_wait())
                    .is_err()
                {
                    out.errors += 1;
                }
            }
        }
        out
    }
    pub fn value(&mut self, suffix: &str, value: impl Into<BigInt>) {
        if self.client.as_ref().is_some_and(|c| {
            c.update(&name(suffix), &Value::Integer(value.into()))
                .is_err()
        }) {
            self.errors = self.errors.saturating_add(1);
        }
    }
}
