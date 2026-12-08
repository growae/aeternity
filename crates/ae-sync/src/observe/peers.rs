use super::*;
use crate::registry::worker::Metrics;

pub(super) type Read = Pin<Box<dyn Future<Output = Result<Metrics, Error>> + Send>>;

pub(super) async fn wait(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}
impl Service {
    pub(super) fn peer_count_deadline(&self) -> Result<Option<Instant>, Error> {
        let Some(fallback) = self.config.peer_count_interval else {
            return Ok(None);
        };
        let timeout = self
            .config
            .peer_count_policy
            .as_ref()
            .map_or(Ok(fallback), |source| {
                source.timeout(ae_p2p::connection_policy::Timeout::PeerCount)
            })
            .map_err(Error::Policy)?;
        Instant::now()
            .checked_add(timeout)
            .map(Some)
            .ok_or(Error::Time)
    }
    pub(super) fn count_peers(&mut self) {
        let network = self.sources.network.clone();
        let timeout = self.config.sample_timeout;
        self.peer_counts = Some(Box::pin(async move {
            tokio::time::timeout(timeout, async {
                network
                    .metrics()
                    .map_err(|_| Error::Sample)?
                    .wait()
                    .await
                    .map_err(|_| Error::Sample)
            })
            .await
            .map_err(|_| Error::Timeout)?
        }));
    }
    pub(super) fn peer_counted(&mut self, result: Result<Metrics, Error>) {
        match result {
            Ok(metrics) => {
                self.current.peer_count_samples = self.current.peer_count_samples.saturating_add(1);
                let counts = metrics.registry.counts;
                let message = match crate::registry::limit::message(
                    counts.outbound,
                    &metrics.maximum_outbound,
                    counts.inbound,
                    &metrics.maximum_inbound,
                    metrics.verified,
                    metrics.unverified,
                    metrics.standby,
                ) {
                    Ok(message) => message,
                    Err(_) => {
                        self.current.peer_count_errors =
                            self.current.peer_count_errors.saturating_add(1);
                        self.current.last_error = Some(Error::Sample);
                        return;
                    }
                };
                if let Some(log) = &self.config.peer_log {
                    log.record(&message);
                }
                self.record("peers", json!({
                    "outbound": counts.outbound, "maximum_outbound": crate::registry::limit::json(&metrics.maximum_outbound),
                    "inbound": counts.inbound, "maximum_inbound": crate::registry::limit::json(&metrics.maximum_inbound),
                    "verified": metrics.verified, "unverified": metrics.unverified, "standby": metrics.standby,
                    "message": message
                }));
            }
            Err(error) => {
                self.current.peer_count_errors = self.current.peer_count_errors.saturating_add(1);
                self.current.last_error = Some(error);
            }
        }
    }
}
