use super::{Error, Event, Shared};
use std::{collections::VecDeque, sync::Arc, sync::atomic::Ordering, time::Duration};
use tokio::{sync::mpsc, time::Instant};

pub(super) struct Report {
    at: Instant,
    permit: mpsc::OwnedPermit<Event>,
}

pub(super) fn schedule(
    events: &mpsc::Sender<Event>,
    reports: &mpsc::Sender<Report>,
    delay: Duration,
) -> Result<(), Error> {
    let at = Instant::now().checked_add(delay).ok_or(Error::Clock)?;
    let permit = events
        .clone()
        .try_reserve_owned()
        .map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => Error::Capacity,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
    reports
        .try_send(Report { at, permit })
        .map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => Error::Capacity,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })
}

/// Reuses the existing ticker task. Every request/deadline owns exactly one
/// event-channel permit, so their combined count plus queued events cannot
/// exceed pending_events. No task or payload snapshot is created per report.
pub(super) async fn tick<
    V: Clone + Send + 'static,
    E: Copy + Send + 'static,
    R: Clone + Send + 'static,
>(
    shared: Arc<Shared<V, E, R>>,
    sender: mpsc::Sender<Event>,
    mut sample_at: Instant,
    period: Duration,
    mut requests: mpsc::Receiver<Report>,
) -> Result<(), Error> {
    let mut stop = shared.stop.subscribe();
    let mut pending: VecDeque<Report> = VecDeque::new();
    loop {
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        // A single worker produces monotonically ordered deadlines. Draining
        // cannot exceed the existing event allowance: no permits are released
        // here, and no producer can reserve another after that allowance fills.
        while let Ok(report) = requests.try_recv() {
            pending.push_back(report);
        }
        let report_due = pending.front().is_some_and(|report| report.at <= sample_at);
        let next = if report_due {
            pending.front().unwrap().at
        } else {
            sample_at
        };
        tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            report = requests.recv() => {
                match report {
                    Some(report) => pending.push_back(report),
                    None => {
                        // The worker owns the only sender. Normal stop wins
                        // above; unexpected disappearance must close admission
                        // and release retained deadlines with a visible failure.
                        shared.failed(Error::Driver);
                        return Err(Error::Driver);
                    },
                }
                continue;
            },
            _ = tokio::time::sleep_until(next) => {},
        }
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        if report_due {
            // Earlier deadlines precede later periodic ticks. Equal-deadline
            // reports win locally; no exact native cross-process tie is claimed.
            let report = pending.pop_front().unwrap();
            drop(report.permit.send(Event::Report));
        } else {
            if let Err(error) = sender.try_send(Event::Sample) {
                let error = match error {
                    mpsc::error::TrySendError::Full(_) => Error::Capacity,
                    mpsc::error::TrySendError::Closed(_) => Error::Closed,
                };
                shared.failed(error);
                return Err(error);
            }
            sample_at = match sample_at.checked_add(period) {
                Some(next) => next,
                None => {
                    shared.failed(Error::Clock);
                    return Err(Error::Clock);
                }
            };
        }
        // Preserve overdue deadlines without a completion-relative reset.
        tokio::task::yield_now().await;
    }
    // Every ordinary return drops pending and requests, releasing all permits.
}

#[cfg(test)]
mod tests;
