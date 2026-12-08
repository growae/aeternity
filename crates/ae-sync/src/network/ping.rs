use super::*;
use std::future::Future;
use tokio::time::Instant;

// A queued event owns bounded completion slots, but no callback deadline yet.
// Consuming this event without a result is abandonment, not queue refusal.
pub struct QueuedPing {
    pub token: policy::Token,
    pub client: net::Client,
    timeout: Duration,
    started: oneshot::Sender<Instant>,
    reply: oneshot::Sender<PingResult>,
}
impl QueuedPing {
    pub(crate) fn start(self) -> Result<Box<Ping>, Error> {
        let deadline = Instant::now()
            .checked_add(self.timeout)
            .ok_or(Error::TimeOverflow)?;
        self.started.send(deadline).map_err(|_| Error::Closed)?;
        Ok(Box::new(Ping {
            token: self.token,
            client: self.client,
            deadline,
            reply: self.reply,
        }))
    }
    pub(crate) fn refuse(self) -> bool {
        self.reply
            .send(PingResult {
                success: None,
                processed: None,
            })
            .is_ok()
    }
    pub(crate) async fn suppressed(self) -> bool {
        let (processed, receiver) = oneshot::channel();
        if self
            .reply
            .send(PingResult {
                success: Some(true),
                processed: Some(processed),
            })
            .is_err()
        {
            return false;
        }
        receiver.await.is_ok()
    }
}
pub(super) fn queued(
    token: policy::Token,
    client: net::Client,
    timeout: Duration,
) -> (QueuedPing, impl Future<Output = Option<PingResult>> + Send) {
    let (started, grant) = oneshot::channel();
    let (reply, response) = oneshot::channel();
    (
        QueuedPing {
            token,
            client,
            timeout,
            started,
            reply,
        },
        wait(grant, response),
    )
}
async fn wait(
    grant: oneshot::Receiver<Instant>,
    mut response: oneshot::Receiver<PingResult>,
) -> Option<PingResult> {
    let deadline = tokio::select! {
        biased;
        result = &mut response => return result.ok(),
        result = grant => match result {
            Ok(deadline) => deadline,
            Err(_) => return response.try_recv().ok(),
        },
    };
    tokio::select! {
        biased;
        result = &mut response => result.ok(),
        _ = tokio::time::sleep_until(deadline) => response.try_recv().ok(),
    }
}

#[cfg(test)]
mod tests;
