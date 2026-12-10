use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalExit {
    Requested,
    OwnerExited,
    Failed(Error),
}
impl LogicalExit {
    pub(super) fn from_error(error: Error) -> Self {
        if error == Error::Requested {
            Self::Requested
        } else {
            Self::Failed(error)
        }
    }
}

/// Custody of a closing session, including its event receiver and driver task.
/// Dropping a wait future keeps this owner alive; dropping the owner aborts the
/// session. Completion means the driver has been joined, not peer delivery.
#[must_use = "retain and join the closing session; dropping it aborts queued output"]
pub struct Closing {
    session: Session,
    result: Option<Error>,
    driver_result: Option<Error>,
}
impl Closing {
    pub(super) fn new(session: Session) -> Self {
        Self {
            session,
            result: None,
            driver_result: None,
        }
    }
    /// Wait for complete retirement without transferring ownership. None means
    /// only that this wait expired: the driver and its drain deadline survive.
    /// Cancelling this future also leaves the owner and accepted output intact.
    pub async fn wait_until(&mut self, deadline: Instant) -> Option<Error> {
        if let Some(result) = self.result {
            return Some(result);
        }
        tokio::time::timeout_at(deadline, self.complete())
            .await
            .ok()
    }
    /// Observe logical closure while retaining all final retirement custody.
    /// This does not join the driver or assert that output/OS cleanup finished.
    pub async fn wait_logical_until(&mut self, deadline: Instant) -> Option<LogicalExit> {
        let mut logical = self.session.sender.shared.logical.subscribe();
        tokio::time::timeout_at(deadline, async {
            loop {
                if let Some(reason) = *logical.borrow_and_update() {
                    return reason;
                }
                // This Closing owns Shared and therefore the watch sender.
                logical.changed().await.expect("owned logical status");
            }
        })
        .await
        .ok()
    }
    /// Request the existing abort policy. Retain this owner and join it to
    /// observe actual task retirement and release of queued output credits.
    pub fn abort(&self) {
        self.session.close();
    }
    pub async fn join(mut self) -> Error {
        self.complete().await
    }
    async fn complete(&mut self) -> Error {
        if let Some(result) = self.result {
            return result;
        }
        let result = if let Some(result) = self.driver_result {
            result
        } else {
            let result = self
                .session
                .task
                .as_mut()
                .expect("owned session task")
                .await
                .unwrap_or(Error::Aborted);
            drop(self.session.task.take());
            self.driver_result = Some(result);
            result
        };
        if let Some(cleanup) = &mut self.session.cleanup {
            while !*cleanup.borrow_and_update() {
                cleanup.changed().await.expect("owned socket completion");
            }
        }
        // Buffered incoming events belong to this retired receiver. Keeping a
        // completed Closing value must not keep their allocation credits alive.
        self.session.events.close();
        while self.session.events.try_recv().is_ok() {}
        self.result = Some(result);
        result
    }
}
