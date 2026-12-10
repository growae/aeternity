use super::*;

/// Owns both logical channel admission and the final transport join. A logical
/// wait releases application guards only after observing the session's exit;
/// ciphertext, credits and the driver remain owned until join completes.
#[must_use = "retain and join final transport cleanup after logical closure"]
pub struct Closing {
    session: session::Closing,
    admission: Option<admission::Owner>,
    listener: Option<manager::Lease>,
}
impl Closing {
    pub(super) fn new(
        session: Session,
        admission: admission::Owner,
        listener: Option<manager::Lease>,
    ) -> Self {
        Self {
            session: session.begin_shutdown(),
            admission: Some(admission),
            listener,
        }
    }
    pub async fn wait_logical_until(&mut self, deadline: Instant) -> Option<session::LogicalExit> {
        let reason = self.session.wait_logical_until(deadline).await;
        if reason.is_some() {
            self.admission.take();
            self.listener.take();
        }
        reason
    }
    /// Full joining retains application guards unless a logical wait already
    /// released them. This is also the bounded-owner fallback policy.
    pub async fn join(self) -> session::Error {
        self.session.join().await
    }
}
impl From<session::Closing> for Closing {
    fn from(session: session::Closing) -> Self {
        Self {
            session,
            admission: None,
            listener: None,
        }
    }
}
