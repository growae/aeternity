use super::*;
use std::collections::BTreeMap;

#[derive(Debug)]
pub(in crate::channels) struct Solo {
    pub signed: Option<Vec<u8>>,
    pub waiting_unlock: bool,
    pub active: bool,
    pub push: bool,
    pub pushed: bool,
    pub watched: bool,
}

// A test-only copy of custody and input positions, not an ownership transfer.
#[derive(Debug)]
pub(in crate::channels) struct Snapshot {
    pub phase: Phase,
    pub observed: ae_chain::repository::Status,
    pub depth: Option<ae_channels::opening::Depth>,
    pub watcher_inputs: usize,
    pub retained_chain: bool,
    pub frames: usize,
    pub early_frames: usize,
    pub established_inputs: usize,
    pub driver_events: usize,
    pub driver_commands: usize,
    pub driver_rejection: bool,
    pub other_operations: [bool; 9],
    pub solo: Option<Solo>,
    pub cached_state: BTreeMap<&'static str, String>,
    pub cached_options: ae_channels::cache::Options,
}

impl Snapshot {
    pub fn drained(&self) -> bool {
        self.watcher_inputs == 0
            && !self.retained_chain
            && self.frames == 0
            && self.early_frames == 0
            && self.established_inputs == 0
            && self.driver_events == 0
            && self.driver_commands == 0
            && !self.driver_rejection
            && !self.other_operations.iter().any(|pending| *pending)
    }
}

impl Commands {
    pub(in crate::channels) async fn inspect_pending(
        &self,
        deadline: Instant,
    ) -> Result<Snapshot, CommandError> {
        let (reply, result) = oneshot::channel();
        let mut ticket = self.command(Kind::Inspection(Some(reply)), 512, deadline)?;
        if !matches!(ticket.wait(deadline).await?, Reply::Done) {
            return Err(CommandError::UnknownRequest);
        }
        timeout_at(deadline, result)
            .await
            .map_err(|_| CommandError::Timeout)?
            .map_err(|_| CommandError::Closed)?
    }
}

impl Driver {
    pub(super) async fn inspect_pending(
        &mut self,
        deadline: Instant,
    ) -> Result<Snapshot, CommandError> {
        let mut snapshot = self
            .session
            .inspect_pending(deadline)
            .await
            .map_err(|error| CommandError::Round(Box::new(error)))?;
        // events.len includes ready and postponed inputs. The inspection
        // command itself has already left the control receiver.
        snapshot.driver_events = self.inbox.events.len();
        snapshot.driver_commands = self.inbox.control.as_ref().map_or(0, |c| c.receiver.len());
        snapshot.driver_rejection = self.rejection.is_some();
        Ok(snapshot)
    }
}
