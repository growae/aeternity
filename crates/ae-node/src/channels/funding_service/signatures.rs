use super::*;

// The original funding handle remains connected across the live-session
// handoff. State names govern retries, as gen_statem does for postponed casts.
pub(in crate::channels) struct Inbox {
    receiver: mpsc::Receiver<Command>,
    deferred: VecDeque<(Option<&'static str>, Command)>,
    closed: bool,
}
impl Inbox {
    pub(super) fn new(receiver: mpsc::Receiver<Command>, queued: VecDeque<Command>) -> Self {
        Self {
            receiver,
            deferred: queued.into_iter().map(|command| (None, command)).collect(),
            closed: false,
        }
    }
    pub(in crate::channels) fn postpone(
        &mut self,
        state: &'static str,
        command: Command,
    ) -> Result<(), CommandError> {
        if self.deferred.len() == MAILBOX {
            return Err(CommandError::Capacity);
        }
        self.deferred.push_back((Some(state), command));
        Ok(())
    }
    pub(in crate::channels) fn replay(&mut self, state: &'static str) -> Option<Command> {
        let index = self
            .deferred
            .iter()
            .position(|(previous, _)| *previous != Some(state))?;
        Some(self.deferred.remove(index).expect("position").1)
    }
    async fn next(&mut self, state: &'static str) -> Command {
        if let Some(command) = self.replay(state) {
            return command;
        }
        if !self.closed {
            if let Some(command) = self.receiver.recv().await {
                return command;
            }
            self.closed = true;
        }
        std::future::pending().await
    }
}
pub(in crate::channels) async fn receive(
    inbox: &mut Option<Inbox>,
    state: &'static str,
) -> Command {
    match inbox {
        Some(inbox) => inbox.next(state).await,
        None => std::future::pending().await,
    }
}
pub(in crate::channels) fn tag(tag: SignTag) -> signing::Tag {
    match tag {
        SignTag::Create => signing::Tag::Create,
        SignTag::FundingCreated => signing::Tag::FundingCreated,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Accept,
    Postpone,
    Protocol,
}
pub(super) fn funding_action(phase: Phase, tag: SignTag) -> Action {
    match phase {
        Phase::AwaitingSignature(expected) if expected == tag => Action::Accept,
        Phase::AwaitingLocked => Action::Protocol,
        _ => Action::Postpone,
    }
}
#[cfg(test)]
mod tests;
