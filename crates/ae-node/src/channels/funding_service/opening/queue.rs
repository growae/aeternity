use super::*;

pub(super) enum Queued {
    Command(Command),
    Peer(Received),
}
pub(in crate::channels::funding_service) struct Events {
    queued: VecDeque<(State, Queued)>,
    maximum: usize,
}
impl Default for Events {
    fn default() -> Self {
        Self {
            queued: VecDeque::new(),
            maximum: MAILBOX,
        }
    }
}
impl Events {
    pub(super) fn limit(&mut self, maximum: usize) {
        self.maximum = maximum.min(MAILBOX);
    }
    pub(super) fn push(&mut self, state: State, input: Queued) -> Result<(), Error> {
        if self.queued.len() >= self.maximum {
            return Err(Error::Capacity);
        }
        self.queued.push_back((state, input));
        Ok(())
    }
    pub(super) fn replay(&mut self, state: State) -> Option<Queued> {
        let index = self
            .queued
            .iter()
            .position(|(previous, _)| *previous != state)?;
        Some(self.queued.remove(index).expect("position").1)
    }
    pub(in crate::channels::funding_service) fn pop(&mut self) -> Option<Input> {
        self.queued.pop_front().map(|(_, input)| match input {
            Queued::Command(command) => Input::Command(command),
            Queued::Peer(frame) => Input::Peer(frame),
        })
    }
    pub(in crate::channels::funding_service) fn handoff(
        mut self,
        mut postponed: VecDeque<Received>,
    ) -> (VecDeque<Received>, VecDeque<Command>) {
        let mut signatures = VecDeque::new();
        while let Some(input) = self.pop() {
            match input {
                Input::Peer(frame) => postponed.push_back(frame),
                Input::Command(command) => signatures.push_back(command),
                _ => unreachable!("retained opening input"),
            }
        }
        (postponed, signatures)
    }
}

#[cfg(test)]
mod tests;
