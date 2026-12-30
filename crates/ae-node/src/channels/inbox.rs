use super::{funding, funding_service, update_service};
use ae_channels::noise::session::Received;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{Semaphore, mpsc};

pub(super) const MAILBOX: usize = 32;
pub(super) const BYTES: usize = 16 << 20;

pub(super) enum Input {
    FundingSignature(funding_service::Command),
    Command(update_service::Command),
    Peer(Received),
    Event(funding::Event),
    Down,
    Timeout(String),
}
impl Input {
    pub fn event(event: funding::Event) -> Self {
        match event {
            funding::Event::Peer(frame) => Self::Peer(frame),
            event => Self::Event(event),
        }
    }
}
pub(super) struct Control {
    pub sender: mpsc::Sender<Input>,
    pub receiver: mpsc::Receiver<Input>,
    pub bytes: Arc<Semaphore>,
    pub command_slots: Option<Arc<Semaphore>>,
    ordered_client: Option<super::client::ClientId>,
}
impl Default for Control {
    fn default() -> Self {
        let (sender, receiver) = mpsc::channel(MAILBOX);
        Self {
            sender,
            receiver,
            bytes: Arc::new(Semaphore::new(BYTES)),
            command_slots: None,
            ordered_client: None,
        }
    }
}

impl Control {
    // Native client DOWN and gen_statem calls share a FIFO. Reserve one
    // slot for the original restored receiver before exposing its commands.
    // The ordinary bound remains MAILBOX even after a frontend replacement.
    pub fn restored(client: &mut super::client::Receiver) -> Self {
        let (sender, receiver) = mpsc::channel(MAILBOX + 1);
        client.order_down(sender.clone().try_reserve_owned().expect("fresh mailbox"));
        Self {
            sender,
            receiver,
            bytes: Arc::new(Semaphore::new(BYTES)),
            command_slots: Some(Arc::new(Semaphore::new(MAILBOX))),
            ordered_client: Some(client.id()),
        }
    }
    pub fn orders_down(&self, id: Option<super::client::ClientId>) -> bool {
        self.ordered_client.is_some() && self.ordered_client == id
    }
    pub async fn receive(&mut self, id: Option<super::client::ClientId>) -> Option<Input> {
        loop {
            let mut input = self.receiver.recv().await?;
            match &mut input {
                Input::Down => {
                    // A settlement handoff may already have detached this
                    // receiver. Its queued DOWN must never affect a successor.
                    if self.ordered_client.take() != id || id.is_none() {
                        continue;
                    }
                }
                Input::Command(command) => drop(command.mailbox_slot.take()),
                _ => (),
            }
            return Some(input);
        }
    }
}

// gen_statem retries the entire postponed batch on a state change. Remaining
// ready events stay ready even if another transition revisits their old state.
pub(super) struct Replay<T> {
    ready: VecDeque<T>,
    postponed: VecDeque<T>,
    state: Option<&'static str>,
    maximum: usize,
}
impl<T> Default for Replay<T> {
    fn default() -> Self {
        Self {
            ready: VecDeque::new(),
            postponed: VecDeque::new(),
            state: None,
            maximum: MAILBOX,
        }
    }
}
impl<T> Replay<T> {
    pub fn has_capacity(&self) -> bool {
        self.len() < self.maximum
    }
    pub fn len(&self) -> usize {
        self.ready.len() + self.postponed.len()
    }
    pub fn limit(&mut self, maximum: usize) {
        self.maximum = maximum.min(MAILBOX);
    }
    pub fn enter(&mut self, state: &'static str) {
        if self.state != Some(state) {
            self.postponed.append(&mut self.ready);
            std::mem::swap(&mut self.ready, &mut self.postponed);
            self.state = Some(state);
        }
    }
    pub fn replay(&mut self, state: &'static str) -> Option<T> {
        self.enter(state);
        self.ready.pop_front()
    }
    pub fn postpone(&mut self, state: &'static str, input: T) -> Result<(), ()> {
        self.enter(state);
        if self.len() >= self.maximum {
            return Err(());
        }
        self.postponed.push_back(input);
        Ok(())
    }
    pub fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        self.ready.retain(&mut keep);
        self.postponed.retain(keep);
    }
    pub fn front(&self) -> Option<&T> {
        self.ready.front()
    }
    pub fn pop(&mut self) -> Option<T> {
        self.ready.pop_front()
    }
    pub fn push_front(&mut self, input: T) -> Result<(), ()> {
        if self.len() >= self.maximum {
            return Err(());
        }
        self.ready.push_front(input);
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Inbox {
    pub control: Option<Control>,
    pub events: Replay<Input>,
}
impl Inbox {
    pub fn retire_peers(&mut self) {
        self.events.retain(|input| {
            !matches!(
                input,
                Input::Peer(_) | Input::Event(funding::Event::Peer(_))
            )
        });
    }
    pub fn pending(&self) -> usize {
        self.events.len() + self.control.as_ref().map_or(0, |c| c.receiver.len())
    }
    pub fn event(&mut self, state: Option<&'static str>) -> Result<Option<funding::Event>, ()> {
        if let Some(state) = state {
            self.events.enter(state);
        }
        match self.events.front() {
            Some(Input::Peer(_) | Input::Event(_)) => match self.events.pop().expect("front") {
                Input::Peer(peer) => Ok(Some(funding::Event::Peer(peer))),
                Input::Event(event) => Ok(Some(event)),
                _ => unreachable!(),
            },
            Some(_) => Err(()),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests;
