// aesc_fsm opening callbacks and handle_common_event_, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    AwaitingConnect,
    Initialized,
    AwaitingOpen,
}
impl State {
    pub fn name(self) -> &'static str {
        match self {
            Self::AwaitingConnect => "awaiting_connect",
            Self::Initialized => "initialized",
            Self::AwaitingOpen => "awaiting_open",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Signature,
    OtherPeer,
    Inband,
    PeerDisconnected,
    ClientDisconnected,
    Timeout,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Protocol,
    PeerDisconnected,
    ClientDisconnected,
    Timeout,
}
impl Stop {
    pub fn atom(self) -> Option<&'static str> {
        match self {
            Self::Protocol => Some("protocol_error"),
            Self::PeerDisconnected => Some("disconnect"),
            Self::ClientDisconnected => Some("client_disconnected"),
            Self::Timeout => None,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Postpone,
    Keep,
    Stop(Stop),
}
pub fn action(state: State, event: Event, keep_running: bool) -> Action {
    match event {
        Event::PeerDisconnected => Action::Stop(Stop::PeerDisconnected),
        Event::ClientDisconnected => Action::Stop(Stop::ClientDisconnected),
        Event::Timeout if state == State::AwaitingOpen && keep_running => Action::Keep,
        Event::Timeout => Action::Stop(Stop::Timeout),
        Event::Inband => Action::Keep,
        Event::Signature | Event::OtherPeer if state == State::AwaitingOpen => {
            Action::Stop(Stop::Protocol)
        }
        Event::Signature | Event::OtherPeer => Action::Postpone,
    }
}

#[cfg(test)]
mod tests;
