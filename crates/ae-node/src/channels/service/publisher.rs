use super::*;
use serde_json::json;

#[derive(Clone)]
pub(super) struct Publisher {
    state: watch::Sender<State>,
    observer: crate::channels::recording::Observer,
    owner: u64,
    publish: std::sync::Arc<std::sync::Mutex<()>>,
}
impl Publisher {
    pub(super) fn new(
        parent: &runtime::Handle,
        id: crate::channels::registry::Id,
        phase: Phase,
    ) -> (Self, watch::Receiver<State>) {
        let (state, receiver) = watch::channel(State {
            phase,
            updates: None,
        });
        let publisher = Self {
            state,
            observer: parent
                .information
                .channel_services
                .recording()
                .observer("service"),
            owner: id.trace_id(),
            publish: Default::default(),
        };
        publisher.observer.event(
            "phase",
            || json!({"owner":publisher.owner,"from":null,"to":name(phase)}),
        );
        (publisher, receiver)
    }
    pub(super) fn send_replace(&self, state: State) {
        let _publish = self.publish.lock().unwrap_or_else(|e| e.into_inner());
        let phase = state.phase;
        let old = self.state.send_replace(state).phase;
        if old != phase {
            self.observer.event(
                "phase",
                || json!({"owner":self.owner,"from":name(old),"to":name(phase)}),
            );
        }
    }
}
fn name(phase: Phase) -> &'static str {
    match phase {
        Phase::Funding => "funding",
        Phase::Recovery => "recovery",
        Phase::Reconnect => "reconnect",
        Phase::Updates => "updates",
        Phase::Handoff => "handoff",
        Phase::Finished => "finished",
    }
}
