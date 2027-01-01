use super::*;
use serde_json::json;

pub(super) fn bounded(name: &str) -> Option<&str> {
    (name.len() <= 64).then_some(name)
}

pub(super) fn reply(
    trace: Option<&dyn ae_channels::diagnostics::Output>,
    step: jsonrpc::ReplyStep<'_>,
) {
    use jsonrpc::ReplyStep;
    let Some(trace) = trace.filter(|trace| trace.enabled()) else {
        return;
    };
    let (name, fields) = match step {
        ReplyStep::NoReply => ("reply", json!({"kind":"no_reply"})),
        ReplyStep::List => ("reply", json!({"kind":"list"})),
        ReplyStep::Item {
            index,
            error,
            has_id,
        } => (
            "reply",
            json!({"kind":if error {"error"} else {"item"},"index":index,"has_id":has_id}),
        ),
        ReplyStep::Notify { action, tag } => (
            "notify",
            json!({"action":bounded(action),"tag":tag.and_then(bounded)}),
        ),
    };
    trace.observe("websocket", name, &fields);
}

pub(super) struct Scope {
    pub observer: crate::channels::recording::Observer,
    returned: bool,
}
impl Scope {
    pub fn new(parent: &runtime::Handle) -> Self {
        let observer = parent
            .information
            .channel_services
            .recording()
            .observer("websocket");
        observer.event("started", || json!({}));
        Self {
            observer,
            returned: false,
        }
    }
    pub fn returned(&mut self, result: &Result<(), Error>) {
        self.returned = true;
        self.observer.event("returned", || {
            let error = result.as_ref().err();
            let mut fields = json!({"error":error.map(category)});
            // Several startup reasons share the same JSON-RPC error code.
            // Keep only the static reason already used to construct the reply.
            let start = match error {
                Some(Error::Fresh(start)) => Some(start.as_ref()),
                Some(Error::Returning(failure)) => match failure.as_ref() {
                    startup::returning::Error::Startup(start) => Some(start),
                    _ => None,
                },
                _ => None,
            };
            if let Some(reason) = start.and_then(commands::startup_reason) {
                fields["startup_reason"] = json!(reason);
            }
            fields
        });
    }
}
impl Drop for Scope {
    fn drop(&mut self) {
        if !self.returned {
            // The frontend future was dropped; this is not a join receipt for
            // the separate channel owner or its retained runtime resources.
            self.observer.event("cancelled", || json!({}));
        }
    }
}
fn category(error: &Error) -> &'static str {
    match error {
        Error::Configuration => "configuration",
        Error::Transport(_) => "transport",
        Error::Timeout => "timeout",
        Error::Capacity => "capacity",
        Error::Startup => "startup",
        Error::NativeStartup(_) => "native_startup",
        Error::Fresh(_) => "fresh",
        Error::Returning(_) => "returning",
        Error::Reconnect(_) => "reconnect",
        Error::StartupUse(_) => "startup_use",
        Error::ReturningChannel => "returning_channel",
        Error::Unsupported(_) => "unsupported",
        Error::ChannelChanged => "channel_changed",
        Error::OwnerClosed => "owner_closed",
        Error::OwnerException(_) => "owner_exception",
        Error::Report => "report",
    }
}

#[cfg(test)]
mod tests;
