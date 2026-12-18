use crate::runtime;
use ae_chain::repository::retention::Reachability;
use ae_storage::gc::worker::Client;

// No configured owner means disabled. An owner between generations is
// unavailable, which only affects paths that need a reachability check.
pub(super) fn capture(parent: &runtime::Handle) -> (Option<Client>, Option<Reachability>) {
    let Some(binding) = parent.worker_bindings().and_then(|b| b.gc) else {
        return (None, Some(Reachability::Disabled));
    };
    let Some(client) = binding.current() else {
        return (None, None);
    };
    let access = client.reachability();
    (Some(client), access)
}

pub(super) fn replaced(parent: &runtime::Handle, old: Option<&Client>) -> bool {
    old.is_some_and(|old| {
        old.reachability().is_none()
            || parent
                .worker_bindings()
                .and_then(|b| b.gc)
                .and_then(|b| b.current())
                .is_none_or(|live| !old.same_worker(&live))
    })
}
