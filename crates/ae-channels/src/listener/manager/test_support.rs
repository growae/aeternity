use super::{Error, Manager, SocketAddr};
use tokio::task::AbortHandle;

// No alternate listener or registry is constructed: these faults reach the
// original resources owned by the running application. Disabled by default.
pub fn listener_task(manager: &Manager, address: SocketAddr) -> Result<AbortHandle, Error> {
    let state = manager.shared.lock().map_err(|_| Error::Closed)?;
    state
        .entries
        .get(&address)
        .and_then(|entry| entry.listener.as_ref())
        .and_then(|listener| listener.task.as_ref())
        .map(|task| task.abort_handle())
        .ok_or(Error::NotFound)
}
pub fn panic_while_locked(manager: &Manager) -> ! {
    let _guard = manager.shared.lock().expect("healthy listener registry");
    panic!("injected listener registry panic");
}
