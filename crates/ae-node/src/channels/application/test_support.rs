use super::*;
use crate::channels::registry::{self, Resident};

#[derive(Clone, Copy)]
pub enum Registry {
    Admission,
    Listeners,
}

// Integration tests reach the running application's actual owners. These
// helpers create no replacement registry and are absent from default builds.
pub fn panic_while_locked(parent: &runtime::Handle, registry: Registry) -> ! {
    let shared = &parent.information.channel_services.0;
    match registry {
        Registry::Admission => {
            admission::test_support::panic_while_locked(&shared.settings.admission)
        }
        Registry::Listeners => manager::test_support::panic_while_locked(&shared.manager),
    }
}

pub fn resident(
    parent: &runtime::Handle,
    id: registry::Id,
) -> Result<Option<Resident>, registry::Error> {
    parent.information.channel_registry.resident(id)
}

// A recovering responder has an owner before it registers public role aliases.
pub fn residents(parent: &runtime::Handle) -> Result<Vec<Resident>, registry::Error> {
    parent.information.channel_registry.retained_residents()
}

// Operational snapshots intentionally remain unavailable after mutex poison;
// cleanup completion is a separate predicate on the retained owners.
pub fn joined(parent: &runtime::Handle) -> bool {
    parent.information.channel_services.joined()
}

pub fn available_transport_bytes(parent: &runtime::Handle) -> (usize, usize) {
    parent
        .information
        .channel_services
        .0
        .settings
        .budget
        .available()
}
