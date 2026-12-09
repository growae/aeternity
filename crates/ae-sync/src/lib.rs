#![forbid(unsafe_code)]

#[cfg(test)]
extern crate self as ae_sync;
#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod test_support;

pub mod analytics;
pub mod bindings;
pub mod blocking;
pub mod chain;
pub mod conductor;
pub mod dry_run;
pub mod events;
pub mod gc_scan;
pub mod gossip;
pub mod http;
pub mod keys;
pub mod maintenance;
pub mod network;
pub mod observe;
mod owned;
pub mod parent_blocks;
pub mod parent_pins;
pub mod peer;
pub mod pool;
pub mod pool_gc;
pub mod preset_keys;
pub mod production_group;
pub mod quota;
pub mod registry;
pub mod resolver;
pub mod routing;
pub mod runtime;
mod tasks;
pub mod transport;
pub mod tx_pool_feedback;
pub mod tx_pool_push;
pub mod upnp;

pub mod resilience;

pub mod votes;

pub mod child_process;

// Dependency-neutral queue engine, shared with node frontends.
pub use ae_jobs as jobs;
