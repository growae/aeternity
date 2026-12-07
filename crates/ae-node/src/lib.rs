#![forbid(unsafe_code)]
#[cfg(test)]
extern crate self as ae_node;
pub mod admin;
pub mod application;
pub mod bootstrap;
pub mod channels;
pub mod cli;
pub mod configuration;
pub mod dev_mode;
pub mod dry_run_worker;
pub mod http;
pub mod hyperchain;
pub mod monitor;
pub mod operational_log;
pub mod pow;
#[cfg(unix)]
mod private_socket;
pub mod release;
pub mod runtime;
pub mod stratum;

#[cfg(all(test, unix))]
#[path = "../tests/common/admin_socket.rs"]
mod test_socket;

#[cfg(test)]
#[path = "../tests/common/execution_profile.rs"]
mod test_execution_profile;

pub mod plugins;
