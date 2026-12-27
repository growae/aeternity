//! Runtime bundle identity. This is neither consensus data nor an authenticity proof.
use std::{
    io::{self, Write},
    process::ExitCode,
};

pub const BUILD: &str = env!("AE_RUNTIME_BUILD");
pub const SOURCE: &str = env!("AE_RUNTIME_SOURCE");
pub const TARGET: &str = env!("AE_RUNTIME_TARGET");
pub mod control;
pub mod daemon;
pub mod keys_gen;
pub mod messages_hash;
#[cfg(unix)]
pub mod supervision;

#[derive(Clone, Copy)]
pub enum Binary {
    Node,
    Checker,
    DryRun,
    SchemaFetch,
}
impl Binary {
    pub fn name(self) -> &'static str {
        match self {
            Self::Node => "ae-node",
            Self::Checker => "ae-check-config",
            Self::DryRun => "ae-dry-run-worker",
            Self::SchemaFetch => "ae-schema-fetch",
        }
    }
}
pub fn identity(binary: Binary) -> serde_json::Value {
    serde_json::json!({
        "format": 1,
        "binary": binary.name(),
        "version": env!("CARGO_PKG_VERSION"),
        "revision": ae_sync::peer::info::REVISION,
        "source": SOURCE,
        "build": BUILD,
        "target": TARGET,
        "schema_protocol": 3,
        "dry_run_job": crate::dry_run_worker::JOB_PROTOCOL,
        "dry_run_reply": crate::dry_run_worker::REPLY_PROTOCOL,
    })
}
pub fn identity_command(binary: Binary) -> Option<ExitCode> {
    if std::env::args_os().skip(1).collect::<Vec<_>>()
        != [std::ffi::OsString::from("--runtime-identity")]
    {
        return None;
    }
    let output = writeln!(io::stdout().lock(), "{}", identity(binary));
    Some(if output.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
