#![forbid(unsafe_code)]
use ae_node::configuration::checker::{self, Arguments, Interface};
use std::process::ExitCode;

// Like the native check_config command, this validates the file only; it
// neither applies AE__ overrides nor starts node services.
fn main() -> ExitCode {
    if let Some(code) = ae_node::release::identity_command(ae_node::release::Binary::Checker) {
        return code;
    }
    checker::run(
        Arguments::parse(std::env::args_os().skip(1)),
        Interface::Standalone,
    )
}
