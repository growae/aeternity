#![forbid(unsafe_code)]
use ae_node::configuration::checker::{self, Arguments, Interface};
use std::process::ExitCode;

// Like the native check_config command, this validates the file only; it
// neither applies AE__ overrides nor starts node services.
fn main() -> ExitCode {
    checker::run(
        Arguments::parse(std::env::args_os().skip(1)),
        Interface::Standalone,
    )
}
