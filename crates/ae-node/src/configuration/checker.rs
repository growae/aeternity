//! Offline file checking shared by the standalone and release entry points.
use super::Source;
use std::{ffi::OsString, io::Write, path::PathBuf, process::ExitCode};

#[derive(Debug)]
pub enum Arguments {
    File(PathBuf),
    Help,
    Usage,
}
impl Arguments {
    // Parse without reading files or consulting configuration/environment.
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Self {
        let mut args = args.into_iter();
        let Some(file) = args.next() else {
            return Self::Usage;
        };
        if args.next().is_some() {
            return Self::Usage;
        }
        if matches!(file.to_str(), Some("--help" | "-h")) {
            Self::Help
        } else {
            Self::File(file.into())
        }
    }
}

#[derive(Clone, Copy)]
pub enum Interface {
    Standalone,
    Release,
}

pub fn run(arguments: Arguments, interface: Interface) -> ExitCode {
    let release = matches!(interface, Interface::Release);
    let (code, output, diagnostic) = match arguments {
        Arguments::File(path) => match (Source {
            path,
            deprecated: false,
        })
        .read()
        {
            Ok(_) => (
                0,
                if release {
                    "OK\n"
                } else {
                    "Configuration is valid.\n"
                }
                .into(),
                String::new(),
            ),
            Err(error) => (1, String::new(), format!("{error}\n")),
        },
        other => {
            let code = if matches!(other, Arguments::Help) {
                0
            } else if release {
                1
            } else {
                2
            };
            // Custom-schema validation remains a separate compatibility
            // boundary; never accept and silently ignore a second argument.
            let usage = if release {
                "Usage: ae-node check_config FILE.json|FILE.yaml\n"
            } else {
                "Usage: ae-check-config FILE.json|FILE.yaml\n"
            };
            let usage =
                format!("{usage}Validate a node configuration file without starting services.\n");
            if release {
                (code, usage, String::new())
            } else {
                (code, String::new(), usage)
            }
        }
    };
    // Keep malformed-file values and OS paths out of diagnostics. A broken
    // output stream fails the command without panicking or starting services.
    if std::io::stdout()
        .lock()
        .write_all(output.as_bytes())
        .is_err()
        || std::io::stderr()
            .lock()
            .write_all(diagnostic.as_bytes())
            .is_err()
    {
        ExitCode::FAILURE
    } else {
        ExitCode::from(code)
    }
}
