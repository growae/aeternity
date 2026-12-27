//! File checking shared by the standalone and release entry points.
use super::{Error, custom, files};
use std::{
    ffi::OsString,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
};

#[derive(Debug)]
pub enum Arguments {
    File {
        path: PathBuf,
        schema: Option<PathBuf>,
    },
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
        let schema = args.next().map(PathBuf::from);
        if args.next().is_some() {
            return Self::Usage;
        }
        if schema.is_none() && matches!(file.to_str(), Some("--help" | "-h")) {
            Self::Help
        } else {
            Self::File {
                path: file.into(),
                schema,
            }
        }
    }
}

#[derive(Clone, Copy)]
pub enum Interface {
    Standalone,
    Release,
}

// The original bin/check_config resolves its schema in the enclosing
// release. A Rust installation can also ship only the embedded schema.
// Never substitute that default for a present but unreadable schema.
fn check(path: &Path, schema: Option<&Path>) -> Result<(), Error> {
    if let Some(schema) = schema {
        return custom::check_files(path, schema);
    }
    let exe = std::env::current_exe().map_err(|e| Error::Io(e.kind()))?;
    if let Some(root) = exe
        .parent()
        .filter(|bin| bin.ends_with("bin"))
        .and_then(Path::parent)
    {
        let candidate = root.join("data/aeternity_config_schema.json");
        match candidate.symlink_metadata() {
            Ok(_) => return custom::check_files(path, &candidate),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::Io(e.kind())),
        }
    }
    files::read(path).map(|_| ())
}

pub fn run(arguments: Arguments, interface: Interface) -> ExitCode {
    let release = matches!(interface, Interface::Release);
    let (code, output, diagnostic) = match arguments {
        Arguments::File { path, schema } => match check(&path, schema.as_deref()) {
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
        Arguments::Usage if release => (
            1,
            "Usage: check_config file [schema]\n".into(),
            String::new(),
        ),
        other => {
            let code = if matches!(other, Arguments::Help) {
                0
            } else {
                2
            };
            let usage = if release {
                "Usage: ae-node check_config FILE.json|FILE.yaml [SCHEMA.json]\n"
            } else {
                "Usage: ae-check-config FILE.json|FILE.yaml [SCHEMA.json]\n"
            };
            let usage = format!(
                "{usage}Validate a node configuration file without starting services.\nWithout an explicit schema, use data/aeternity_config_schema.json beside the release bin directory when installed, otherwise the embedded schema.\n"
            );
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
