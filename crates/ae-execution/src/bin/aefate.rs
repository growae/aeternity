#![forbid(unsafe_code)]
// Standalone FATE execution over temporary state. The original aefate
// escript supplies no protocol, VM version or gas. Keep these explicit.
use ae_execution::standalone::{self, Outcome, Profile};
use ae_protocol::Protocol;
use ae_vm_fate::{
    Limits, abi,
    diagnostic::{self, Style},
    native,
    types::Version,
};
use std::{
    ffi::OsString,
    fs::File,
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
};

const USAGE: &str =
    "Usage: aefate [-v] [--protocol N] [--vm N] [--gas N] FILE 'function(arguments)'
  FILE                     Serialized FATE bytecode
  -v, --verbose            Show code, chain context and execution outcome
  -h, --help               Show this message
  --protocol N             4 Lima, 5 Iris, 6 Ceres (default), 7 Arcus, 8 Salus
  --vm N                   VM 5, 7 or 8 (defaults to the version at the fork)
  --gas N                  Initial gas (default 10000)
Runs on the in-memory ae_dev chain at height 50 with zero call value.";

struct Call {
    file: PathBuf,
    expression: String,
    verbose: bool,
    profile: Profile,
}
fn options(mut args: impl Iterator<Item = OsString>) -> Result<Option<Call>, String> {
    let mut positional = Vec::new();
    let mut protocol = 6;
    let mut vm = None;
    let mut gas = 10000;
    let mut verbose = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("-h" | "--help") => return Ok(None),
            Some("-v" | "--verbose") => verbose = true,
            Some("--") => {
                positional.extend(args);
                break;
            }
            Some(key @ ("--protocol" | "--gas" | "--vm")) => {
                let n = args
                    .next()
                    .and_then(|v| v.to_str()?.parse::<u64>().ok())
                    .ok_or_else(|| format!("invalid or missing value for {key}"))?;
                match key {
                    "--protocol" => protocol = n,
                    "--vm" => vm = Some(n),
                    _ => gas = n,
                }
            }
            Some(v) if v.starts_with('-') => return Err(format!("unknown option {v}")),
            _ => positional.push(arg),
        }
    }
    let mut fields = positional.into_iter();
    let file = fields.next().ok_or("no input source file")?.into();
    let expression = fields
        .next()
        .ok_or("no call")?
        .into_string()
        .map_err(|_| "invalid call encoding")?;
    if fields.next().is_some() {
        return Err("too many arguments".into());
    }
    let (protocol, default_vm) = match protocol {
        4 => (Protocol::Lima, 5),
        5 => (Protocol::Iris, 7),
        6 => (Protocol::Ceres, 8),
        7 => (Protocol::Arcus, 8),
        8 => (Protocol::Salus, 8),
        _ => return Err("unsupported FATE protocol".into()),
    };
    let vm_version = match vm.unwrap_or(default_vm) {
        5 => Version::One,
        7 if default_vm >= 7 => Version::Two,
        8 if default_vm >= 8 => Version::Three,
        _ => return Err("unsupported VM version for this protocol".into()),
    };
    let profile = Profile {
        protocol,
        vm_version,
        gas,
        max_steps: 1_000_000,
        limits: Limits {
            max_depth: 128,
            max_nodes: 1_000_000,
            max_bytes: 16 * 1024 * 1024,
        },
    };
    Ok(Some(Call {
        file,
        expression,
        verbose,
        profile,
    }))
}

fn execute(call: Call, mut output: impl Write) -> Result<(), String> {
    let profile = call.profile;
    let limits = profile.limits;
    let mut code = Vec::new();
    File::open(&call.file)
        .and_then(|file| {
            file.take(limits.max_bytes as u64 + 1)
                .read_to_end(&mut code)
        })
        .map_err(|e| format!("{}: {e}", call.file.display()))?;
    if code.len() > limits.max_bytes {
        return Err("bytecode exceeds the input limit".into());
    }
    let data =
        abi::function_call(&call.expression, limits).map_err(|e| format!("invalid call: {e}"))?;
    if call.verbose {
        writeln!(
            output,
            "Code: {} bytes from {}",
            code.len(),
            call.file.display()
        )
        .map_err(|e| e.to_string())?;
        writeln!(
            output,
            "Chain: in-memory, protocol {}, VM {}, initial gas {}",
            profile.protocol as u32, profile.vm_version as u32, profile.gas
        )
        .map_err(|e| e.to_string())?;
    }
    let result =
        standalone::run(&code, &data, profile).map_err(|e| format!("execution failed: {e:?}"))?;
    let order = standalone::order().map_err(|e| e.to_string())?;
    let (term, gas_left, width) = match result {
        Outcome::Returned {
            accumulator,
            gas_left,
        } => (native::Term::Data(Box::new(accumulator)), gas_left, 0),
        Outcome::Revert { value, gas_left } => (native::Term::Binary(value), gas_left, 80),
        Outcome::Abort { reason, gas_left } => {
            let (bytes, _) =
                diagnostic::reason(&reason, &order, diagnostic::Profile::Release, limits)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("execution aborted: {reason:?}"))?;
            (native::Term::Binary(bytes), gas_left, 80)
        }
        Outcome::Exception(e) => return Err(format!("execution exception: {e:?}")),
    };
    if call.verbose {
        writeln!(output, "Env: gas left {gas_left}").map_err(|e| e.to_string())?;
    }
    let (native, remaining) =
        diagnostic::native_term(&term, &order, limits).map_err(|e| e.to_string())?;
    let (mut bytes, _) =
        diagnostic::format_with_width(&native, Style::Pretty, -1, 1, width, remaining)
            .map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    output.write_all(&bytes).map_err(|e| e.to_string())
}
fn main() -> ExitCode {
    match options(std::env::args_os().skip(1)) {
        Ok(None) => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("Error: {e}\n\n{USAGE}");
            ExitCode::from(2)
        }
        Ok(Some(call)) => match execute(call, io::stdout().lock()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {e}");
                ExitCode::FAILURE
            }
        },
    }
}
