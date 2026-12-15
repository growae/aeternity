// Canonical key checkpoints from apps/aeutils/priv/create_whitelist, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_sync::chain::query::whitelist as query;
#[cfg(unix)]
use ae_vm_fate::maps::order::Otp26;
use std::time::{SystemTime, UNIX_EPOCH};

pub const USAGE: &str = "ae-node create_whitelist --socket PATH [-start Start] [-n N] [-step Step] [-o Outfile]\nExport canonical key block hashes from the running node's admin socket. Supply at least one export option. Start defaults to 100 below the top, N to 1000 and Step to 1. Use signed decimal integers. The client writes up to 99,999 checkpoints to Outfile or block_whitelist-X-Y-Z.json in its current directory.";

#[cfg(unix)]
mod pending;
#[cfg(unix)]
pub(super) use pending::Pending;

// A u64 height, kh_ plus up to 50 Base58 characters, quotes and indentation.
#[cfg(unix)]
pub(super) const MAX_RESPONSE_BYTES: usize = 4 + query::MAX_ENTRIES * 96;

#[derive(Debug)]
pub struct Export {
    client: Arguments,
    output: Option<PathBuf>,
}

impl Export {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--socket")) {
            return Err(invalid("create_whitelist requires --socket PATH"));
        }
        let socket = args
            .next()
            .filter(|p| !p.is_empty())
            .ok_or_else(|| invalid("missing admin socket"))?;
        let mut output = None;
        let mut options = vec![String::from("create_whitelist")];
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .ok_or_else(|| invalid("missing create_whitelist option value"))?;
            if flag == "-o" {
                output = Some(PathBuf::from(value));
            } else {
                for argument in [flag, value] {
                    options.push(
                        argument
                            .into_string()
                            .map_err(|_| invalid("invalid create_whitelist argument"))?,
                    );
                }
            }
        }
        if options.len() == 1 && output.is_none() {
            return Err(invalid("supply at least one create_whitelist option"));
        }
        if output.as_ref().is_some_and(|p| p.as_os_str().is_empty()) {
            return Err(invalid("missing output file"));
        }
        Ok(Self {
            client: Arguments {
                socket: socket.into(),
                request: request(options)?,
            },
            output,
        })
    }

    // The node only returns the selected key hashes. Resolve -o in the invoking
    // process, and never open the file until the complete response is usable.
    pub async fn write(self) -> io::Result<PathBuf> {
        let response = execute(self.client).await?;
        if !response.success {
            return Err(io::Error::other(response.text.trim_end().to_owned()));
        }
        crate::configuration::auxiliary::parse_whitelist(
            response.text.as_bytes(),
            Default::default(),
        )
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid block whitelist response",
            )
        })?;
        let path = match self.output {
            Some(path) => path,
            None => {
                let elapsed = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(io::Error::other)?;
                let seconds = elapsed.as_secs();
                format!(
                    "block_whitelist-{}-{}-{}.json",
                    seconds / 1_000_000,
                    seconds % 1_000_000,
                    elapsed.subsec_micros()
                )
                .into()
            }
        };
        std::fs::write(&path, response.text).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("Could not write {}: {error}", path.display()),
            )
        })?;
        Ok(path)
    }
}

// Native list_to_integer accepts arbitrarily large signed decimals. Magnitudes
// beyond i128 already exceed every possible u64 chain height and output count.
fn integer(text: &str) -> io::Result<i128> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("expected a decimal create_whitelist option value"));
    }
    Ok(text.parse().unwrap_or(if text.starts_with('-') {
        i128::MIN
    } else {
        i128::MAX
    }))
}

pub(super) fn request(arguments: Vec<String>) -> io::Result<Request> {
    let mut selection = query::Request::default();
    let mut args = arguments.iter().skip(1);
    while let Some(option) = args.next() {
        let target = match option.as_str() {
            "-start" => &mut selection.start,
            "-n" => &mut selection.count,
            "-step" => &mut selection.step,
            _ => return Err(invalid("unknown create_whitelist option")),
        };
        *target = integer(
            args.next()
                .ok_or_else(|| invalid("missing create_whitelist value"))?,
        )?;
    }
    // Only the three canonical numbers travel to the node. In particular,
    // repeated options keep their last value and no output path crosses IPC.
    Ok(Request {
        operation: Operation::Whitelist(selection),
        timeout: Duration::from_secs(60),
        arguments: vec![
            "create_whitelist".into(),
            "-start".into(),
            selection.start.to_string(),
            "-n".into(),
            selection.count.to_string(),
            "-step".into(),
            selection.step.to_string(),
        ],
    })
}

#[cfg(unix)]
fn render(report: query::Report, order: &Otp26) -> Response {
    use ae_codec::api::{self, ApiType};
    use ae_vm_fate::{
        Limits,
        maps::{MapOrder, Traversal},
        value::Value,
    };
    use std::fmt::Write;
    let hashes = match report {
        query::Report::StartTooLow => return Response::error("Start height too low"),
        query::Report::TooManyEntries => {
            return Response::error("Block whitelist exceeds the checkpoint limit");
        }
        query::Report::Hashes(hashes) => hashes,
    };
    if hashes.is_empty() {
        return Response::ok("{}\n".into());
    }
    // JSX enumerates the integer keys with maps:keys before converting them
    // to text. Above the flat-map boundary this depends on the OTP profile.
    let keys: Vec<_> = hashes
        .iter()
        .map(|(height, _)| Value::Integer((*height).into()))
        .collect();
    let Ok(indices) = order.indices(
        &keys.iter().collect::<Vec<_>>(),
        Traversal::ToList,
        Limits::default(),
    ) else {
        return Response::error("Block whitelist ordering limit reached");
    };
    let mut text = String::with_capacity(4 + 96 * hashes.len());
    text.push_str("{\n");
    for (index, i) in indices.into_iter().enumerate() {
        let (height, hash) = hashes[i];
        let key = api::encode(ApiType::KeyBlockHash, hash.as_ref());
        let comma = if index + 1 == hashes.len() { "" } else { "," };
        writeln!(text, "  \"{height}\": \"{key}\"{comma}").unwrap();
    }
    text.push_str("}\n");
    Response::ok(text)
}

#[cfg(test)]
#[test]
fn checkpoint_options_use_the_final_output_and_bound_decimal_overflow() {
    let parse = |args: &[&str]| Export::parse(args.iter().map(OsString::from));
    assert!(parse(&["--socket", "node"]).is_err());
    assert!(Request::parse(vec!["create_whitelist".into()]).is_err());
    assert!(parse(&["--socket", "node", "-o", "first", "-o", ""]).is_err());
    let export = parse(&["--socket", "node", "-o", "", "-o", "final"]).unwrap();
    assert_eq!(export.output, Some(PathBuf::from("final")));
    let args = export.client.request.arguments;
    assert_eq!(
        args,
        [
            "create_whitelist",
            "-start",
            "100",
            "-n",
            "1000",
            "-step",
            "1"
        ]
    );
    let Operation::Whitelist(selection) = Request::parse(args).unwrap().operation else {
        panic!("unexpected request");
    };
    assert_eq!(selection, query::Request::default());
    let huge = "9".repeat(80);
    assert_eq!(integer(&format!("+{huge}")).unwrap(), i128::MAX);
    assert_eq!(integer(&format!("-{huge}")).unwrap(), i128::MIN);
    assert!(integer(&format!("{huge}x")).is_err());
}

#[cfg(all(test, unix))]
fn native_order() -> Otp26 {
    use ae_vm_fate::maps::order::{Atom, Mixing, WordSize};
    // Integer-only keys do not depend on the test atom table.
    Otp26::new(
        WordSize::Bits64,
        Mixing::Crc32c,
        Atom::ALL
            .into_iter()
            .enumerate()
            .map(|(i, a)| (a, i as u32))
            .collect(),
    )
    .unwrap()
}

#[cfg(all(test, unix))]
#[test]
fn checkpoint_files_match_original_integer_map_order() {
    // BLAKE2b-256 of the complete OTP 26 JSX output including the final LF.
    for (count, stride, expected) in [
        (
            32u64,
            1,
            "dddd029ef049b1df01e63a67a25c847f2120d88619560db61dd31cdafefdd6c1",
        ),
        (
            33,
            1,
            "2966290d17e1d960507c31d3dacf6f4787e8374b3d982c4b54cc2e3b6052b2f5",
        ),
        (
            64,
            1,
            "a3dd23f7e5caa74627e52932e4476a7c6dfc802e5cf2f36a5730c2d0befce85d",
        ),
        (
            1000,
            1,
            "4007777d4835e075e6c22ae01c8406db6fd0f4c6185be18733ba065055bffa54",
        ),
        (
            33,
            2,
            "070e060454eb42591a0fdbc8932c9f9fa5e09634e751f787bb508e5eadcc6c42",
        ),
    ] {
        let hashes = (0..count)
            .rev()
            .map(|i| (1 + stride * i, Hash256([255; 32])))
            .collect();
        let result = render(query::Report::Hashes(hashes), &native_order());
        assert!(result.success);
        assert_eq!(
            hex::encode(ae_crypto::blake2b_256(result.text.as_bytes()).0),
            expected
        );
    }
}

#[cfg(all(test, unix))]
#[test]
fn full_checkpoint_output_fits_the_response_and_configuration_budgets() {
    let hashes = (0..query::MAX_ENTRIES)
        .map(|i| (u64::MAX - i as u64, Hash256([255; 32])))
        .collect();
    let result = render(query::Report::Hashes(hashes), &native_order());
    assert!(result.success);
    assert!(result.text.len() > RESPONSE_BYTES && result.text.len() <= MAX_RESPONSE_BYTES);
    let loaded = crate::configuration::auxiliary::parse_whitelist(
        result.text.as_bytes(),
        Default::default(),
    )
    .unwrap();
    let keys = loaded.checkpoints();
    assert_eq!(keys.len(), query::MAX_ENTRIES);
    assert_eq!(keys[&u64::MAX], Hash256([255; 32]));
}
