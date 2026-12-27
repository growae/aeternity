//! The bounded variable substitution portion of the Unix release helpers. This is
//! separate from Erlang parsing and runs only when a generation is captured.
use super::{Error, MAX_BYTES};
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

pub(super) fn prepare(
    cwd: &Path,
    release: &Path,
    version_directory: Option<&Path>,
    env: &BTreeMap<OsString, OsString>,
) -> Result<Option<PathBuf>, Error> {
    let configured = value(env, "RELX_CONFIG_PATH");
    let root = release.join("sys.config");
    let input = if let Some(path) = configured {
        let path = PathBuf::from(path);
        line_path(&path)?;
        path
    } else if root.is_file() {
        root
    } else if let Some(directory) = version_directory {
        directory.join("sys.config")
    } else {
        // A standalone binary can have no installed release directory.
        // A root .src alone still does not select the root sys.config.
        if suffix(&root, ".src").is_file()
            || suffix(&root, ".orig").is_file()
            || [
                "RELX_REPLACE_OS_VARS",
                "RELX_OUT_FILE_PATH",
                "RELX_MULTI_NODE",
            ]
            .iter()
            .any(|name| value(env, name).is_some())
        {
            return Err(Error::Unsupported("native release version directory"));
        }
        return Ok(None);
    };
    // The release helper reads and writes from its invocation directory.
    // Keep the selected spelling for the VM, which starts in the release root.
    let src = cwd.join(suffix(&input, ".src"));
    let orig = cwd.join(suffix(&input, ".orig"));
    let source = if src.is_file() {
        Some((src, true, false))
    } else if value(env, "RELX_REPLACE_OS_VARS").is_some() {
        if orig.is_file() {
            Some((orig.clone(), true, false))
        } else {
            Some((cwd.join(&input), true, true))
        }
    } else if orig.is_file() {
        Some((orig.clone(), false, false))
    } else {
        None
    };
    let Some((source, expand, may_backup)) = source else {
        return Ok(Some(release.join(input)));
    };
    let output = output_path(cwd, &input, env)?;
    let bytes = read(&source)?;
    // Validate the supported template and output budget before backup/truncate.
    // Native helper error-side partial writes are not claimed equivalent.
    let expanded = if expand {
        // The Unix launcher resolves the physical release root with pwd -P.
        let root = release
            .canonicalize()
            .unwrap_or_else(|_| release.to_owned());
        Some(substitute(&bytes, &root, env)?)
    } else {
        None
    };
    let destination = cwd.join(&output);
    if may_backup && source == destination {
        write(&orig, &bytes)?;
    }
    write(&destination, expanded.as_deref().unwrap_or(&bytes))?;
    Ok(Some(release.join(output)))
}

fn value<'a>(env: &'a BTreeMap<OsString, OsString>, name: &str) -> Option<&'a OsString> {
    env.get(OsStr::new(name)).filter(|v| !v.is_empty())
}
fn suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}
fn output_path(
    cwd: &Path,
    input: &Path,
    env: &BTreeMap<OsString, OsString>,
) -> Result<PathBuf, Error> {
    line_path(input)?;
    let directory = match value(env, "RELX_OUT_FILE_PATH") {
        Some(path) if cwd.join(path).is_dir() => PathBuf::from(path),
        _ => input.parent().ok_or(Error::Shape)?.to_path_buf(),
    };
    line_path(&directory)?;
    let filename = input.file_name().ok_or(Error::Shape)?;
    // make_out_file_path uses awk's line-oriented final-dot splitting. Regular
    // .config names are supported; newline/no-extension forms stay explicit.
    let text = filename
        .to_str()
        .filter(|s| !s.contains(['\r', '\n']))
        .ok_or(Error::Unsupported("release output filename"))?;
    let (stem, extension) = text
        .rsplit_once('.')
        .filter(|(_, ext)| !ext.is_empty())
        .ok_or(Error::Unsupported("release output filename"))?;
    let mut name = OsString::from(stem);
    name.push(".");
    if value(env, "RELX_MULTI_NODE").is_some() {
        if let Some(node) = env.get(OsStr::new("NAME")) {
            let node = node
                .to_str()
                .filter(|s| !s.contains(['/', '\\', '\r', '\n']))
                .ok_or(Error::Unsupported("release node filename"))?;
            name.push(node);
        }
        name.push(".");
    }
    name.push(extension);
    Ok(directory.join(name))
}

fn line_path(path: &Path) -> Result<(), Error> {
    if path
        .as_os_str()
        .as_encoded_bytes()
        .iter()
        .any(|b| matches!(b, b'\r' | b'\n'))
    {
        Err(Error::Unsupported("line-oriented release path"))
    } else {
        Ok(())
    }
}

fn options() -> OpenOptions {
    let mut options = File::options();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
    }
    options
}
fn read(path: &Path) -> Result<Vec<u8>, Error> {
    let file = options().read(true).open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Io(std::io::ErrorKind::InvalidInput));
    }
    let mut bytes = Vec::new();
    file.take((MAX_BYTES + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    Ok(bytes)
}
fn write(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let mut file = options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Io(std::io::ErrorKind::InvalidInput));
    }
    file.set_len(0)?;
    file.write_all(bytes)?;
    Ok(())
}
fn append(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
    out.len()
        .checked_add(bytes.len())
        .filter(|n| *n <= MAX_BYTES)
        .ok_or(Error::Limit)?;
    out.extend_from_slice(bytes);
    Ok(())
}
fn identifier(bytes: &[u8]) -> bool {
    bytes
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

// replace_os_vars invokes awk gsub for each first remaining expression.
// A dot in its pattern consumes one character, even in a filename. Keep the
// earlier patterns for the same key in order, including literal patterns,
// because those occurrences were already replaced before a later wildcard.
fn record_default<'a>(
    patterns: &mut Vec<&'a [u8]>,
    candidate: &'a [u8],
    tail: &[u8],
    utf8: bool,
    work: &mut usize,
) -> Result<(&'a [u8], usize), Error> {
    'patterns: for &pattern in patterns.iter() {
        *work = work.checked_sub(pattern.len() + 1).ok_or(Error::Limit)?;
        let mut remaining = tail;
        for &expected in pattern {
            let Some((&actual, rest)) = remaining.split_first() else {
                continue 'patterns;
            };
            if expected != b'.' && expected != actual {
                continue 'patterns;
            }
            remaining = rest;
            if expected == b'.' && utf8 && !actual.is_ascii() {
                // The complete record was checked before matching.
                while remaining.first().is_some_and(|b| b & 0xc0 == 0x80) {
                    remaining = &remaining[1..];
                }
            }
        }
        // The wildcard may have consumed a closing brace. The pattern
        // requires its own literal closing brace after the default.
        if remaining.starts_with(b"}") {
            return Ok((pattern, tail.len() - remaining.len()));
        }
    }
    patterns.push(candidate);
    Ok((candidate, candidate.len()))
}

fn utf8_locale(env: &BTreeMap<OsString, OsString>) -> bool {
    ["LC_ALL", "LC_CTYPE", "LANG"]
        .iter()
        .find_map(|name| value(env, name))
        .and_then(|v| v.to_str())
        .is_some_and(|s| {
            let locale = s.split('@').next().unwrap_or_default();
            let charset = locale.rsplit('.').next().unwrap_or_default();
            charset.eq_ignore_ascii_case("utf-8") || charset.eq_ignore_ascii_case("utf8")
        })
}

// Group only keys with a dotted default on this record. Remember the
// literal patterns for these keys even if they appear before the first dot.
fn dotted_keys(line: &[u8]) -> Result<BTreeMap<&[u8], Vec<&[u8]>>, Error> {
    let mut keys = BTreeMap::new();
    for part in line.split_inclusive(|b| *b == b'}') {
        let Some(part) = part.strip_suffix(b"}") else {
            break;
        };
        let Some(start) = part.windows(2).position(|w| w == b"${") else {
            continue;
        };
        let expression = &part[start + 2..];
        if let Some(i) = expression.windows(2).position(|w| w == b":-")
            && expression[i + 2..].contains(&b'.')
        {
            keys.entry(&expression[..i]).or_default();
            if keys.len() > crate::configuration::MAX_NODES {
                return Err(Error::Limit);
            }
        }
    }
    Ok(keys)
}

fn substitute(
    input: &[u8],
    root: &Path,
    env: &BTreeMap<OsString, OsString>,
) -> Result<Vec<u8>, Error> {
    if input.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    if input.contains(&0) {
        return Err(Error::Unsupported("NUL release template"));
    }
    let mut output = Vec::new();
    let mut substitutions = 0usize;
    let utf8 = utf8_locale(env);
    // Charge comparisons across the entire file, independently of output size.
    let mut work = MAX_BYTES;
    // awk prints each record with a newline, including a nonterminated last
    // record. A terminal newline does not create an additional empty record.
    for line in input.split_inclusive(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\n").unwrap_or(line);
        let mut patterns = dotted_keys(line)?;
        if !patterns.is_empty() && utf8 && std::str::from_utf8(line).is_err() {
            return Err(Error::Encoding);
        }
        let mut rest = line;
        let record_start = output.len();
        while let Some(start) = rest.windows(2).position(|w| w == b"${") {
            let Some(end) = rest[start + 2..].iter().position(|b| *b == b'}') else {
                break;
            };
            append(&mut output, &rest[..start])?;
            let mut end = start + 2 + end;
            let expression = &rest[start + 2..end];
            let default_at = expression.windows(2).position(|w| w == b":-");
            let (key, mut default) = match default_at {
                Some(i) => (&expression[..i], Some(&expression[i + 2..])),
                None => (expression, None),
            };
            if !identifier(key) || expression.len() > 4096 {
                return Err(Error::Unsupported("release substitution expression"));
            }
            if let Some(candidate) = default
                && let Some(group) = patterns.get_mut(key)
            {
                let offset = end - candidate.len();
                let (chosen, consumed) =
                    record_default(group, candidate, &rest[offset..], utf8, &mut work)?;
                default = Some(chosen);
                end = offset + consumed;
            }
            if default.is_some_and(|v| v.iter().any(|b| b"^$*+?()[]{}|\\&".contains(b))) {
                // The original interpolates the expression into an awk regex
                // and interprets default replacement escapes. Do not silently
                // substitute a different template language for these cases.
                return Err(Error::Unsupported("release substitution default"));
            }
            substitutions = substitutions.checked_add(1).ok_or(Error::Limit)?;
            if substitutions > crate::configuration::MAX_NODES {
                return Err(Error::Limit);
            }
            let key = std::str::from_utf8(key).map_err(|_| Error::Shape)?;
            // scripts/aeternity_bin exports these before check_replace_os_vars.
            // Only template lookup changes, never the caller's environment.
            let value = match key {
                "ROOTDIR" => Some(root.as_os_str()),
                "REL_NAME" | "RELEASE_NAME" => Some(OsStr::new("aeternity")),
                "RELEASE_VSN" => Some(OsStr::new(env!("CARGO_PKG_VERSION"))),
                _ => env.get(OsStr::new(key)).map(OsString::as_os_str),
            };
            let bytes = match value.filter(|v| !v.is_empty()) {
                Some(value) => {
                    // awk's escape/repeated-substitution behavior is broader
                    // than the finite literal-value profile implemented here.
                    let bytes = value
                        .to_str()
                        .ok_or(Error::Unsupported("non-UTF-8 substitution value"))?
                        .as_bytes();
                    if bytes.contains(&b'\\')
                        || bytes.contains(&0)
                        || bytes.windows(2).any(|w| w == b"${")
                    {
                        return Err(Error::Unsupported(
                            "recursive or escaped substitution value",
                        ));
                    }
                    bytes
                }
                None => default.unwrap_or_default(),
            };
            append(&mut output, bytes)?;
            rest = &rest[end + 1..];
        }
        append(&mut output, rest)?;
        // Even a nonrecursive value can form a new expression at the join
        // with adjacent template bytes. Native awk would run its loop again.
        let record = &output[record_start..];
        if record
            .windows(2)
            .position(|pair| pair == b"${")
            .is_some_and(|i| record[i + 2..].contains(&b'}'))
        {
            return Err(Error::Unsupported("recursive substitution boundary"));
        }
        append(&mut output, b"\n")?;
    }
    Ok(output)
}

#[cfg(test)]
#[path = "preprocessing/tests.rs"]
mod tests;
