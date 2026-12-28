//! The bounded variable substitution portion of the Unix release helpers. This is
//! separate from Erlang parsing and runs only when a generation is captured.
use super::{Error, MAX_BYTES};
use std::{
    borrow::Cow,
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
        Some(substitute(&bytes, release, env)?)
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

// Match the supported part of the launcher regex, including the literal
// closing brace. A period can consume a brace or a multibyte character.
fn pattern_len(pattern: &[u8], tail: &[u8], utf8: bool) -> Option<usize> {
    let mut remaining = tail;
    for &expected in pattern {
        let (&actual, rest) = remaining.split_first()?;
        if expected != b'.' && expected != actual {
            return None;
        }
        remaining = rest;
        if expected == b'.' && utf8 && !actual.is_ascii() {
            // The complete record was checked before matching.
            while remaining.first().is_some_and(|b| b & 0xc0 == 0x80) {
                remaining = &remaining[1..];
            }
        }
    }
    remaining
        .starts_with(b"}")
        .then_some(tail.len() - remaining.len())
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
    for &pattern in patterns.iter() {
        *work = work.checked_sub(pattern.len() + 1).ok_or(Error::Limit)?;
        if let Some(consumed) = pattern_len(pattern, tail, utf8) {
            return Ok((pattern, consumed));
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

fn parse_expression(expression: &[u8]) -> Result<(&[u8], Option<&[u8]>), Error> {
    let default_at = expression.windows(2).position(|w| w == b":-");
    let (key, default) = match default_at {
        Some(i) => (&expression[..i], Some(&expression[i + 2..])),
        None => (expression, None),
    };
    if !identifier(key) || expression.len() > 4096 {
        return Err(Error::Unsupported("release substitution expression"));
    }
    Ok((key, default))
}

// replace_os_vars first quotes ampersands in ENVIRON and then passes that
// replacement to gsub. The Unix awk used by the release preserves ordinary
// backslashes, except in POSIX mode where each pair becomes one. Just before
// an ampersand, the additional quote consumes one backslash in normal mode.
fn environment_bytes(bytes: &[u8], posix: bool) -> Result<Cow<'_, [u8]>, Error> {
    if bytes.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    if bytes.contains(&0) {
        return Err(Error::Unsupported("NUL substitution value"));
    }
    if !bytes.contains(&b'\\') || (!posix && !bytes.windows(2).any(|w| w == b"\\&")) {
        return Ok(Cow::Borrowed(bytes));
    }

    let mut out = Vec::with_capacity(bytes.len());
    let mut rest = bytes;
    while let Some(start) = rest.iter().position(|b| *b == b'\\') {
        out.extend_from_slice(&rest[..start]);
        rest = &rest[start..];
        let count = rest.iter().take_while(|b| **b == b'\\').count();
        let ampersand = rest.get(count) == Some(&b'&');
        if ampersand && !count.is_multiple_of(2) {
            // The ampersand would insert the matched expression again.
            return Err(Error::Unsupported("recursive ampersand substitution"));
        }
        let keep = if posix {
            count.div_ceil(2)
        } else {
            count - usize::from(ampersand)
        };
        out.extend_from_slice(&rest[..keep]);
        rest = &rest[count..];
    }
    out.extend_from_slice(rest);
    Ok(Cow::Owned(out))
}

// The release launcher converts the legacy timeout in milliseconds with
// shell integer division. Support signed integer literals, including the
// leading-zero and hexadecimal forms used by the Unix shell.
fn legacy_timeout(value: &OsStr) -> Option<OsString> {
    let text = value.to_str()?.trim_ascii();
    if text.is_empty() {
        return Some("0".into());
    }
    let digits = text
        .strip_prefix(['-', '+'])
        .unwrap_or(text)
        .trim_ascii_start();
    let (digits, radix) = if let Some(hex) = digits
        .strip_prefix("0x")
        .or_else(|| digits.strip_prefix("0X"))
    {
        (hex, 16)
    } else if digits.starts_with('0') {
        (digits, 8)
    } else {
        (digits, 10)
    };
    if digits.starts_with(['-', '+']) {
        return None;
    }
    let magnitude = i128::from_str_radix(digits, radix).ok()?;
    let millis = i64::try_from(if text.starts_with('-') {
        -magnitude
    } else {
        magnitude
    })
    .ok()?;
    Some((millis / 1000).to_string().into())
}

// Bindings visible to awk in scripts/aeternity_bin at check_replace_os_vars. The
// packaged launch wrapper invokes bin/aeternity by its absolute path.
// Bindings are local to this template capture, never process-wide.
struct Launcher<'a> {
    root: &'a Path,
    program: PathBuf,
    bin: PathBuf,
    version_dir: PathBuf,
    log_dir: PathBuf,
    env: &'a BTreeMap<OsString, OsString>,
    rpc_default: Option<OsString>,
}

impl<'a> Launcher<'a> {
    fn new(root: &'a Path, release: &Path, env: &'a BTreeMap<OsString, OsString>) -> Self {
        let rpc_default = match value(env, "NODETOOL_TIMEOUT") {
            Some(millis) => legacy_timeout(millis),
            None => Some("60".into()),
        };
        // For a regular bin/aeternity, Darwin's readlink falls back to
        // $0. The other branch uses readlink -f and resolves parent links.
        let darwin = env
            .get(OsStr::new("OSTYPE"))
            .map_or(cfg!(target_os = "macos"), |v| {
                v.as_encoded_bytes().starts_with(b"darwin")
            });
        let program_root = if darwin { release } else { root };
        Self {
            root,
            program: program_root.join("bin").join("aeternity"),
            bin: root.join("bin"),
            version_dir: root.join("releases").join(env!("CARGO_PKG_VERSION")),
            log_dir: root.join("log"),
            env,
            rpc_default,
        }
    }

    fn lookup(&self, key: &str) -> Result<Option<&OsStr>, Error> {
        let inherited = self.env.get(OsStr::new(key)).map(OsString::as_os_str);
        let nonempty = inherited.filter(|v| !v.is_empty());
        let selected = match key {
            // Plain shell assignments keep an inherited export flag, even
            // when the inherited value was empty. With no export the
            // variable stays local to the shell and absent from awk ENVIRON.
            "RELEASE_ROOT_DIR" if inherited.is_some() => self.root.as_os_str(),
            "REL_DIR" if inherited.is_some() => self.version_dir.as_os_str(),
            "REL_VSN" if inherited.is_some() => OsStr::new(env!("CARGO_PKG_VERSION")),
            "SCRIPT" if inherited.is_some() => self.program.as_os_str(),
            "SCRIPT_DIR" if inherited.is_some() => self.bin.as_os_str(),
            "RUNNER_LOG_DIR" if inherited.is_some() => nonempty.unwrap_or(self.log_dir.as_os_str()),
            "ROOTDIR" => self.root.as_os_str(),
            "REL_NAME" | "RELEASE_NAME" => OsStr::new("aeternity"),
            "RELEASE_VSN" => OsStr::new(env!("CARGO_PKG_VERSION")),
            "RELEASE_PROG" => self.program.as_os_str(),
            // ESCRIPT_NAME uses the default only if unset, even when empty.
            "ESCRIPT_NAME" => inherited.unwrap_or(self.program.as_os_str()),
            "EMU" => OsStr::new("beam"),
            "PROGNAME" => OsStr::new("erl"),
            "TERM" => nonempty
                .filter(|v| *v != "dumb")
                .unwrap_or(OsStr::new("screen")),
            "RUN_ERL_DISABLE_FLOWCNTRL" => nonempty.unwrap_or(OsStr::new("true")),
            "RELX_RPC_TIMEOUT" => nonempty
                .or(self.rpc_default.as_deref())
                .ok_or(Error::Unsupported("legacy release timeout"))?,
            _ => return Ok(nonempty),
        };
        Ok((!selected.is_empty()).then_some(selected))
    }
}

fn replacement<'a>(
    key: &[u8],
    default: Option<&'a [u8]>,
    launcher: &'a Launcher<'_>,
) -> Result<Cow<'a, [u8]>, Error> {
    if default.is_some_and(|v| v.iter().any(|b| b"^$*+?()[]{}|\\&".contains(b))) {
        // The original interpolates the expression into an awk regex
        // and interprets default replacement escapes. Do not silently
        // substitute a different template language for these cases.
        return Err(Error::Unsupported("release substitution default"));
    }
    let key = std::str::from_utf8(key).map_err(|_| Error::Shape)?;
    match launcher.lookup(key)? {
        Some(value) => {
            let bytes = value
                .to_str()
                .ok_or(Error::Unsupported("non-UTF-8 substitution value"))?
                .as_bytes();
            environment_bytes(
                bytes,
                launcher.env.contains_key(OsStr::new("POSIXLY_CORRECT")),
            )
        }
        None => Ok(Cow::Borrowed(default.unwrap_or_default())),
    }
}

// An environment value can introduce more expressions, including one
// spanning its boundary with the template. The launcher replaces every
// match of the first pattern before looking for the next expression.
// Replay the original record in that order when the fast path encounters
// indirection. Resolving each environment value independently would change
// which dotted defaults consume later occurrences.
fn expand_record(
    line: &[u8],
    launcher: &Launcher<'_>,
    work: &mut usize,
    remaining: &mut usize,
) -> Result<Vec<u8>, Error> {
    let utf8 = utf8_locale(launcher.env);
    let mut current = line.to_vec();
    let mut next = Vec::new();
    let mut rounds = crate::configuration::MAX_DEPTH;
    while let Some(first) = current.windows(2).position(|w| w == b"${") {
        let tail = &current[first + 2..];
        let Some(end) = tail.iter().position(|b| *b == b'}') else {
            break;
        };
        rounds = rounds.checked_sub(1).ok_or(Error::Limit)?;
        *work = work.checked_sub(current.len()).ok_or(Error::Limit)?;
        let pattern = &tail[..end];
        let (key, default) = parse_expression(pattern)?;
        let bytes = replacement(key, default, launcher)?;
        if utf8 && pattern.contains(&b'.') && std::str::from_utf8(&current).is_err() {
            return Err(Error::Encoding);
        }

        next.clear();
        let mut rest = current.as_slice();
        while let Some(pos) = rest.windows(2).position(|w| w == b"${") {
            append(&mut next, &rest[..pos])?;
            rest = &rest[pos + 2..];
            *work = work.checked_sub(pattern.len() + 1).ok_or(Error::Limit)?;
            if let Some(n) = pattern_len(pattern, rest, utf8) {
                *remaining = remaining.checked_sub(1).ok_or(Error::Limit)?;
                append(&mut next, &bytes)?;
                rest = &rest[n + 1..];
            } else {
                append(&mut next, b"${")?;
            }
        }
        append(&mut next, rest)?;
        if current == next {
            return Err(Error::Limit);
        }
        std::mem::swap(&mut current, &mut next);
    }
    Ok(current)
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
    // The Unix launcher resolves its release and script directories with pwd -P.
    let physical = root.canonicalize().unwrap_or_else(|_| root.to_owned());
    let launcher = Launcher::new(&physical, root, env);
    let mut output = Vec::new();
    let mut remaining = crate::configuration::MAX_NODES;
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
        let record_budget = remaining;
        while let Some(start) = rest.windows(2).position(|w| w == b"${") {
            let Some(end) = rest[start + 2..].iter().position(|b| *b == b'}') else {
                break;
            };
            append(&mut output, &rest[..start])?;
            let mut end = start + 2 + end;
            let expression = &rest[start + 2..end];
            let (key, mut default) = parse_expression(expression)?;
            if let Some(candidate) = default
                && let Some(group) = patterns.get_mut(key)
            {
                let offset = end - candidate.len();
                let (chosen, consumed) =
                    record_default(group, candidate, &rest[offset..], utf8, &mut work)?;
                default = Some(chosen);
                end = offset + consumed;
            }
            let bytes = replacement(key, default, &launcher)?;
            rest = &rest[end + 1..];
            let left_join =
                output.ends_with(b"$") && bytes.first().or_else(|| rest.first()) == Some(&b'{');
            let right_join = bytes.ends_with(b"$") && rest.starts_with(b"{");
            if left_join || right_join || bytes.windows(2).any(|w| w == b"${") {
                output.truncate(record_start);
                remaining = record_budget;
                let record = expand_record(line, &launcher, &mut work, &mut remaining)?;
                append(&mut output, &record)?;
                rest = &[];
                break;
            }
            remaining = remaining.checked_sub(1).ok_or(Error::Limit)?;
            append(&mut output, &bytes)?;
        }
        append(&mut output, rest)?;
        append(&mut output, b"\n")?;
    }
    Ok(output)
}

#[cfg(test)]
#[path = "preprocessing/tests.rs"]
mod tests;
