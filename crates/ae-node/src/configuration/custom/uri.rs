// Jesse path/ID combination, Copyright 2012- Klarna AB, 2015- AUTHORS.
// URI classification follows OTP26 uri_string, Copyright Ericsson AB 2017-2024.
// Unix filename behavior follows OTP26 filename, Copyright Ericsson AB 1997-2022.
// Apache-2.0: LICENSE-APACHE-2.0. Modified: bounded, owned Rust strings.
use super::{Failure, Result};

pub(super) const MAX_URI: usize = 16 * 1024;

pub(super) fn combine(base: Option<&str>, reference: &str, work: &mut usize) -> Result<String> {
    if base.is_some_and(|v| v.len() > MAX_URI) || reference.len() > MAX_URI {
        return Err(Failure::Limit("schema identifier bytes"));
    }
    *work = work
        .checked_sub(base.map_or(0, str::len) + reference.len() + 1)
        .ok_or(Failure::Limit("schema work"))?;
    let result = if let Some(base) = base.filter(|_| !absolute(reference)) {
        if reference.starts_with('#') {
            format!("{}{reference}", base.split('#').next().unwrap())
        } else {
            let base = dirname(base);
            if base == "file:" || base == "." {
                canonical(reference, "file:", "")?
            } else if let Some(path) = base.strip_prefix("file://") {
                canonical(&join(path, reference), "file:", "")?
            } else if base == "http:" || base == "https:" {
                canonical(reference, base, "")?
            } else if let Some(path) = base.strip_prefix("http://") {
                canonical(&format!("{path}/{reference}"), "http:", "")?
            } else if let Some(path) = base.strip_prefix("https://") {
                canonical(&format!("{path}/{reference}"), "https:", "")?
            } else {
                canonical(&join(base, reference), "file:", "")?
            }
        }
    } else {
        reference.to_owned()
    };
    bounded(result)
}

pub(super) fn canonical(path: &str, scheme: &str, cwd: &str) -> Result<String> {
    let (prefix, path) = if let Some(path) = path.strip_prefix("file://") {
        ("file://", path.to_owned())
    } else if scheme.starts_with("file:") {
        ("file://", path.to_owned())
    } else if let Some(path) = path.strip_prefix("http://") {
        ("http://", path.to_owned())
    } else if scheme.starts_with("http:") {
        ("http://", path.to_owned())
    } else if let Some(path) = path.strip_prefix("https://") {
        ("https://", path.to_owned())
    } else if scheme.starts_with("https:") {
        ("https://", path.to_owned())
    } else {
        ("file://", join(cwd, path))
    };
    let mut segments = Vec::new();
    for segment in path.split(['/', '\\']) {
        match segment {
            "." => (),
            ".." => {
                segments.pop().ok_or(Failure::Crash)?;
            }
            _ => segments.push(segment),
        }
    }
    let path = if prefix == "file://" {
        let mut segments = segments.into_iter();
        let first = segments.next().ok_or(Failure::Crash)?;
        let mut path = filename(first);
        for part in segments {
            if path.is_empty() && !part.is_empty() {
                path = filename(&format!("/{part}"));
            } else {
                path = join(&path, part);
            }
        }
        path
    } else {
        segments.join("/")
    };
    bounded(format!("{prefix}{path}"))
}

fn bounded(value: String) -> Result<String> {
    if value.len() > MAX_URI {
        Err(Failure::Limit("schema identifier bytes"))
    } else {
        Ok(value)
    }
}

fn dirname(path: &str) -> &str {
    match path.rsplit_once('/') {
        None => ".",
        Some((base, _)) => {
            let base = base.trim_end_matches('/');
            if base.is_empty() { "/" } else { base }
        }
    }
}

fn join(base: &str, path: &str) -> String {
    if path.starts_with('/') || base.is_empty() {
        filename(path)
    } else if path.is_empty() {
        filename(base)
    } else {
        filename(&format!("{base}/{path}"))
    }
}

// Unix filename:join removes repeated separators and '.' before Jesse's
// separate '..' pass. URI components are not URL-decoded.
fn filename(path: &str) -> String {
    let mut result = if path.starts_with('/') {
        "/".to_owned()
    } else {
        String::new()
    };
    for part in path.split('/').filter(|p| !p.is_empty() && *p != ".") {
        if !result.is_empty() && !result.ends_with('/') {
            result.push('/');
        }
        result.push_str(part);
    }
    result
}

pub(super) fn index(token: &str) -> Option<usize> {
    let (negative, digits) = if let Some(rest) = token.strip_prefix('-') {
        (true, rest)
    } else {
        (false, token.strip_prefix('+').unwrap_or(token))
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = digits.parse().ok()?;
    if negative && value != 0 {
        None
    } else {
        Some(value)
    }
}

fn reg_name(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-._~%!$&'()*+,;=".contains(&b)
}
fn pchar(b: u8) -> bool {
    reg_name(b) || b == b':' || b == b'@'
}

// Only the parse success/scheme distinction is needed. Like OTP26 this
// accepts a raw '%' without validating a percent escape, and rejects IRIs.
pub(super) fn absolute(reference: &str) -> bool {
    let Some((scheme, rest)) = reference.split_once(':') else {
        return false;
    };
    if !scheme
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphabetic)
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
    {
        return false;
    }
    let rest = if let Some(authority) = rest.strip_prefix("//") {
        let end = authority.find(['/', '?', '#']).unwrap_or(authority.len());
        if !valid_authority(&authority[..end]) {
            return false;
        }
        &authority[end..]
    } else {
        rest
    };
    let (before_fragment, fragment) = rest
        .split_once('#')
        .map_or((rest, None), |(a, b)| (a, Some(b)));
    if fragment.is_some_and(|v| !v.bytes().all(|b| pchar(b) || b"/?".contains(&b))) {
        return false;
    }
    let (path, query) = before_fragment
        .split_once('?')
        .map_or((before_fragment, None), |(a, b)| (a, Some(b)));
    path.bytes().all(|b| pchar(b) || b == b'/')
        && query.is_none_or(|v| v.bytes().all(|b| pchar(b) || b"/?".contains(&b)))
}

fn valid_authority(authority: &str) -> bool {
    let host = if let Some((user, host)) = authority.split_once('@') {
        if !user.bytes().all(|b| reg_name(b) || b == b':') {
            return false;
        }
        host
    } else {
        authority
    };
    if let Some(address) = host.strip_prefix('[') {
        let Some((ip, suffix)) = address.split_once(']') else {
            return false;
        };
        if ip.parse::<std::net::Ipv6Addr>().is_err() {
            return false;
        }
        // OTP's post-bracket parser also consumes hex/dot bytes.
        let suffix = suffix.trim_start_matches(|c: char| c.is_ascii_hexdigit() || c == '.');
        suffix.is_empty()
            || suffix
                .strip_prefix(':')
                .is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit()))
    } else {
        let (host, port) = host
            .split_once(':')
            .map_or((host, None), |(a, b)| (a, Some(b)));
        host.bytes().all(reg_name) && port.is_none_or(|p| p.bytes().all(|b| b.is_ascii_digit()))
    }
}
