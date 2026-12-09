// OTP26 httpc_response redirect method selection and raw path merging.
// Copyright Ericsson AB 2004-2024. Apache-2.0: LICENSE-APACHE-2.0.
// Modified: bounded origin transitions with the original credential owner retained.
use super::Error;

pub(super) struct Target {
    pub origin: url::Url,
    pub host: String,
    pub authority: String,
    pub path: String,
}
impl Target {
    pub fn initial(origin: &url::Url, path: &str) -> Self {
        Self {
            origin: origin.clone(),
            host: origin
                .host_str()
                .expect("checked host")
                .trim_matches(['[', ']'])
                .to_owned(),
            authority: origin[url::Position::BeforeHost..url::Position::AfterPort].to_owned(),
            path: path.to_owned(),
        }
    }
}

pub(super) fn followed(status: u16) -> bool {
    matches!(status, 300 | 301 | 302 | 303 | 307 | 308)
}
fn path_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-._~%!$&'()*+,;=:@/?".contains(&b)
}

pub(super) fn target(
    current: &Target,
    location: &str,
    maximum: usize,
) -> Result<Option<Target>, Error> {
    if location.len() > 4096 {
        return Err(Error::ResourceLimit);
    }
    if location.bytes().any(|b| b <= 32 || b >= 127 || b == b'\\') {
        return Ok(None);
    }
    let (reference, fragment) = location
        .split_once('#')
        .map_or((location, None), |(a, b)| (a, Some(b)));
    if fragment.is_some_and(|f| !f.bytes().all(path_byte)) {
        return Ok(None);
    }
    let absolute = reference.split_once("://").filter(|(scheme, _)| {
        scheme
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+.-".contains(&b))
    });
    let authority_reference = absolute.or_else(|| {
        reference
            .strip_prefix("//")
            .map(|rest| (current.origin.scheme(), rest))
    });
    let mut origin = current.origin.clone();
    let mut host = current.host.clone();
    let mut authority = current.authority.clone();
    let path = if let Some((scheme, rest)) = authority_reference {
        if !matches!(scheme, "http" | "https") {
            return Err(Error::Redirect);
        }
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (address, path) = rest.split_at(end);
        // httpc_response rebuilds the destination map without Location
        // userinfo and retains Request.userinfo and Authorization. Do not
        // decode or adopt the replacement userinfo, including raw percent bytes.
        let address = match address.split_once('@') {
            Some((userinfo, address)) => {
                if !userinfo
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._~%!$&'()*+,;=:".contains(&b))
                    || address.contains('@')
                {
                    return Ok(None);
                }
                address
            }
            None => address,
        };
        let Ok(candidate) = url::Url::parse(&format!("{scheme}://{address}/")) else {
            return Ok(None);
        };
        if candidate.host().is_none() || candidate.port_or_known_default().is_none() {
            return Ok(None);
        }
        // normalize_host omits a default port but preserves the raw host case.
        // Preserve its spelling for DNS/SNI too: URL canonicalization of
        // numeric or percent host text must not select a different destination.
        let raw_host = if address.starts_with('[') {
            let Some(end) = address.find(']') else {
                return Ok(None);
            };
            &address[..=end]
        } else {
            address.split(':').next().unwrap_or_default()
        };
        authority = match candidate.port() {
            Some(port) => format!("{raw_host}:{port}"),
            None => raw_host.to_owned(),
        };
        host = raw_host.trim_matches(['[', ']']).to_owned();
        origin = candidate;
        if !path.bytes().all(path_byte) {
            return Ok(None);
        }
        path.to_owned()
    } else {
        if !reference.bytes().all(path_byte) {
            return Ok(None);
        }
        if reference
            .split(['/', '?'])
            .next()
            .unwrap_or_default()
            .contains(':')
        {
            return Err(Error::Redirect);
        }
        if reference.starts_with('/') {
            reference.to_owned()
        } else {
            // OTP parses the empty path in ?query/#fragment/empty references
            // and merges it with the parent directory; it keeps raw dot and
            // percent segments on the wire rather than normalizing them.
            let current = current.path.split('?').next().unwrap_or_default();
            let parent = current.rsplit_once('/').map_or("", |(parent, _)| parent);
            format!("{parent}/{reference}")
        }
    };
    // add_question_mark omits an empty query, but not a nonempty raw query.
    let path = match path.split_once('?') {
        Some((path, "")) => path,
        _ => &path,
    };
    if path.len() > maximum {
        return Err(Error::ResourceLimit);
    }
    Ok(Some(Target {
        origin,
        host,
        authority,
        path: path.to_owned(),
    }))
}
