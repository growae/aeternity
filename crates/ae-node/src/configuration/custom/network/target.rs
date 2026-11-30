// OTP26 uri_string/httpc/httpc_request/httpc_response behavior.
// Copyright Ericsson AB 2004-2024. Apache-2.0: LICENSE-APACHE-2.0.
// Modified: bounded Rust targets and no cross-origin credential forwarding.
use super::client::{Error, Result};
use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) struct Target {
    pub(super) secure: bool,
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) path: String,
    pub(super) authorization: Option<String>,
}
impl Target {
    pub(super) fn parse(url: &str) -> Result<Self> {
        Self::from_url(url, true)
    }
    fn from_url(url: &str, initial: bool) -> Result<Self> {
        if url.len() > super::super::uri::MAX_URI {
            return Err(Error::Limit);
        }
        if !super::super::uri::absolute(url) {
            return Err(Error::Invalid);
        }
        let (scheme, rest) = url.split_once("://").ok_or(Error::Invalid)?;
        let scheme = if initial {
            scheme.to_ascii_lowercase()
        } else {
            scheme.to_owned()
        };
        let secure = match scheme.as_str() {
            "http" => false,
            "https" => true,
            _ => {
                let authority = rest.split(['/', '?', '#']).next().unwrap();
                // With an explicit port, native redirects can reach an
                // unsupported handler scheme without completing the caller.
                // Keep this unsupported transition distinct from rejection.
                if !initial
                    && authority.rsplit_once(':').is_some_and(|(_, port)| {
                        !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
                    })
                {
                    return Err(Error::Unsupported);
                }
                return Err(Error::Invalid);
            }
        };
        let (rest, fragment) = rest
            .split_once('#')
            .map_or((rest, None), |(a, b)| (a, Some(b)));
        if initial && let Some(fragment) = fragment {
            percent(fragment)?;
        }
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, path_query) = rest.split_at(end);
        let (authority, user) = authority
            .split_once('@')
            .map_or((authority, None), |(u, h)| (h, Some(u)));
        let authorization = if initial {
            match user.map(percent).transpose()? {
                Some(user) => {
                    let tokens: Vec<_> = user.split(':').filter(|s| !s.is_empty()).collect();
                    match tokens.as_slice() {
                        [user] => Some(format!("Basic {}", STANDARD.encode(format!("{user}:")))),
                        [user, password] => Some(format!(
                            "Basic {}",
                            STANDARD.encode(format!("{user}:{password}"))
                        )),
                        _ => None,
                    }
                }
                None => None,
            }
        } else {
            None
        };
        let (host, port) = if let Some(authority) = authority.strip_prefix('[') {
            let (host, suffix) = authority.split_once(']').ok_or(Error::Invalid)?;
            (
                host,
                if suffix.is_empty() {
                    None
                } else {
                    Some(suffix.strip_prefix(':').ok_or(Error::Invalid)?)
                },
            )
        } else {
            authority
                .split_once(':')
                .map_or((authority, None), |(h, p)| (h, Some(p)))
        };
        let host = if initial {
            percent(&host.to_ascii_lowercase())?
        } else {
            host.to_owned()
        };
        if host.is_empty() || host.len() > 1024 {
            return Err(Error::Invalid);
        }
        let port = port
            .filter(|p| !p.is_empty())
            .map_or(Ok(if secure { 443 } else { 80 }), |p| {
                p.parse().map_err(|_| Error::Invalid)
            })?;
        let (path, query) = path_query
            .split_once('?')
            .map_or((path_query, None), |(p, q)| (p, Some(q)));
        let (mut path, query) = if initial {
            (
                dots(&percent(if path.is_empty() { "/" } else { path })?),
                query.map(percent).transpose()?,
            )
        } else {
            // Native redirects use the parsed path/query for the wire target,
            // even if normalization of the separate absolute URI fails.
            (path.to_owned(), query.map(str::to_owned))
        };
        if let Some(query) = query.filter(|q| !q.is_empty()) {
            path.push('?');
            path.push_str(&query);
        }
        Ok(Self {
            secure,
            host,
            port,
            path,
            authorization,
        })
    }
    pub(super) fn authority(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        if self.port == if self.secure { 443 } else { 80 } {
            host
        } else {
            format!("{host}:{}", self.port)
        }
    }
    pub(super) fn redirect(&self, location: &str) -> Result<Self> {
        if location.len() > 4096 {
            return Err(Error::Limit);
        }
        let scheme = if self.secure { "https" } else { "http" };
        let mut target = if super::super::uri::absolute(location) {
            Self::from_url(location, false)?
        } else if location.starts_with("//") {
            Self::from_url(&format!("{scheme}:{location}"), false)?
        } else {
            let path_part = location.split(['?', '#']).next().unwrap();
            if (!path_part.starts_with('/') && path_part.split('/').next().unwrap().contains(':'))
                || !super::super::uri::absolute(&format!("x:{location}"))
            {
                return Err(Error::Invalid);
            }
            let location = location.split('#').next().unwrap();
            let path = if location.starts_with('/') {
                location.to_owned()
            } else {
                let old = self.path.split('?').next().unwrap();
                let parent = old.rsplit_once('/').map_or("", |(p, _)| p);
                format!("{parent}/{location}")
            };
            Self::from_url(&format!("{scheme}://{}{path}", self.authority()), false)?
        };
        target.authorization = if self.secure == target.secure
            && self.port == target.port
            && self.host.eq_ignore_ascii_case(&target.host)
        {
            self.authorization.clone()
        } else {
            None
        };
        Ok(target)
    }
}
fn percent(value: &str) -> Result<String> {
    let mut bytes = value.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    while let Some(&byte) = bytes.first() {
        if byte == b'%' && bytes.len() >= 3 {
            let hi = char::from(bytes[1]).to_digit(16).ok_or(Error::Invalid)?;
            let lo = char::from(bytes[2]).to_digit(16).ok_or(Error::Invalid)?;
            let decoded = (hi * 16 + lo) as u8;
            if decoded.is_ascii_alphanumeric() || b"-._~".contains(&decoded) {
                out.push(char::from(decoded));
            } else {
                out.push('%');
                out.push(char::from(bytes[1].to_ascii_uppercase()));
                out.push(char::from(bytes[2].to_ascii_uppercase()));
            }
            bytes = &bytes[3..];
        } else {
            out.push(char::from(byte));
            bytes = &bytes[1..];
        }
    }
    Ok(out)
}
fn dots(mut path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    while !path.is_empty() {
        if let Some(rest) = path.strip_prefix("../") {
            path = rest;
        } else if let Some(rest) = path.strip_prefix("./") {
            path = rest;
        } else if path.starts_with("/./") {
            path = path.strip_prefix("/.").unwrap();
        } else if path == "/." {
            path = "/";
        } else if path.starts_with("/../") || path == "/.." {
            out.truncate(out.rfind('/').unwrap_or(0));
            path = if path == "/.." {
                "/"
            } else {
                path.strip_prefix("/..").unwrap()
            };
        } else if path == "." || path == ".." {
            path = "";
        } else {
            let end = if let Some(rest) = path.strip_prefix('/') {
                rest.find('/').map_or(path.len(), |n| n + 1)
            } else {
                path.find('/').unwrap_or(path.len())
            };
            out.push_str(&path[..end]);
            path = &path[end..];
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn target_and_redirect_resource_bounds() {
        let prefix = "http://127.0.0.1/";
        let exact = format!(
            "{prefix}{}",
            "a".repeat(super::super::super::uri::MAX_URI - prefix.len())
        );
        assert!(Target::parse(&exact).is_ok());
        assert!(matches!(
            Target::parse(&(exact.clone() + "a")),
            Err(Error::Limit)
        ));
        let target = Target::parse(&format!("{prefix}{}/last", "a".repeat(14000))).unwrap();
        assert!(target.redirect(&"b".repeat(1024)).is_ok());
        assert!(matches!(
            target.redirect(&"b".repeat(4096)),
            Err(Error::Limit)
        ));
        assert!(matches!(
            target.redirect(&"b".repeat(4097)),
            Err(Error::Limit)
        ));
    }
}
