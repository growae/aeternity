// Request targets in Cowboy's cowboy_http and cow_http_hd, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.

// Leave path bindings and query values encoded for the existing route and
// parameter decoders. A proxy's absolute URI is always handled locally.
pub(super) fn split<'a>(
    method: &str,
    uri: &'a str,
    host: Option<&str>,
) -> Result<(&'a str, &'a str), u16> {
    if method == "OPTIONS" && uri == "*" {
        return Ok(("*", ""));
    }
    let uri = uri.split_once('#').map_or(uri, |(uri, _)| uri);
    let target = if uri.starts_with('/') {
        uri
    } else {
        let (scheme, rest) = uri.split_once("://").ok_or(400u16)?;
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return Err(400);
        }
        let (authority, target) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
        // Cowboy starts with 255 bytes and checks the limit before consuming
        // the delimiter. Compare Host before any case or port normalization.
        if authority.len() >= 255 {
            return Err(414);
        }
        if host.is_some_and(|h| h != authority) || !valid_authority(authority) {
            return Err(400);
        }
        target
    };
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    Ok((if path.is_empty() { "/" } else { path }, query))
}

fn valid_authority(authority: &str) -> bool {
    let port = if let Some(literal) = authority.strip_prefix('[') {
        let Some((address, suffix)) = literal.split_once(']') else {
            return false;
        };
        if address.is_empty()
            || !address
                .bytes()
                .all(|c| c.is_ascii_hexdigit() || matches!(c, b':' | b'.'))
        {
            return false;
        }
        if suffix.is_empty() {
            return true;
        }
        let Some(port) = suffix.strip_prefix(':') else {
            return false;
        };
        port
    } else {
        let (name, port) = authority
            .split_once(':')
            .map_or((authority, None), |(name, port)| (name, Some(port)));
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=".contains(&c))
        {
            return false;
        }
        let Some(port) = port else {
            return true;
        };
        port
    };
    port.parse::<u16>().is_ok_and(|n| n > 0)
}

#[cfg(test)]
mod tests {
    use super::split;

    #[test]
    fn absolute_form_preserves_the_encoded_path_and_query() {
        let resource = "/v3/names/a%23b.chain?int-as-string=true&label=%3F+x?y";
        let expected = Ok(("/v3/names/a%23b.chain", "int-as-string=true&label=%3F+x?y"));
        for (scheme, host) in [
            ("http", "example.org"),
            ("HTTPS", "example.org:443"),
            ("https", "[::1]:3013"),
        ] {
            let uri = format!("{scheme}://{host}{resource}#section");
            assert_eq!(split("GET", &uri, Some(host)), expected);
            assert_eq!(split("GET", &uri, None), expected);
        }
        assert_eq!(split("GET", &format!("{resource}#section"), None), expected);
        assert_eq!(
            split("GET", "http://example.org?key=v", Some("example.org")),
            Ok(("/", "key=v"))
        );
        assert_eq!(
            split("GET", "http://example.org", Some("example.org")),
            Ok(("/", ""))
        );
        assert_eq!(split("OPTIONS", "*", None), Ok(("*", "")));
        assert_eq!(split("GET", "*", None), Err(400));
    }

    #[test]
    fn absolute_form_uses_cowboy_authority_and_port_rules() {
        for host in [
            "example.org",
            "example.org:80",
            "example.org:65535",
            "[::1]",
            "127.0.0.1:3013",
        ] {
            let uri = format!("http://{host}/api");
            assert_eq!(split("GET", &uri, Some(host)), Ok(("/api", "")));
            assert_eq!(split("GET", &uri, Some("other.example")), Err(400));
        }
        for host in [
            "",
            ":80",
            "example.org:",
            "example.org:0",
            "example.org:65536",
            "[::1",
            "user@example.org",
        ] {
            let uri = format!("http://{host}/api");
            assert_eq!(split("GET", &uri, Some(host)), Err(400));
        }
        for n in [254, 255] {
            let host = "a".repeat(n);
            let uri = format!("http://{host}/api");
            assert_eq!(
                split("GET", &uri, Some(&host)),
                if n == 254 { Ok(("/api", "")) } else { Err(414) }
            );
        }
    }
}
