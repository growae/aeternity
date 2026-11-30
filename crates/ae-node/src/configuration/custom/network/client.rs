// OTP26 httpc redirect/status behavior, Copyright Ericsson AB 2004-2024.
// Apache-2.0: LICENSE-APACHE-2.0. Modified: owned worker, bounded resources,
// verified Rustls transport and no cross-origin credential forwarding.
use ae_sync::http::{self, ReadPolicy};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{net::ToSocketAddrs, path::PathBuf, sync::Arc, time::Duration};
use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Debug)]
pub(super) enum Error {
    Invalid,
    Limit,
    #[allow(dead_code)] // Constructed by the trust loader on unsupported platforms.
    Unsupported,
}
pub(super) type Result<T> = std::result::Result<T, Error>;
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

#[derive(Clone)]
struct Target {
    secure: bool,
    host: String,
    port: u16,
    path: String,
    authorization: Option<String>,
}
impl Target {
    fn parse(url: &str) -> Result<Self> {
        if url.len() > super::super::uri::MAX_URI || !super::super::uri::absolute(url) {
            return Err(Error::Invalid);
        }
        let (secure, rest) = if let Some(rest) = url.strip_prefix("http://") {
            (false, rest)
        } else if let Some(rest) = url.strip_prefix("https://") {
            (true, rest)
        } else {
            return Err(Error::Invalid);
        };
        let rest = rest.split('#').next().unwrap();
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, path) = rest.split_at(end);
        let (authority, authorization) = if let Some((user, host)) = authority.split_once('@') {
            let user = if user.contains(':') {
                user.to_owned()
            } else {
                format!("{user}:")
            };
            (host, Some(format!("Basic {}", STANDARD.encode(user))))
        } else {
            (authority, None)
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
                .map_or((authority, None), |(a, b)| (a, Some(b)))
        };
        if host.is_empty() || host.len() > 1024 {
            return Err(Error::Invalid);
        }
        let port = port.map_or(Ok(if secure { 443 } else { 80 }), |p| {
            p.parse().map_err(|_| Error::Invalid)
        })?;
        let path = if path.starts_with('/') {
            path.into()
        } else {
            format!("/{path}")
        };
        Ok(Self {
            secure,
            host: host.into(),
            port,
            path,
            authorization,
        })
    }
    fn authority(&self) -> String {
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
    fn redirect(&self, location: &str) -> Result<Self> {
        if location.len() > 4096 {
            return Err(Error::Limit);
        }
        let scheme = if self.secure { "https" } else { "http" };
        let mut target = if super::super::uri::absolute(location) {
            Self::parse(location)?
        } else if location.starts_with("//") {
            Self::parse(&format!("{scheme}:{location}"))?
        } else {
            if !super::super::uri::absolute(&format!("x:{location}")) {
                return Err(Error::Invalid);
            }
            let location = location.split('#').next().unwrap();
            let path = if location.starts_with('/') {
                location.into()
            } else {
                let old = self.path.split('?').next().unwrap();
                let parent = old.rsplit_once('/').map_or("", |(p, _)| p);
                format!("{parent}/{location}")
            };
            Self::parse(&format!("{scheme}://{}{path}", self.authority()))?
        };
        // A redirect response cannot authorize sending supplied credentials to
        // another origin, or introduce new credentials through its Location.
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

pub(super) struct Client {
    roots: Vec<Vec<u8>>,
    paths: Option<Vec<PathBuf>>,
    tls: Option<tokio_rustls::TlsConnector>,
}
impl Client {
    pub(super) fn new(roots: Vec<Vec<u8>>, paths: Option<Vec<PathBuf>>) -> Self {
        Self {
            roots,
            paths,
            tls: None,
        }
    }
    pub(super) async fn fetch(&mut self, url: &str, maximum: usize) -> Result<Vec<u8>> {
        let mut target = Target::parse(url)?;
        // Publish only a successfully loaded trust snapshot. Ordinary HTTP/status
        // failures keep it; an unavailable source can be retried on a later fetch.
        if self.tls.is_none() {
            let mut store = rustls::RootCertStore::empty();
            for cert in super::trust::load(self.paths.as_deref())? {
                super::trust::add(&mut store, &cert)?;
            }
            for root in &self.roots {
                store
                    .add(rustls::pki_types::CertificateDer::from(root.clone()))
                    .map_err(|_| Error::Invalid)?;
            }
            let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Invalid)?
            .with_root_certificates(store)
            .with_no_client_auth();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            self.tls = Some(tokio_rustls::TlsConnector::from(Arc::new(config)));
        }
        let tls = self.tls.as_ref().unwrap();
        let mut redirects = 0;
        let mut retries = 0;
        let mut remaining = maximum;
        loop {
            // System DNS is synchronous inside this disposable worker. The owner
            // kills and reaps the process at its deadline, including stalled DNS.
            let addresses: Vec<_> = (target.host.as_str(), target.port)
                .to_socket_addrs()
                .map_err(io_error)?
                // Jesse uses httpc's default `inet` profile. An IPv6 address
                // must not select a different schema, even after a redirect.
                .filter(std::net::SocketAddr::is_ipv4)
                .take(16)
                .collect();
            let mut socket = None;
            let mut timed_out = false;
            for address in addresses {
                match tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::net::TcpStream::connect(address),
                )
                .await
                {
                    Ok(Ok(connected)) => {
                        socket = Some(connected);
                        break;
                    }
                    Ok(Err(error)) => {
                        if matches!(io_error(error), Error::Limit) {
                            return Err(Error::Limit);
                        }
                    }
                    Err(_) => timed_out = true,
                }
            }
            let socket = socket.ok_or(if timed_out {
                Error::Limit
            } else {
                Error::Invalid
            })?;
            let mut stream: Box<dyn Stream> = if target.secure {
                let name = rustls::pki_types::ServerName::try_from(target.host.clone())
                    .map_err(|_| Error::Invalid)?;
                Box::new(tls.connect(name, socket).await.map_err(io_error)?)
            } else {
                Box::new(socket)
            };
            let auth = target
                .authorization
                .as_ref()
                .map_or(String::new(), |v| format!("Authorization: {v}\r\n"));
            let request = format!(
                "GET {} HTTP/1.1\r\nHost: {}\r\nContent-Length: 0\r\nConnection: close\r\n{auth}\r\n",
                target.path,
                target.authority()
            );
            if request.len() > 32 << 10 {
                return Err(Error::Limit);
            }
            http::write(&mut stream, request.as_bytes())
                .await
                .map_err(http_error)?;
            let received = http::read_with_policy(
                &mut stream,
                &http::Limits {
                    header_bytes: 64 << 10,
                    body_bytes: remaining,
                },
                ReadPolicy {
                    raw_content_encoding: true,
                    identical_content_lengths: true,
                    ignore_surplus: true,
                    interim_responses: 16,
                    retry_after: true,
                },
            )
            .await
            .map_err(http_error)?;
            let response = received.response;
            remaining = remaining
                .checked_sub(response.body.len())
                .ok_or(Error::Limit)?;
            if response.status == 200 {
                return Ok(response.body);
            }
            if matches!(response.status, 300 | 301 | 302 | 303 | 307 | 308) {
                let location = received.location.ok_or(Error::Invalid)?;
                if redirects == 5 {
                    return Err(Error::Invalid);
                }
                target = target.redirect(&location)?;
                redirects += 1;
            } else if response.status == 503
                && let Some(retry) = received.retry_after
            {
                if retry.len() >= 3 {
                    return Err(Error::Invalid);
                }
                let seconds: u64 = retry.parse().map_err(|_| Error::Invalid)?;
                if retries == 16 {
                    return Err(Error::Limit);
                }
                retries += 1;
                tokio::time::sleep(Duration::from_secs(seconds)).await;
            } else {
                return Err(Error::Invalid);
            }
        }
    }
}
fn http_error(error: http::Error) -> Error {
    match error {
        http::Error::Limit => Error::Limit,
        _ => Error::Invalid,
    }
}
pub(super) fn io_error(error: std::io::Error) -> Error {
    http_error(http::Error::from(error))
}
