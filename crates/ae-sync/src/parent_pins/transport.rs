use super::{Config, Error, Node};
use crate::{blocking, http};
use base64::Engine;
use std::{
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader},
    net::TcpStream,
    time::timeout,
};
mod redirect;
mod retry;

enum Exchange {
    Unavailable,
    Invalid,
    Received(http::Received),
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
pub(crate) struct Transport {
    pub config: Arc<Config>,
    tls: Arc<rustls::ClientConfig>,
    resolver: OnceLock<Result<blocking::Pool, Error>>,
}
fn exhausted(e: &std::io::Error) -> bool {
    // ENOMEM, system/process descriptor exhaustion, and ENOBUFS on the
    // supported Unix hosts. These are local failures, not negative proofs.
    e.kind() == std::io::ErrorKind::OutOfMemory
        || matches!(e.raw_os_error(), Some(12 | 23 | 24 | 55 | 105))
}
fn worker(e: blocking::Error) -> Error {
    match e {
        blocking::Error::Busy => Error::Busy,
        blocking::Error::Configuration => Error::Configuration,
        blocking::Error::Stopped | blocking::Error::Cancelled => Error::Closed,
        blocking::Error::Spawn => Error::Spawn,
        blocking::Error::Panicked => Error::Worker,
    }
}
pub(super) async fn cancelled(stop: &AtomicBool, cancel: &AtomicBool, deadline: Instant) -> Error {
    loop {
        if stop.load(Ordering::Acquire) || cancel.load(Ordering::Acquire) {
            return Error::Closed;
        }
        if Instant::now() >= deadline {
            return Error::Deadline;
        }
        tokio::time::sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(10)),
        )
        .await;
    }
}
impl Transport {
    pub fn new(config: Arc<Config>) -> Result<Self, Error> {
        let mut roots = rustls::RootCertStore::empty();
        if config.public_roots {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
        for der in &config.roots {
            roots
                .add(rustls::pki_types::CertificateDer::from(der.clone()))
                .map_err(|_| Error::Configuration)?;
        }
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Configuration)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            config,
            tls: Arc::new(tls),
            resolver: OnceLock::new(),
        })
    }
    async fn addresses(&self, target: &redirect::Target) -> Result<Vec<SocketAddr>, Error> {
        let port = target.origin.port_or_known_default().expect("checked port");
        if let Ok(ip) = target.host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        let host = target.host.clone();
        let pool = self
            .resolver
            .get_or_init(|| blocking::Pool::named("ae-parent-pin-dns", 1, 2, 16384).map_err(worker))
            .as_ref()
            .map_err(|e| *e)?;
        pool.submit(host.len() + 128, move |cancel| {
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            let addresses = match (host.as_str(), port).to_socket_addrs() {
                Ok(a) => a.take(16).collect(),
                Err(e) if exhausted(&e) => return Err(Error::ResourceLimit),
                Err(_) => vec![],
            };
            if cancel.cancelled() {
                return Err(Error::Closed);
            }
            Ok(addresses)
        })
        .map_err(worker)?
        .await
        .map_err(worker)?
    }
    async fn exchange(
        &self,
        node: &Node,
        target: &redirect::Target,
        body: Option<&[u8]>,
        authorization: bool,
        remaining_body: usize,
        check_disconnect: bool,
    ) -> Result<Exchange, Error> {
        if authorization && node.chain != super::Chain::Aeternity && node.credentials.is_none() {
            return Err(Error::Configuration);
        }
        let addresses = self.addresses(target).await?;
        let mut stream = None;
        for address in addresses {
            match TcpStream::connect(address).await {
                Ok(tcp) => {
                    stream = Some(tcp);
                    break;
                }
                Err(e) if exhausted(&e) => return Err(Error::ResourceLimit),
                Err(_) => (),
            }
        }
        let Some(tcp) = stream else {
            return Ok(Exchange::Unavailable);
        };
        let mut stream: Box<dyn Stream> = if target.origin.scheme() == "https" {
            let name = rustls::pki_types::ServerName::try_from(target.host.clone())
                .map_err(|_| Error::Configuration)?;
            match tokio_rustls::TlsConnector::from(self.tls.clone())
                .connect(name, tcp)
                .await
            {
                Ok(tls) => Box::new(tls),
                Err(e) if exhausted(&e) => return Err(Error::ResourceLimit),
                Err(_) => return Ok(Exchange::Invalid),
            }
        } else {
            Box::new(tcp)
        };
        let authority = &target.authority;
        let path = &target.path;
        let mut headers = format!(
            "{} {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n",
            if body.is_some() { "POST" } else { "GET" }
        );
        if authorization && node.chain != super::Chain::Aeternity {
            let (user, password) = node.credentials.as_ref().ok_or(Error::Configuration)?;
            let mut plain = user.clone();
            plain.push(b':');
            plain.extend_from_slice(password);
            use zeroize::Zeroize;
            let auth = base64::engine::general_purpose::STANDARD.encode(&plain);
            plain.zeroize();
            headers.push_str(&format!("Authorization: Basic {auth}\r\n"));
        }
        if let Some(body) = body {
            if body.len() > self.config.maximum_body_bytes {
                return Err(Error::ResourceLimit);
            }
            headers.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n",
                body.len()
            ));
        }
        headers.push_str("\r\n");
        if headers.len() > self.config.maximum_header_bytes {
            return Err(Error::ResourceLimit);
        }
        for bytes in [Some(headers.as_bytes()), body].into_iter().flatten() {
            match http::write(&mut stream, bytes).await {
                Ok(()) => (),
                Err(http::Error::Limit) => return Err(Error::ResourceLimit),
                Err(_) => return Ok(Exchange::Unavailable),
            }
        }
        if check_disconnect {
            // Distinguish a closed connection before any reply from a malformed
            // or truncated HTTP response. Leave the first byte for the parser.
            let mut reader = BufReader::with_capacity(1, stream);
            match reader.fill_buf().await {
                Ok([]) => return Ok(Exchange::Unavailable),
                Ok(_) => stream = Box::new(reader),
                Err(e) if exhausted(&e) => return Err(Error::ResourceLimit),
                Err(_) => return Ok(Exchange::Unavailable),
            }
        }
        match http::read_with_policy(
            &mut stream,
            &http::Limits {
                header_bytes: self.config.maximum_header_bytes,
                body_bytes: remaining_body,
            },
            http::ReadPolicy {
                // OTP httpc ignores informational replies and waits for the
                // final response. All headers share one cumulative byte limit.
                interim_responses: self.config.maximum_header_bytes,
                native_retry_after: true,
                ..Default::default()
            },
        )
        .await
        {
            Ok(reply) => Ok(Exchange::Received(reply)),
            Err(http::Error::Limit | http::Error::Io(std::io::ErrorKind::OutOfMemory)) => {
                Err(Error::ResourceLimit)
            }
            Err(_) => Ok(Exchange::Invalid),
        }
    }
    pub(crate) async fn response(
        &self,
        node: &Node,
        path: &str,
        body: Option<&[u8]>,
    ) -> Result<Option<http::Response>, Error> {
        self.response_with_reconnect(node, path, body, &[]).await
    }
    // This read is only for an existing undecided parent spend. Ordinary
    // lookups and broadcasts retain their original transport behavior.
    pub(super) async fn reconcile_transaction(
        &self,
        node: &Node,
        hash: &str,
    ) -> Result<Option<serde_json::Value>, Error> {
        let reply = self
            .response_with_reconnect(
                node,
                &format!("/v3/transactions/{hash}"),
                None,
                &[Duration::from_millis(50), Duration::from_millis(100)],
            )
            .await?;
        Self::json(reply)
    }
    async fn response_with_reconnect(
        &self,
        node: &Node,
        path: &str,
        body: Option<&[u8]>,
        delays: &[Duration],
    ) -> Result<Option<http::Response>, Error> {
        if path
            .bytes()
            .any(|b| b <= 32 || b >= 127 || matches!(b, b'#' | b'\\'))
        {
            return Ok(None);
        }
        // One request deadline covers every follow, including DNS/connect/body.
        match timeout(self.config.request_timeout, async {
            // Destination state changes per hop; the configured Node remains
            // the credential owner under the caller's original admission slot.
            let mut target = redirect::Target::initial(&node.origin, path);
            let mut body = body;
            let authorization = body.is_some();
            let mut remaining = self.config.maximum_body_bytes;
            let mut follows = 0;
            // Share the reconnect budget across redirects and native retries.
            // Even a redirect to GET cannot make a POST replayable.
            let mut reconnect = if body.is_none() { delays } else { &[] };
            loop {
                let reply = match self
                    .exchange(
                        node,
                        &target,
                        body,
                        authorization,
                        remaining,
                        !reconnect.is_empty(),
                    )
                    .await?
                {
                    Exchange::Received(reply) => reply,
                    Exchange::Invalid => return Ok(None),
                    Exchange::Unavailable => {
                        let Some((delay, rest)) = reconnect.split_first() else {
                            return Ok(None);
                        };
                        reconnect = rest;
                        tokio::time::sleep(*delay).await;
                        continue;
                    }
                };
                remaining = remaining
                    .checked_sub(reply.response.body.len())
                    .ok_or(Error::ResourceLimit)?;
                if reply.response.status == 503 {
                    let delay = match retry::delay(reply.retry_after.as_deref()) {
                        Ok(Some(delay)) => delay,
                        Ok(None) => return Ok(Some(reply.response)),
                        Err(()) => return Ok(None),
                    };
                    // Native retries have no fixed count. The existing request
                    // deadline, response budget and owner cancellation remain.
                    tokio::time::sleep(delay).await;
                    continue;
                }
                // OTP uses redircount > HTTP_MAX_REDIRECTS (4): the sixth
                // response, or a response without Location, stays transparent.
                if follows == 5 || !redirect::followed(reply.response.status) {
                    return Ok(Some(reply.response));
                }
                let Some(location) = reply.location else {
                    return Ok(Some(reply.response));
                };
                let Some(next) =
                    redirect::target(&target, &location, self.config.maximum_header_bytes)?
                else {
                    return Ok(None);
                };
                target = next;
                follows += 1;
                if matches!(reply.response.status, 301..=303) {
                    body = None;
                }
            }
        })
        .await
        {
            Ok(reply) => reply,
            Err(_) => Ok(None), // native HTTP timeout is a failed lookup
        }
    }
    pub async fn request(
        &self,
        node: &Node,
        path: &str,
        body: Option<&[u8]>,
    ) -> Result<Option<serde_json::Value>, Error> {
        Self::json(self.response(node, path, body).await?)
    }
    fn json(reply: Option<http::Response>) -> Result<Option<serde_json::Value>, Error> {
        let Some(reply) = reply.filter(|r| r.status == 200) else {
            return Ok(None);
        };
        match serde_json::from_slice(&reply.body) {
            Ok(json) => Ok(Some(json)),
            Err(e) if e.to_string().starts_with("recursion limit exceeded") => {
                Err(Error::ResourceLimit)
            }
            Err(_) => Ok(None),
        }
    }
}
