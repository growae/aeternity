use super::*;
use std::{
    io,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        handshake::server::{Request, Response},
        http::StatusCode,
        protocol::WebSocketConfig,
    },
};

// Bound input before Tungstenite accumulates the HTTP upgrade. The callback
// releases this bound only after a complete, accepted handshake. Bytes read
// ahead with the upgrade remain in Tungstenite's buffer for the first frame.
pub(super) struct Stream {
    inner: TcpStream,
    remaining: usize,
    upgraded: Arc<AtomicBool>,
    last_read: Instant,
}
impl Stream {
    pub(super) fn last_read(&self) -> Instant {
        self.last_read
    }
}
impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.upgraded.load(Ordering::Acquire) {
            let before = out.filled().len();
            let result = Pin::new(&mut self.inner).poll_read(cx, out);
            if out.filled().len() > before {
                self.last_read = Instant::now();
            }
            return result;
        }
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.remaining == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "channel upgrade header limit",
            )));
        }
        let mut limited = out.take(self.remaining);
        let result = Pin::new(&mut self.inner).poll_read(cx, &mut limited);
        let n = limited.filled().len();
        // ReadBuf::take initializes its own prefix. Copying through put_slice
        // also marks the original buffer initialized without unsafe code.
        let bytes = limited.filled().to_vec();
        out.put_slice(&bytes);
        self.remaining -= n;
        if n > 0 {
            self.last_read = Instant::now();
        }
        result
    }
}
impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
pub(super) struct Upgrade {
    pub socket: Socket,
    pub query_bytes: usize,
    pub params: Result<core::Params, core::Failure>,
}

pub(super) async fn accept(
    stream: TcpStream,
    config: &Config,
    observer: &crate::channels::recording::Observer,
) -> Result<Upgrade, Error> {
    let upgraded = Arc::new(AtomicBool::new(false));
    let io = Stream {
        inner: stream,
        remaining: config.header_bytes,
        upgraded: upgraded.clone(),
        last_read: Instant::now(),
    };
    let mut query = None;
    let mut malformed_query = false;
    let callback = |request: &Request, response: Response| {
        let reject = |status| {
            let mut error = tungstenite::http::Response::new(None);
            *error.status_mut() = status;
            error.headers_mut().insert(
                tungstenite::http::header::CONTENT_LENGTH,
                tungstenite::http::HeaderValue::from_static("0"),
            );
            Err(error)
        };
        // Cowboy routes the decoded path before sc_ws_handler sees the query.
        match crate::http::channel_path(request.uri().path()) {
            Some(true) => (),
            Some(false) => return reject(StatusCode::NOT_FOUND),
            None => return reject(StatusCode::BAD_REQUEST),
        }
        // sc_ws_handler:init/2 calls cowboy_req:parse_qs before requesting
        // an upgrade. A syntax error gets an empty HTTP 400. Local limits
        // and semantic option checks keep their post-upgrade behavior.
        let bytes = request.uri().query().unwrap_or("").as_bytes();
        let params = core::Params::parse(
            bytes,
            core::Limits {
                query_bytes: config.header_bytes,
                pairs: 128,
            },
        );
        if matches!(params, Err(core::Failure::MalformedQuery)) {
            malformed_query = true;
            return reject(StatusCode::BAD_REQUEST);
        }
        // cow_qs returns [] only for an absent, empty or separator-only
        // query. The configured sc_ws_handler:init/2 evaluates
        // censor_init_opts([]), which has no matching censor_init_opt/2
        // clause. Match Cowboy's empty HTTP 500 without logging the query.
        if bytes.iter().all(|b| *b == b'&') && observer.has_channel_logger() {
            return reject(StatusCode::INTERNAL_SERVER_ERROR);
        }
        query = Some((bytes.len(), params));
        upgraded.store(true, Ordering::Release);
        Ok(response)
    };
    let ws = WebSocketConfig::default()
        .read_buffer_size(8192)
        .write_buffer_size(0)
        .max_write_buffer_size(config.output_bytes + 1024)
        .max_message_size(Some(config.input_bytes))
        .max_frame_size(Some(config.input_bytes));
    let socket = timeout_at(
        Instant::now() + config.handshake_timeout,
        accept_hdr_async_with_config(io, callback, Some(ws)),
    )
    .await
    .map_err(|_| Error::Timeout)?
    .map_err(|error| match error {
        tungstenite::Error::Http(ref response)
            if malformed_query && response.status() == StatusCode::BAD_REQUEST =>
        {
            Error::NativeStartup(core::Failure::MalformedQuery)
        }
        other => other.into(),
    })?;
    let (query_bytes, params) = query.ok_or(Error::Startup)?;
    Ok(Upgrade {
        socket,
        query_bytes,
        params,
    })
}

#[cfg(test)]
mod tests;
