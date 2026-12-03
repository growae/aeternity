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
pub(super) async fn accept(stream: TcpStream, config: &Config) -> Result<(Socket, Vec<u8>), Error> {
    let upgraded = Arc::new(AtomicBool::new(false));
    let io = Stream {
        inner: stream,
        remaining: config.header_bytes,
        upgraded: upgraded.clone(),
        last_read: Instant::now(),
    };
    let mut query = Vec::new();
    let callback = |request: &Request, response: Response| {
        if request.uri().path() != "/channel" {
            let mut error = tungstenite::http::Response::new(None);
            *error.status_mut() = StatusCode::NOT_FOUND;
            return Err(error);
        }
        query = request.uri().query().unwrap_or("").as_bytes().to_vec();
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
    .map_err(|_| Error::Timeout)??;
    Ok((socket, query))
}
