use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::watch,
    time::Instant,
};

pub(super) struct Socket {
    stream: TcpStream,
    activity: watch::Sender<Instant>,
}
impl Socket {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            activity: watch::channel(Instant::now()).0,
        }
    }
    pub(super) async fn write_response(&mut self, header: &[u8], body: &[u8]) -> io::Result<()> {
        write_parts(&mut self.stream, header, body).await
    }
    pub fn inactivity(&self, timeout: Duration) -> impl Future<Output = ()> + Send + 'static {
        let mut activity = self.activity.subscribe();
        async move {
            loop {
                let deadline = *activity.borrow_and_update() + timeout;
                tokio::select! {
                    biased;
                    changed = activity.changed() => if changed.is_err() { return; },
                    _ = tokio::time::sleep_until(deadline) => return,
                }
            }
        }
    }
}
impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            self.activity.send_replace(Instant::now());
        }
        result
    }
}
impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

// Submit both slices together. Two separate small writes on a persistent
// connection can leave the body waiting for acknowledgement of the header.
async fn write_parts(
    writer: &mut (impl AsyncWrite + Unpin),
    header: &[u8],
    body: &[u8],
) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut parts = [io::IoSlice::new(header), io::IoSlice::new(body)];
    let mut remaining = if body.is_empty() {
        &mut parts[..1]
    } else {
        &mut parts[..]
    };
    while !remaining.is_empty() {
        match writer.write_vectored(remaining).await {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => io::IoSlice::advance_slices(&mut remaining, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default)]
    struct Output {
        limit: usize,
        fault: Option<io::ErrorKind>,
        bytes: Vec<u8>,
        offered: Vec<Vec<usize>>,
    }
    impl AsyncWrite for Output {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            panic!("expected a vectored write")
        }
        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            slices: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            self.offered.push(slices.iter().map(|s| s.len()).collect());
            if let Some(kind) = self.fault.take() {
                return Poll::Ready(Err(kind.into()));
            }
            let start = self.bytes.len();
            let limit = self.limit;
            self.bytes
                .extend(slices.iter().flat_map(|s| s.iter().copied()).take(limit));
            Poll::Ready(Ok(self.bytes.len() - start))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    #[tokio::test]
    async fn response_starts_with_one_vectored_write_and_resumes_at_each_split() {
        let header = b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\n";
        let body = b"t\0st";
        let expected = [&header[..], &body[..]].concat();
        for limit in 1..=expected.len() {
            let mut out = Output {
                limit,
                ..Default::default()
            };
            write_parts(&mut out, header, body).await.unwrap();
            assert_eq!(out.offered[0], [header.len(), body.len()]);
            assert_eq!(out.offered.len(), expected.len().div_ceil(limit));
            assert_eq!(out.bytes, expected);
        }
    }
    #[tokio::test]
    async fn response_handles_no_body_interrupts_and_terminal_errors() {
        let mut out = Output {
            limit: 7,
            fault: Some(io::ErrorKind::Interrupted),
            ..Default::default()
        };
        write_parts(&mut out, b"head", b"").await.unwrap();
        assert_eq!(out.offered, [vec![4], vec![4]]);
        assert_eq!(out.bytes, b"head");
        out.limit = 0;
        assert_eq!(
            write_parts(&mut out, b"head", b"data")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WriteZero
        );
        out.fault = Some(io::ErrorKind::BrokenPipe);
        assert_eq!(
            write_parts(&mut out, b"head", b"data")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(out.bytes, b"head");
    }
}
