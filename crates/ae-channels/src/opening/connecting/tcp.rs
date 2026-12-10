use crate::noise::{
    cleanup,
    socket::{CloseOptions, Socket},
};
use crate::options::TcpOptions;
use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::net::{TcpSocket, ToSocketAddrs, lookup_host};

pub(super) fn socket(address: SocketAddr, options: &TcpOptions) -> io::Result<TcpSocket> {
    let local = options.binding.local_address(address).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "incompatible channel source address",
        )
    })?;
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(options.reuseaddr)?;
    socket.set_nodelay(options.nodelay)?;
    socket.set_keepalive(options.keepalive)?;
    if let Some(size) = options.send_buffer {
        socket.set_send_buffer_size(size)?;
    }
    if let Some(size) = options.receive_buffer {
        socket.set_recv_buffer_size(size)?;
    }
    if let Some(local) = local {
        socket.bind(local)?;
    }
    Ok(socket)
}

pub(super) async fn connect(
    address: impl ToSocketAddrs,
    options: &TcpOptions,
    cleanup: Option<&cleanup::Handle>,
) -> io::Result<Socket> {
    let mut last_error = None;
    for address in lookup_host(address).await? {
        if !options.binding.accepts(address) {
            continue;
        }
        match async { prepare(address, options, cleanup)?.connect(address).await }.await {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "could not resolve any addresses",
        )
    }))
}

struct Prepared {
    socket: TcpSocket,
    lease: Option<cleanup::Lease>,
    close: CloseOptions,
}
fn prepare(
    address: SocketAddr,
    options: &TcpOptions,
    cleanup: Option<&cleanup::Handle>,
) -> io::Result<Prepared> {
    let mut prepared = Prepared {
        socket: socket(address, options)?,
        lease: None,
        close: CloseOptions::default(),
    };
    if let Some(value) = options.linger {
        if value.enabled {
            if !cfg!(unix) {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "native linger backend",
                ));
            }
            prepared.lease = Some(
                cleanup
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "linger requires socket cleanup owner",
                        )
                    })?
                    .register(&prepared.socket)?,
            );
        }
        prepared.close = crate::noise::socket::apply(&prepared.socket, value);
    }
    Ok(prepared)
}
impl Prepared {
    fn connect(
        self,
        address: SocketAddr,
    ) -> Connecting<impl Future<Output = io::Result<tokio::net::TcpStream>>> {
        Connecting {
            future: Box::pin(self.socket.connect(address)),
            lease: self.lease,
            close: self.close,
        }
    }
}
// Destruction of a cancelled connect future closes its Tokio descriptor before
// releasing the lease. Keeping the lease only outside timeout_at is not enough.
struct Connecting<F> {
    future: Pin<Box<F>>,
    lease: Option<cleanup::Lease>,
    close: CloseOptions,
}
impl<F: Future<Output = io::Result<tokio::net::TcpStream>>> Future for Connecting<F> {
    type Output = io::Result<Socket>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.future
            .as_mut()
            .poll(cx)
            .map(|result| result.map(|stream| Socket::new(stream, this.lease.take(), this.close)))
    }
}

#[cfg(test)]
mod tests;
