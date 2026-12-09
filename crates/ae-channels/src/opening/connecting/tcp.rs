use crate::options::TcpOptions;
use std::{io, net::SocketAddr};
use tokio::net::{TcpSocket, TcpStream, ToSocketAddrs, lookup_host};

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
) -> io::Result<TcpStream> {
    let mut last_error = None;
    for address in lookup_host(address).await? {
        if !options.binding.accepts(address) {
            continue;
        }
        match async { socket(address, options)?.connect(address).await }.await {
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

#[cfg(test)]
mod tests;
