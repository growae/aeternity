use super::cleanup;
use std::ops::{Deref, DerefMut};
use tokio::{net::TcpStream, sync::watch};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Linger {
    pub enabled: bool,
    pub value: i32,
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CloseOptions {
    pub effective: Linger,
    pub discard: bool,
}

// Field/drop order is part of socket custody: the asynchronous descriptor must
// close before its lease lets a worker close the last descriptor.
pub(crate) struct Socket {
    stream: Option<TcpStream>,
    lease: Option<cleanup::Lease>,
    pub close: CloseOptions,
}
impl Socket {
    pub fn new(stream: TcpStream, lease: Option<cleanup::Lease>, close: CloseOptions) -> Self {
        Self {
            stream: Some(stream),
            lease,
            close,
        }
    }
    pub fn plain(stream: TcpStream) -> Self {
        Self::new(stream, None, CloseOptions::default())
    }
    pub fn completion(&self) -> Option<watch::Receiver<bool>> {
        self.lease.as_ref().map(cleanup::Lease::completion)
    }
    pub fn managed(&self) -> bool {
        self.lease.is_some()
    }
    pub fn retain(&self, retained: Box<dyn Send>) {
        self.lease
            .as_ref()
            .expect("managed socket")
            .retain(retained);
    }
    #[cfg(all(test, not(unix)))]
    pub fn into_std(mut self) -> std::io::Result<std::net::TcpStream> {
        // Tests may inspect plain sockets. Managed descriptors must never
        // escape the lease that outlives their last asynchronous operation.
        assert!(self.lease.is_none());
        self.stream.take().expect("owned stream").into_std()
    }
    #[cfg(all(test, unix))]
    pub fn inspect_copy(&self) -> std::io::Result<tokio::net::TcpSocket> {
        use std::os::fd::AsFd;
        let copy: std::net::TcpStream = self.as_fd().try_clone_to_owned()?.into();
        Ok(tokio::net::TcpSocket::from_std_stream(copy))
    }
}
impl Deref for Socket {
    type Target = TcpStream;
    fn deref(&self) -> &TcpStream {
        self.stream.as_ref().expect("owned stream")
    }
}
impl DerefMut for Socket {
    fn deref_mut(&mut self) -> &mut TcpStream {
        self.stream.as_mut().expect("owned stream")
    }
}
impl Drop for Socket {
    fn drop(&mut self) {
        drop(self.stream.take());
        drop(self.lease.take());
    }
}

#[cfg(unix)]
pub(crate) fn apply(socket: &tokio::net::TcpSocket, value: Linger) -> CloseOptions {
    use nix::sys::socket::{getsockopt, setsockopt, sockopt};
    // inet_drv uses native SO_LINGER (Darwin ticks), not SO_LINGER_SEC. Its
    // linger setter ignores OS failures; close reads back the effective value.
    let _ = setsockopt(
        socket,
        sockopt::Linger,
        &nix::libc::linger {
            l_onoff: i32::from(value.enabled),
            l_linger: value.value,
        },
    );
    let effective = getsockopt(socket, sockopt::Linger).map_or(Linger::default(), |value| Linger {
        enabled: value.l_onoff != 0,
        value: value.l_linger,
    });
    CloseOptions {
        effective,
        discard: value.enabled && value.value == 0,
    }
}

#[cfg(not(unix))]
pub(crate) fn apply(socket: &tokio::net::TcpSocket, value: Linger) -> CloseOptions {
    // Native non-Unix integer/option representation still requires a backend.
    // Connection setup rejects enabled values before reaching this fallback.
    let _ = socket.set_linger(None);
    let _ = value;
    CloseOptions::default()
}
