use super::socket::Socket;
use super::{Error as NoiseError, Handshake, MAX_PLAINTEXT, MAX_RECORD, Role, Transport};
use crate::codec::{self, Limits, Message};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, timeout, timeout_at},
};
use zeroize::Zeroizing;

#[derive(Debug)]
pub enum Error {
    Noise(NoiseError),
    Codec(codec::Error),
    Io(io::Error),
    Timeout,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Noise(e) => write!(f, "Noise: {e}"),
            Self::Codec(e) => write!(f, "channel message: {e:?}"),
            Self::Io(e) => write!(f, "I/O: {e}"),
            Self::Timeout => f.write_str("channel connection deadline elapsed"),
        }
    }
}
impl std::error::Error for Error {}
impl From<NoiseError> for Error {
    fn from(e: NoiseError) -> Self {
        Self::Noise(e)
    }
}
impl From<codec::Error> for Error {
    fn from(e: codec::Error) -> Self {
        Self::Codec(e)
    }
}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

pub struct Frame {
    bytes: Zeroizing<Vec<u8>>,
    limits: Limits,
}
impl Frame {
    pub(super) fn from_bytes(
        bytes: Zeroizing<Vec<u8>>,
        limits: Limits,
    ) -> Result<Self, codec::Error> {
        codec::decode(&bytes, limits)?;
        Ok(Self { bytes, limits })
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn message(&self) -> Result<Message<'_>, codec::Error> {
        codec::decode(&self.bytes, self.limits)
    }
}

struct Inner {
    socket: Socket,
    transport: Transport,
}
pub struct Connection {
    inner: Option<Inner>,
    limits: Limits,
    pub(super) watermarks: super::watermarks::Watermarks,
    pub(super) diagnostics: Option<std::sync::Arc<dyn crate::diagnostics::Output>>,
}
impl Connection {
    pub(crate) fn set_watermarks(&mut self, watermarks: super::watermarks::Watermarks) {
        self.watermarks = watermarks;
    }
    pub fn set_diagnostics(
        &mut self,
        output: Option<std::sync::Arc<dyn crate::diagnostics::Output>>,
    ) {
        self.diagnostics = output.map(|output| output.for_connection().unwrap_or(output));
    }
    pub(crate) fn into_parts(mut self) -> Result<(Socket, Transport, Limits), NoiseError> {
        let inner = self.inner.take().ok_or(NoiseError::Closed)?;
        Ok((inner.socket, inner.transport, self.limits))
    }
    pub async fn handshake(
        socket: TcpStream,
        role: Role,
        prologue: &[u8],
        limits: Limits,
        deadline: Instant,
    ) -> Result<Self, Error> {
        Self::handshake_with_receive_timeout(socket, role, prologue, limits, None, deadline).await
    }
    pub async fn handshake_with_receive_timeout(
        socket: TcpStream,
        role: Role,
        prologue: &[u8],
        limits: Limits,
        receive_timeout: Option<Duration>,
        deadline: Instant,
    ) -> Result<Self, Error> {
        Self::handshake_owned(
            Socket::plain(socket),
            role,
            prologue,
            limits,
            receive_timeout,
            deadline,
        )
        .await
    }
    pub(crate) async fn handshake_owned(
        socket: Socket,
        role: Role,
        prologue: &[u8],
        limits: Limits,
        receive_timeout: Option<Duration>,
        deadline: Instant,
    ) -> Result<Self, Error> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let mut limits = limits;
        limits.message_bytes = limits.message_bytes.min(MAX_PLAINTEXT);
        timeout_at(deadline, async move {
            let mut socket = socket;
            let mut handshake = Handshake::new(role, prologue)?;
            while !handshake.is_finished() {
                if handshake.is_my_turn() {
                    let record = handshake.write(&[])?;
                    write_record(&mut socket, &record).await?;
                } else {
                    let record =
                        read_record_with_timeout(&mut socket, MAX_RECORD, receive_timeout).await?;
                    // enoise accepts handshake payloads but its connection discards them.
                    drop(handshake.read(&record)?);
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            Ok(Self {
                inner: Some(Inner {
                    socket,
                    transport: handshake.finish()?,
                }),
                limits,
                watermarks: Default::default(),
                diagnostics: None,
            })
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
    pub fn is_closed(&self) -> bool {
        self.inner.is_none()
    }
    pub fn handshake_hash(&self) -> Option<&[u8; 64]> {
        self.inner.as_ref().map(|s| s.transport.handshake_hash())
    }
    pub fn close(&mut self) {
        self.inner = None;
    }
    pub async fn send(&mut self, message: &Message<'_>, deadline: Instant) -> Result<(), Error> {
        if self.inner.is_none() {
            return Err(NoiseError::Closed.into());
        }
        // Reject local capacity/format errors before consuming a nonce or touching the socket.
        let bytes = Zeroizing::new(message.encode(self.limits)?);
        if Instant::now() >= deadline {
            self.close();
            return Err(Error::Timeout);
        }
        crate::diagnostics::record(
            &self.diagnostics,
            crate::diagnostics::Direction::Outgoing,
            message,
        );
        // Taking ownership before awaiting makes cancellation close the socket and crypto state.
        let mut inner = self.inner.take().ok_or(NoiseError::Closed)?;
        let ciphertext = inner.transport.seal(&bytes)?;
        timeout_at(deadline, write_record(&mut inner.socket, &ciphertext))
            .await
            .map_err(|_| Error::Timeout)??;
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        self.inner = Some(inner);
        Ok(())
    }
    pub async fn receive(&mut self, deadline: Instant) -> Result<Frame, Error> {
        let mut inner = self.inner.take().ok_or(NoiseError::Closed)?;
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let record = timeout_at(
            deadline,
            read_record(&mut inner.socket, self.limits.message_bytes + 16),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let bytes = inner.transport.open(&record)?;
        let message = codec::decode(&bytes, self.limits)?;
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        crate::diagnostics::record(
            &self.diagnostics,
            crate::diagnostics::Direction::Incoming,
            &message,
        );
        self.inner = Some(inner);
        Ok(Frame {
            bytes,
            limits: self.limits,
        })
    }
}

async fn read_record(socket: &mut TcpStream, limit: usize) -> Result<Vec<u8>, Error> {
    read_record_with_timeout(socket, limit, None).await
}
async fn read_record_with_timeout(
    socket: &mut TcpStream,
    limit: usize,
    receive_timeout: Option<Duration>,
) -> Result<Vec<u8>, Error> {
    let mut prefix = [0; 2];
    read_fully(socket, &mut prefix, receive_timeout).await?;
    let len = usize::from(u16::from_be_bytes(prefix));
    if len < 16 {
        return Err(NoiseError::InvalidRecord.into());
    }
    if len > limit {
        return Err(NoiseError::ResourceLimit.into());
    }
    let mut out = vec![0; len];
    read_fully(socket, &mut out, receive_timeout).await?;
    Ok(out)
}
async fn read_fully(
    socket: &mut TcpStream,
    mut remaining: &mut [u8],
    receive_timeout: Option<Duration>,
) -> Result<(), Error> {
    while !remaining.is_empty() {
        // Reset after every received chunk, as enoise:gen_tcp_rcv_msg does.
        // Keeping this inside the caller's deadline also bounds infinity.
        let read = socket.read(remaining);
        let received = match receive_timeout {
            Some(wait) => timeout(wait, read).await.map_err(|_| Error::Timeout)??,
            None => read.await?,
        };
        if received == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        remaining = &mut remaining[received..];
    }
    Ok(())
}
async fn write_record(socket: &mut TcpStream, record: &[u8]) -> Result<(), Error> {
    if !(16..=MAX_RECORD).contains(&record.len()) {
        return Err(NoiseError::InvalidRecord.into());
    }
    let prefix = (record.len() as u16).to_be_bytes();
    let mut parts = [io::IoSlice::new(&prefix), io::IoSlice::new(record)];
    let mut remaining = &mut parts[..];
    // enoise submits the length and body together. Keeping them in one write
    // also avoids a separate tiny write when the caller has Nagle enabled.
    while !remaining.is_empty() {
        let written = socket.write_vectored(remaining).await?;
        if written == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero).into());
        }
        io::IoSlice::advance_slices(&mut remaining, written);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
