use super::{Error as NoiseError, Handshake, MAX_PLAINTEXT, MAX_RECORD, Role, Transport};
use crate::codec::{self, Limits, Message};
use std::io;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, timeout_at},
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
    socket: TcpStream,
    transport: Transport,
}
pub struct Connection {
    inner: Option<Inner>,
    limits: Limits,
}
impl Connection {
    pub(super) fn into_parts(mut self) -> Result<(TcpStream, Transport, Limits), NoiseError> {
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
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let mut limits = limits;
        limits.message_bytes = limits.message_bytes.min(MAX_PLAINTEXT);
        timeout_at(deadline, async move {
            let mut socket = socket;
            socket.set_nodelay(true)?;
            let mut handshake = Handshake::new(role, prologue)?;
            while !handshake.is_finished() {
                if handshake.is_my_turn() {
                    let record = handshake.write(&[])?;
                    write_record(&mut socket, &record).await?;
                } else {
                    let record = read_record(&mut socket, MAX_RECORD).await?;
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
        codec::decode(&bytes, self.limits)?;
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        self.inner = Some(inner);
        Ok(Frame {
            bytes,
            limits: self.limits,
        })
    }
}

async fn read_record(socket: &mut TcpStream, limit: usize) -> Result<Vec<u8>, Error> {
    let mut prefix = [0; 2];
    socket.read_exact(&mut prefix).await?;
    let len = usize::from(u16::from_be_bytes(prefix));
    if len < 16 {
        return Err(NoiseError::InvalidRecord.into());
    }
    if len > limit {
        return Err(NoiseError::ResourceLimit.into());
    }
    let mut out = vec![0; len];
    socket.read_exact(&mut out).await?;
    Ok(out)
}
async fn write_record(socket: &mut TcpStream, record: &[u8]) -> Result<(), Error> {
    if !(16..=MAX_RECORD).contains(&record.len()) {
        return Err(NoiseError::InvalidRecord.into());
    }
    socket
        .write_all(&(record.len() as u16).to_be_bytes())
        .await?;
    socket.write_all(record).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
