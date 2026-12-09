use super::*;

#[cfg(test)]
pub(super) async fn read(socket: &TcpStream, mut bytes: &mut [u8]) -> Result<(), Error> {
    while !bytes.is_empty() {
        socket.readable().await?;
        match socket.try_read(bytes) {
            Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof)),
            Ok(n) => bytes = &mut bytes[n..],
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
pub(super) async fn write(socket: &TcpStream, mut bytes: &[u8]) -> Result<(), Error> {
    while !bytes.is_empty() {
        socket.writable().await?;
        match socket.try_write(bytes) {
            Ok(0) => return Err(Error::Io(io::ErrorKind::WriteZero)),
            Ok(n) => bytes = &bytes[n..],
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
async fn handshake_read(
    socket: &TcpStream,
    mut bytes: &mut [u8],
    timeout: Result<crate::connection_policy::Wait, crate::connection_policy::Error>,
) -> Result<(), Error> {
    let timeout = timeout.map_err(Error::Policy)?;
    // OTP receive-after (used by enoise) has a different domain from BIF timers.
    if let crate::connection_policy::Wait::Finite(duration) = timeout
        && duration.as_millis() > u128::from(u32::MAX)
    {
        return Err(Error::Policy(crate::connection_policy::Error::Value));
    }
    while !bytes.is_empty() {
        let read = async {
            loop {
                socket.readable().await?;
                match socket.try_read(bytes) {
                    Ok(0) => return Err(Error::Io(io::ErrorKind::UnexpectedEof)),
                    Ok(n) => return Ok(n),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
                    Err(e) => return Err(e.into()),
                }
            }
        };
        let count = match timeout {
            crate::connection_policy::Wait::Finite(duration) => {
                tokio::time::timeout(duration, read)
                    .await
                    .map_err(|_| Error::Timeout)??
            }
            crate::connection_policy::Wait::Infinity => read.await?,
        };
        bytes = &mut bytes[count..];
    }
    Ok(())
}
pub(super) async fn handshake(
    socket: &TcpStream,
    identity: &noise::Identity,
    network: &noise::Network,
    role: noise::Role,
    timeout: Result<crate::connection_policy::Wait, crate::connection_policy::Error>,
) -> Result<noise::Transport, Error> {
    let mut handshake = noise::Handshake::new(identity, network, role)?;
    while !handshake.is_finished() {
        if handshake.is_my_turn() {
            // The original socket send timeout is independent of HSTimeout.
            tokio::time::timeout(
                Duration::from_secs(1),
                write(socket, &noise::record::encode(&handshake.write()?)?),
            )
            .await
            .map_err(|_| Error::Timeout)??;
        } else {
            let mut prefix = [0; 2];
            handshake_read(socket, &mut prefix, timeout).await?;
            let size = usize::from(u16::from_be_bytes(prefix));
            if size < 16 {
                return Err(Error::Noise(noise::Error::InvalidRecord));
            }
            let mut record = vec![0; size];
            handshake_read(socket, &mut record, timeout).await?;
            handshake.read(&record)?;
        }
    }
    handshake.finish().map_err(Error::Noise)
}

pub(super) struct Outgoing {
    packet: Arc<[u8]>,
    next: usize,
    record: Vec<u8>,
    written: usize,
    pub deadline: Instant,
    pub answer: Option<queue::Answer>,
    _budget: Option<tokio::sync::OwnedSemaphorePermit>,
}
impl Outgoing {
    pub fn new(
        packet: Arc<[u8]>,
        deadline: Instant,
        answer: Option<queue::Answer>,
        budget: tokio::sync::OwnedSemaphorePermit,
    ) -> Self {
        Self {
            packet,
            next: 0,
            record: vec![],
            written: 0,
            deadline,
            answer,
            _budget: Some(budget),
        }
    }
    pub fn close(deadline: Instant) -> Result<Self, Error> {
        // One fixed-size control message has reserved capacity even when the
        // application has exhausted its outgoing byte credits.
        let packet = message::Message::new(
            message::Kind::Close,
            1,
            Default::default(),
            Default::default(),
        )
        .and_then(|message| message.encode_packet(Default::default()))
        .map_err(Error::Message)?;
        Ok(Self {
            packet: packet.into(),
            next: 0,
            record: vec![],
            written: 0,
            deadline,
            answer: None,
            _budget: None,
        })
    }
    pub fn prepare(&mut self, crypto: &mut noise::Transport) -> Result<(), Error> {
        if self.written != self.record.len() || self.next == self.packet.len() {
            return Ok(());
        }
        let plaintext = if self.packet.len() <= framing::MAX_PAYLOAD {
            self.next = self.packet.len();
            self.packet.to_vec()
        } else {
            let total = self.packet.len().div_ceil(framing::MAX_FRAGMENT);
            let number = self.next / framing::MAX_FRAGMENT + 1;
            let end = (self.next + framing::MAX_FRAGMENT).min(self.packet.len());
            let mut bytes = vec![0, 0];
            bytes.extend_from_slice(&(number as u16).to_be_bytes());
            bytes.extend_from_slice(&(total as u16).to_be_bytes());
            bytes.extend_from_slice(&self.packet[self.next..end]);
            self.next = end;
            bytes
        };
        self.record = noise::record::encode(&crypto.seal(&plaintext)?)?;
        self.written = 0;
        Ok(())
    }
    pub fn write(&mut self, socket: &TcpStream) -> Result<bool, Error> {
        match socket.try_write(&self.record[self.written..]) {
            Ok(0) => return Err(Error::Io(io::ErrorKind::WriteZero)),
            Ok(n) => self.written += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
            Err(e) => return Err(e.into()),
        }
        Ok(self.written == self.record.len() && self.next == self.packet.len())
    }
}
