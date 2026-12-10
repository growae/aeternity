// enoise, pinned by aeternity fa2a6d7. Copyright (c) 2018,
// aeternity developers / Aeternity Anstalt. ISC notice: LICENSE.
use zeroize::Zeroizing;

pub mod cleanup;
pub mod connection;
mod resolver;
pub mod session;
pub(crate) mod socket;
pub(crate) mod watermarks;

pub const PROTOCOL: &str = "Noise_NN_25519_ChaChaPoly_BLAKE2b";
pub const MAX_RECORD: usize = u16::MAX as usize;
pub const MAX_PLAINTEXT: usize = MAX_RECORD - 16;
pub const MAX_PROLOGUE: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    ResourceLimit,
    InvalidRecord,
    WrongStep,
    Incomplete,
    Crypto,
    Closed,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Initiator,
    Responder,
}

pub struct Handshake {
    state: Option<snow::HandshakeState>,
    role: Role,
}
impl Handshake {
    fn builder(prologue: &[u8]) -> Result<snow::Builder<'_>, Error> {
        if prologue.len() > MAX_PROLOGUE {
            return Err(Error::ResourceLimit);
        }
        snow::Builder::with_resolver(
            PROTOCOL.parse().map_err(|_| Error::Configuration)?,
            Box::new(resolver::Resolver),
        )
        .prologue(prologue)
        .map_err(|_| Error::Configuration)
    }
    fn build(builder: snow::Builder<'_>, role: Role) -> Result<Self, Error> {
        let state = match role {
            Role::Initiator => builder.build_initiator(),
            Role::Responder => builder.build_responder(),
        }
        .map_err(|_| Error::Crypto)?;
        Ok(Self {
            state: Some(state),
            role,
        })
    }
    pub fn new(role: Role, prologue: &[u8]) -> Result<Self, Error> {
        Self::build(Self::builder(prologue)?, role)
    }
    pub fn is_finished(&self) -> bool {
        self.state
            .as_ref()
            .is_some_and(snow::HandshakeState::is_handshake_finished)
    }
    pub fn is_my_turn(&self) -> bool {
        !self.is_finished()
            && self
                .state
                .as_ref()
                .is_some_and(snow::HandshakeState::is_my_turn)
    }
    pub fn is_closed(&self) -> bool {
        self.state.is_none()
    }
    pub fn close(&mut self) {
        self.state = None;
    }
    pub fn write(&mut self, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let state = self.state.as_mut().ok_or(Error::Closed)?;
        if state.is_handshake_finished() || !state.is_my_turn() {
            return Err(Error::WrongStep);
        }
        let overhead = match self.role {
            Role::Initiator => 32,
            Role::Responder => 48,
        };
        if payload.len() > MAX_RECORD - overhead {
            return Err(Error::ResourceLimit);
        }
        // Snow reserves tag scratch space even for NN's unencrypted first payload.
        // The actual first record still has only its 32-byte ephemeral-key overhead.
        let mut out = vec![0; payload.len() + 48];
        match state.write_message(payload, &mut out) {
            Ok(n) => {
                out.truncate(n);
                Ok(out)
            }
            Err(_) => {
                self.close();
                Err(Error::Crypto)
            }
        }
    }
    pub fn read(&mut self, record: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
        let state = self.state.as_mut().ok_or(Error::Closed)?;
        if state.is_handshake_finished() || state.is_my_turn() {
            return Err(Error::WrongStep);
        }
        if !(32..=MAX_RECORD).contains(&record.len()) {
            self.close();
            return Err(Error::InvalidRecord);
        }
        let mut out = Zeroizing::new(vec![0; record.len()]);
        match state.read_message(record, &mut out) {
            Ok(n) => {
                out.truncate(n);
                Ok(out)
            }
            Err(_) => {
                self.close();
                Err(Error::Crypto)
            }
        }
    }
    pub fn finish(mut self) -> Result<Transport, Error> {
        let state = self.state.take().ok_or(Error::Closed)?;
        if !state.is_handshake_finished() {
            return Err(Error::Incomplete);
        }
        let hash = state
            .get_handshake_hash()
            .try_into()
            .map_err(|_| Error::Crypto)?;
        Ok(Transport {
            state: Some(state.into_transport_mode().map_err(|_| Error::Crypto)?),
            hash,
        })
    }
}

// NN has ephemeral keys only. The hash binds the transcript; it is not a peer identity.
pub struct Transport {
    state: Option<snow::TransportState>,
    hash: [u8; 64],
}
impl Transport {
    pub fn handshake_hash(&self) -> &[u8; 64] {
        &self.hash
    }
    pub fn is_closed(&self) -> bool {
        self.state.is_none()
    }
    pub fn close(&mut self) {
        self.state = None;
    }
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let state = self.state.as_mut().ok_or(Error::Closed)?;
        if plaintext.len() > MAX_PLAINTEXT {
            return Err(Error::ResourceLimit);
        }
        let mut out = vec![0; plaintext.len() + 16];
        match state.write_message(plaintext, &mut out) {
            Ok(n) => {
                out.truncate(n);
                Ok(out)
            }
            Err(_) => {
                self.close();
                Err(Error::Crypto)
            }
        }
    }
    pub fn open(&mut self, ciphertext: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
        let state = self.state.as_mut().ok_or(Error::Closed)?;
        if !(16..=MAX_RECORD).contains(&ciphertext.len()) {
            self.close();
            return Err(Error::InvalidRecord);
        }
        let mut out = Zeroizing::new(vec![0; ciphertext.len() - 16]);
        match state.read_message(ciphertext, &mut out) {
            Ok(n) => {
                out.truncate(n);
                Ok(out)
            }
            Err(_) => {
                self.close();
                Err(Error::Crypto)
            }
        }
    }
}

#[cfg(test)]
mod tests;
