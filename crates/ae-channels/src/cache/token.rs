// aesc_fsm_id and aesc_state_cache secretbox format, aeternity fa2a6d7.
// Copyright (c) 2018-19, Aeternity Anstalt. ISC: repository LICENSE.
use crypto_secretbox::{
    XSalsa20Poly1305,
    aead::{AeadInPlace, KeyInit},
};
use rand::RngCore;
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Entropy,
    InvalidToken,
    Capacity,
}

#[derive(Clone)]
pub struct Token(Zeroizing<[u8; 32]>);
impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token([REDACTED])")
    }
}
impl Token {
    pub fn generate() -> Result<Self, Error> {
        let mut key = Zeroizing::new([0; 32]);
        rand::rngs::OsRng
            .try_fill_bytes(key.as_mut())
            .map_err(|_| Error::Entropy)?;
        Ok(Self(key))
    }
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }
    pub fn for_client(&self) -> String {
        ae_codec::api::encode(ae_codec::api::ApiType::Bytearray, self.0.as_ref())
    }
    pub fn from_client(encoded: &str) -> Result<Self, Error> {
        if encoded.len() > 64 {
            return Err(Error::InvalidToken);
        }
        let (kind, bytes) = ae_codec::api::decode(encoded).map_err(|_| Error::InvalidToken)?;
        let bytes = Zeroizing::new(bytes);
        if kind != ae_codec::api::ApiType::Bytearray {
            return Err(Error::InvalidToken);
        }
        Ok(Self::from_bytes(
            bytes
                .as_slice()
                .try_into()
                .map_err(|_| Error::InvalidToken)?,
        ))
    }
    pub fn matches(&self, other: &Self) -> bool {
        bool::from(self.0.as_ref().ct_eq(other.0.as_ref()))
    }
    pub(super) fn seal(&self, plaintext: &[u8]) -> Result<([u8; 24], Vec<u8>), Error> {
        let mut nonce = [0; 24];
        rand::rngs::OsRng
            .try_fill_bytes(&mut nonce)
            .map_err(|_| Error::Entropy)?;
        Ok((nonce, self.seal_with_nonce(plaintext, &nonce)?))
    }
    fn seal_with_nonce(&self, plaintext: &[u8], nonce: &[u8; 24]) -> Result<Vec<u8>, Error> {
        let cipher = XSalsa20Poly1305::new(self.0.as_ref().into());
        let mut bytes = Zeroizing::new(plaintext.to_vec());
        let tag = cipher
            .encrypt_in_place_detached(nonce.into(), &[], bytes.as_mut())
            .map_err(|_| Error::Capacity)?;
        let mut output =
            Vec::with_capacity(16usize.checked_add(bytes.len()).ok_or(Error::Capacity)?);
        output.extend_from_slice(&tag);
        output.extend_from_slice(&bytes);
        Ok(output)
    }
    pub(super) fn open(
        &self,
        ciphertext: &[u8],
        nonce: &[u8; 24],
    ) -> Result<Zeroizing<Vec<u8>>, Error> {
        let (tag, bytes) = ciphertext.split_at_checked(16).ok_or(Error::InvalidToken)?;
        let mut bytes = Zeroizing::new(bytes.to_vec());
        XSalsa20Poly1305::new(self.0.as_ref().into())
            .decrypt_in_place_detached(nonce.into(), &[], bytes.as_mut(), tag.into())
            .map_err(|_| Error::InvalidToken)?;
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "token_tests.rs"]
mod tests;
