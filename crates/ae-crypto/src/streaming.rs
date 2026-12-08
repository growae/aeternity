//! Incremental unkeyed BLAKE2b with the same 32-byte parameters as blake2b_256.
use ae_types::Hash256;
use blake2::{Blake2b, Digest, digest::consts::U32};

#[derive(Clone, Default)]
pub struct Blake2b256(Blake2b<U32>);

impl Blake2b256 {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }
    pub fn finalize(self) -> Hash256 {
        Hash256(self.0.finalize().into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incremental_blake2b256_retains_vectors_and_partitioned_updates() {
        for (input, expected) in [
            (
                &b""[..],
                "0e5751c026e543b2e8ab2eb06099daa1d1e5df47778f7787faab45cdf12fe3a8",
            ),
            (
                &b"abc"[..],
                "bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319",
            ),
        ] {
            let mut state = Blake2b256::new();
            for byte in input {
                state.update(&[*byte]);
                state.update(&[]);
            }
            assert_eq!(hex::encode(state.finalize().0), expected);
        }
        let input: Vec<u8> = (0..4097).map(|i| (i % 251) as u8).collect();
        for width in [1, 7, 127, 128, 129, 4096] {
            let mut state = Blake2b256::new();
            for part in input.chunks(width) {
                state.update(part);
            }
            assert_eq!(state.finalize(), crate::blake2b_256(&input));
        }
    }
}
