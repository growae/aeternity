use super::{Limits, Options, Persisted};
use ae_codec::rlp::{self, DecodeLimits, Rlp};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Malformed,
}
impl Persisted {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        if self.ciphertext.len() < 16
            || self.ciphertext.len()
                > limits
                    .state
                    .max_input_bytes
                    .checked_add(16)
                    .ok_or(Error::Capacity)?
            || limits.options(&self.options).is_none()
        {
            return Err(Error::Capacity);
        }
        Ok(())
    }
    // Versioned operational storage envelope, not a canonical-chain object or
    // Mnesia record. The encrypted payload retains native secretbox/state bytes.
    pub fn encode(&self, limits: Limits) -> Result<Vec<u8>, Error> {
        self.validate(limits)?;
        let opts = self
            .options
            .iter()
            .map(|(k, v)| Rlp::List(vec![Rlp::Bytes(k.as_bytes()), Rlp::Bytes(v)]))
            .collect();
        let bytes = rlp::encode(&Rlp::List(vec![
            Rlp::Bytes(&[1]),
            Rlp::Bytes(&self.nonce),
            Rlp::Bytes(&self.ciphertext),
            Rlp::List(opts),
        ]));
        if bytes.len() > limits.record_bytes().ok_or(Error::Capacity)? {
            return Err(Error::Capacity);
        }
        Ok(bytes)
    }
    pub fn decode(bytes: &[u8], limits: Limits) -> Result<Self, Error> {
        let rlp = rlp::decode_with_limits(
            bytes,
            DecodeLimits {
                max_input_bytes: limits.record_bytes().ok_or(Error::Capacity)?,
                max_depth: 3,
                max_items: limits
                    .option_entries
                    .checked_mul(3)
                    .and_then(|n| n.checked_add(5))
                    .ok_or(Error::Capacity)?,
            },
        )
        .map_err(|error| match error {
            rlp::DecodeError::ResourceLimit => Error::Capacity,
            _ => Error::Malformed,
        })?;
        let Rlp::List(fields) = rlp else {
            return Err(Error::Malformed);
        };
        let [
            Rlp::Bytes([1]),
            Rlp::Bytes(nonce),
            Rlp::Bytes(ciphertext),
            Rlp::List(options),
        ] = fields.as_slice()
        else {
            return Err(Error::Malformed);
        };
        if ciphertext.len() < 16
            || ciphertext.len()
                > limits
                    .state
                    .max_input_bytes
                    .checked_add(16)
                    .ok_or(Error::Capacity)?
        {
            return Err(Error::Capacity);
        }
        let mut decoded = Options::new();
        let mut previous: Option<&str> = None;
        let mut budget = 0usize;
        for row in options {
            let Rlp::List(pair) = row else {
                return Err(Error::Malformed);
            };
            let [Rlp::Bytes(k), Rlp::Bytes(v)] = pair.as_slice() else {
                return Err(Error::Malformed);
            };
            let k = std::str::from_utf8(k).map_err(|_| Error::Malformed)?;
            if previous.is_some_and(|p| p >= k) {
                return Err(Error::Malformed);
            }
            previous = Some(k);
            budget = budget
                .checked_add(k.len())
                .and_then(|n| n.checked_add(v.len()))
                .and_then(|n| n.checked_add(32))
                .ok_or(Error::Capacity)?;
            if budget > limits.option_bytes {
                return Err(Error::Capacity);
            }
            decoded.insert(k.to_owned(), v.to_vec());
        }
        let value = Self {
            nonce: (*nonce).try_into().map_err(|_| Error::Malformed)?,
            ciphertext: ciphertext.to_vec(),
            options: decoded,
        };
        value.validate(limits)?;
        Ok(value)
    }
}
