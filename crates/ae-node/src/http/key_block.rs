// aec_headers:deserialize_from_client and aehttp PostKeyBlock, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::construction::schema;
use ae_codec::{
    api::{self, ApiType},
    headers::HeaderMode,
};
use ae_protocol::ConsensusAlgorithm;
use num_bigint::BigInt;
use num_traits::ToPrimitive;
pub use schema::{Body, Error as SchemaError, Limits};
use serde_json::Value;

pub(super) mod service;
#[cfg(test)]
mod tests;
mod validation;
pub use validation::{Prevalidation, PrevalidationError};

pub struct Request {
    parsed: schema::Parsed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    Invalid,
}

// These are native record values, not an admitted canonical block. In
// particular OAS permits strings and UInt64 values above the machine-word maximum.
// Strings are not coerced to numbers by the native decoder.
// Admission must validate the original values before using serialized bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded {
    pub height: Value,
    pub nonce: Value,
    pub time: Value,
    pub version: Value,
    pub target: Value,
    pub previous_hash: [u8; 32],
    pub previous_key_hash: [u8; 32],
    pub state_hash: [u8; 32],
    pub miner: [u8; 32],
    pub beneficiary: [u8; 32],
    pub seal: Option<[u32; 42]>,
    pub info: Option<[u8; 4]>,
    pub hole: bool,
    pub end_of_epoch: bool,
}
impl Request {
    pub fn parse(
        body: Body<'_>,
        v3: bool,
        query: &str,
        limits: Limits,
    ) -> Result<Self, SchemaError> {
        schema::key_block_request(body, v3, query, limits).map(|parsed| Self { parsed })
    }
    pub fn input(&self) -> &Value {
        &self.parsed.input
    }
    pub fn height(&self) -> &Value {
        &self.parsed.input["height"]
    }
    // The caller selects the scheduled algorithm at this request's height and
    // the actual current consensus family. Protocol version is not a flag gate.
    pub fn decode(
        &self,
        mode: HeaderMode,
        algorithm: ConsensusAlgorithm,
    ) -> Result<Decoded, DecodeError> {
        let v = &self.parsed.input;
        let invalid = DecodeError::Invalid;
        let bytes = |field, kind| decode(&v[field], kind);
        let previous = text(&v["prev_hash"])?;
        bound(previous, false)?;
        let (_, previous) = api::decode_block_hash(previous).map_err(|_| invalid)?;
        let info = bytes("info", ApiType::ContractBytearray)?;
        let version = v["version"].clone();
        let info = match info.as_slice() {
            [] => None,
            b if b.len() == 4 && !version.as_u64().is_some_and(|n| n < 2) => {
                Some(b.try_into().expect("four bytes"))
            }
            _ => return Err(invalid),
        };
        let flags = match v.get("flags") {
            None => 1 << 31,
            Some(value) => u32::from_be_bytes(
                decode(value, ApiType::Bytearray)?
                    .try_into()
                    .map_err(|_| invalid)?,
            ),
        };
        let allowed = if mode == HeaderMode::Hyperchain {
            0xf000_0000
        } else {
            0xc000_0000
        };
        if flags & !allowed != 0 {
            return Err(invalid);
        }
        let target = v["target"].clone();
        if algorithm == ConsensusAlgorithm::OnDemand && target != serde_json::json!(1338) {
            return Err(invalid);
        }
        let proof = v.get("pow").and_then(Value::as_array).ok_or(invalid)?;
        let proof: Vec<u32> = proof
            .iter()
            .filter_map(|n| number(n).ok()?.to_u32())
            .collect();
        let proof: Option<[u32; 42]> = proof.try_into().ok();
        Ok(Decoded {
            height: v["height"].clone(),
            nonce: v.get("nonce").ok_or(invalid)?.clone(),
            time: v["time"].clone(),
            version,
            target,
            previous_hash: previous.try_into().map_err(|_| invalid)?,
            previous_key_hash: bytes("prev_key_hash", ApiType::KeyBlockHash)?
                .try_into()
                .map_err(|_| invalid)?,
            state_hash: bytes("state_hash", ApiType::BlockStateHash)?
                .try_into()
                .map_err(|_| invalid)?,
            miner: bytes("miner", ApiType::AccountPubkey)?
                .try_into()
                .map_err(|_| invalid)?,
            beneficiary: bytes("beneficiary", ApiType::AccountPubkey)?
                .try_into()
                .map_err(|_| invalid)?,
            seal: proof.filter(|p| p.iter().any(|n| *n != 0)),
            info,
            hole: flags & (1 << 29) != 0,
            end_of_epoch: flags & (1 << 28) != 0,
        })
    }
}
fn number(v: &Value) -> Result<BigInt, DecodeError> {
    v.as_number()
        .and_then(|n| n.as_str().parse().ok())
        .ok_or(DecodeError::Invalid)
}
fn text(v: &Value) -> Result<&str, DecodeError> {
    v.as_str().ok_or(DecodeError::Invalid)
}
fn bound(s: &str, base64: bool) -> Result<(), DecodeError> {
    // Only fixed-width values are decoded here. Account for the exact OTP
    // whitespace accepted by base64, without quadratic base58 work on extras.
    let length = if base64 {
        s.bytes()
            .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
            .count()
    } else {
        s.len()
    };
    if length > if base64 { 15 } else { 53 } {
        Err(DecodeError::Invalid)
    } else {
        Ok(())
    }
}
fn decode(value: &Value, kind: ApiType) -> Result<Vec<u8>, DecodeError> {
    let value = text(value)?;
    bound(value, kind.is_base64())?;
    api::decode_as(kind, value).map_err(|_| DecodeError::Invalid)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SerializationError;
impl Decoded {
    // Erlang bit syntax retains low bits when serializing wide integers. Keep
    // their original values above: serialization alone is never validation.
    pub fn serialize_native(&self) -> Result<Vec<u8>, SerializationError> {
        let mut out = Vec::with_capacity(368);
        let word = |n: &Value, bits: u32| -> Result<u64, SerializationError> {
            let n = number(n).map_err(|_| SerializationError)?;
            (n & ((BigInt::from(1) << bits) - 1u32))
                .to_u64()
                .ok_or(SerializationError)
        };
        out.extend((word(&self.version, 32)? as u32).to_be_bytes());
        let flags = (1u32 << 31)
            | (u32::from(self.info.is_some()) << 30)
            | (u32::from(self.hole) << 29)
            | (u32::from(self.end_of_epoch) << 28);
        out.extend(flags.to_be_bytes());
        out.extend(word(&self.height, 64)?.to_be_bytes());
        for bytes in [
            &self.previous_hash,
            &self.previous_key_hash,
            &self.state_hash,
            &self.miner,
            &self.beneficiary,
        ] {
            out.extend(bytes);
        }
        out.extend((word(&self.target, 32)? as u32).to_be_bytes());
        for n in self.seal.unwrap_or([0; 42]) {
            out.extend(n.to_be_bytes());
        }
        out.extend(word(&self.nonce, 64)?.to_be_bytes());
        out.extend(word(&self.time, 64)?.to_be_bytes());
        if let Some(info) = self.info {
            out.extend(info);
        }
        Ok(out)
    }
}
pub fn response(code: u16, body: Value, v3: bool, limits: Limits) -> Result<Value, SchemaError> {
    schema::key_block_response(code, body, v3, limits)
}
