// aec_governance gas rules, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::Protocol;
use ae_types::{TypeError, Unsigned};
use num_bigint::BigUint;

pub const TRANSACTION: u64 = 15_000;
pub const TRANSACTION_BYTE: u64 = 20;
pub const STORE_BYTE: u64 = 5;
pub const PAYING_FOR: u64 = TRANSACTION / 5;

// aec_governance_utils:state_gas/2: ceil(blocks * part / whole).
// The input type enforces nonnegative integers; a zero denominator is invalid.
pub fn state_gas(
    part: &Unsigned,
    whole: &Unsigned,
    blocks: &Unsigned,
) -> Result<Unsigned, TypeError> {
    if let Ok(whole) = whole.to_u64() {
        if whole == 0 {
            return Err(TypeError::DivisionByZero);
        }
        if let Ok(part) = part.to_u64() {
            return Ok(blocks
                .mul_u64(part)
                .add(&(whole - 1).into())
                .div_rem_u64(whole)?
                .0);
        }
    }
    let part = BigUint::from_bytes_be(part.as_bytes());
    let whole = BigUint::from_bytes_be(whole.as_bytes());
    let blocks = BigUint::from_bytes_be(blocks.as_bytes());
    let result = (blocks * part + &whole - 1u8) / whole;
    Ok(Unsigned::from_field_bytes(&result.to_bytes_be()).expect("canonical integer"))
}

pub fn channel_force_progress(protocol: Protocol) -> u64 {
    if protocol >= Protocol::Fortuna {
        30 * TRANSACTION
    } else {
        TRANSACTION
    }
}
