use super::*;

// Startup values remain signed until native transaction construction/pricing.
// These are operational inputs, not a way to encode negative canonical fields.
#[derive(Debug, Clone, Default)]
pub struct RawOptions {
    pub nonce: Option<BigInt>,
    pub fee: Option<BigInt>,
    pub gas_price: Option<BigInt>,
}
impl From<&Options> for RawOptions {
    fn from(value: &Options) -> Self {
        Self {
            nonce: value.nonce.as_ref().map(number),
            fee: value.fee.as_ref().map(number),
            gas_price: value.gas_price.as_ref().map(number),
        }
    }
}
pub(crate) fn check(value: &BigInt, limits: Limits) -> Result<(), Error> {
    if value.bits().div_ceil(8) > limits.integer_bytes as u64 {
        Err(Error::Capacity)
    } else {
        Ok(())
    }
}
pub(crate) fn unsigned(value: &BigInt, field: &'static str) -> Result<Unsigned, Error> {
    if value.sign() == Sign::Minus {
        return Err(Error::IllegalInteger {
            field,
            value: value.clone(),
        });
    }
    Ok(Unsigned::from_field_bytes(&value.to_bytes_be().1).expect("nonnegative canonical integer"))
}
#[cfg(test)]
mod tests;
