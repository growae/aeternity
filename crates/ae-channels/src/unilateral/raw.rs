use super::*;
use num_bigint::BigInt;

#[derive(Debug, Clone, Default)]
pub enum RawTtl {
    #[default]
    Zero,
    Integer(BigInt),
    Undefined,
}
impl From<&Ttl> for RawTtl {
    fn from(value: &Ttl) -> Self {
        match value {
            Ttl::Zero => Self::Zero,
            Ttl::Absolute(n) => {
                Self::Integer(BigInt::from_bytes_be(num_bigint::Sign::Plus, n.as_bytes()))
            }
            Ttl::Undefined => Self::Undefined,
        }
    }
}
impl RawTtl {
    pub fn bounded(&self) -> bool {
        !matches!(self,Self::Integer(n) if n.bits() > 32768)
    }
    // adjust_ttl runs before default_nonce and before selecting the pinned block.
    pub fn validate(&self, limits: funding::Limits) -> Result<(), funding::Error> {
        if let Self::Integer(n) = self {
            funding::raw::check(n, limits)?;
            funding::raw::unsigned(n, "ttl")?;
        }
        Ok(())
    }
    pub fn resolve(
        &self,
        height: &Unsigned,
        limits: funding::Limits,
    ) -> Result<Unsigned, funding::Error> {
        self.validate(limits)?;
        Ok(match self {
            Self::Zero => 0.into(),
            Self::Integer(n) => funding::raw::unsigned(n, "ttl")?,
            Self::Undefined => height.add(&100.into()),
        })
    }
}
#[derive(Debug, Clone, Default)]
pub struct RawOptions {
    pub pricing: funding::RawOptions,
    // None lets the owning FSM supply its original TTL. Direct preparation,
    // which has no FSM defaults, uses native zero. Typed options stay explicit.
    pub ttl: Option<RawTtl>,
}
impl From<&Options> for RawOptions {
    fn from(value: &Options) -> Self {
        Self {
            pricing: (&value.pricing).into(),
            ttl: Some((&value.ttl).into()),
        }
    }
}
impl RawOptions {
    pub fn bounded(&self) -> bool {
        [
            self.pricing.nonce.as_ref(),
            self.pricing.fee.as_ref(),
            self.pricing.gas_price.as_ref(),
        ]
        .into_iter()
        .flatten()
        .all(|n| n.bits() <= 32768)
            && self.ttl.as_ref().is_none_or(RawTtl::bounded)
    }
    pub fn validate_ttl(&self, limits: funding::Limits) -> Result<(), funding::Error> {
        if let Some(ttl) = &self.ttl {
            ttl.validate(limits)?;
        }
        Ok(())
    }
    pub(crate) fn ttl(
        &self,
        height: &Unsigned,
        limits: funding::Limits,
    ) -> Result<Unsigned, funding::Error> {
        self.ttl
            .as_ref()
            .unwrap_or(&RawTtl::Zero)
            .resolve(height, limits)
    }
}

#[cfg(test)]
mod tests;
