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
    // Native adjust_ttl rejects negative integers before default_nonce.
    pub fn validate(&self, limits: funding::Limits) -> Result<(), funding::Error> {
        if let Self::Integer(n) = self {
            funding::raw::check(n, limits)?;
            if n.sign() == num_bigint::Sign::Minus {
                return Err(funding::Error::TtlFunctionClause);
            }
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
    pub fn constructor(&self, limits: funding::Limits) -> Result<Unsigned, funding::Error> {
        let value = match self {
            Self::Zero => 0.into(),
            Self::Integer(n) => {
                funding::raw::check(n, limits)?;
                funding::raw::unsigned(n, "ttl")?
            }
            Self::Undefined => {
                return Err(funding::Error::IllegalAtom {
                    field: "ttl",
                    value: "undefined",
                });
            }
        };
        limits.check(&value)?;
        Ok(value)
    }
}
#[derive(Debug, Clone, Default)]
pub struct RawOptions {
    pub pricing: funding::RawOptions,
    // Keep caller options separate from the owner's defaults: the native merge
    // restores explicit values after evaluating defaults, even undefined.
    pub ttl: Option<RawTtl>,
    pub default_ttl: RawTtl,
}
impl From<&Options> for RawOptions {
    fn from(value: &Options) -> Self {
        Self {
            pricing: (&value.pricing).into(),
            ttl: Some((&value.ttl).into()),
            default_ttl: RawTtl::Zero,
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
            && self.default_ttl.bounded()
    }
    pub fn defaults(
        &self,
        limits: funding::Limits,
    ) -> Result<super::ttl::Progress, funding::Error> {
        super::ttl::defaults(
            self.ttl.as_ref().unwrap_or(&self.default_ttl),
            self.ttl.as_ref(),
            limits,
        )
    }
    pub fn adjustment_defaults(
        &self,
        limits: funding::Limits,
    ) -> Result<super::ttl::Progress, funding::Error> {
        super::ttl::defaults(&self.default_ttl, self.ttl.as_ref(), limits)
    }
}

#[cfg(test)]
mod tests;
