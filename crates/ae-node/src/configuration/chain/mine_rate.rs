use crate::configuration::{
    application_input::Term,
    resolution::{Context, Error, Resolved},
};
use ae_consensus::target::{MineRate, RateBinding, TargetError};
use num_bigint::BigInt;
use serde_json::{Value as Json, json};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Json(Json),
    Native(Term),
}
impl Value {
    pub fn integer(&self) -> Option<BigInt> {
        match self {
            Self::Json(value) => value.as_number().and_then(|n| n.as_str().parse().ok()),
            Self::Native(Term::Integer(value)) => Some(value.clone()),
            Self::Native(_) => None,
        }
    }
    // Metadata's numeric/binary domain is separate from raw term retention.
    // Schema-invalid atoms/containers are errors, never strings or sentinels.
    pub fn json(&self) -> Result<Json, Error> {
        match self {
            Self::Json(value) => Ok(value.clone()),
            Self::Native(Term::Integer(value)) => value
                .to_string()
                .parse::<serde_json::Number>()
                .map(Json::Number)
                .map_err(|_| Error::Encoding),
            Self::Native(Term::Float(bits)) => serde_json::Number::from_f64(f64::from_bits(*bits))
                .map(Json::Number)
                .ok_or(Error::Encoding),
            Self::Native(Term::Bits { bytes, length }) if length.is_multiple_of(8) => {
                String::from_utf8(bytes.clone())
                    .map(Json::String)
                    .map_err(|_| Error::Encoding)
            }
            Self::Native(_) => Err(Error::Field("expected_mine_rate_metadata")),
        }
    }
    pub(crate) fn numeric(&self) -> Result<Json, Error> {
        let value = self.json()?;
        value
            .is_number()
            .then_some(value)
            .ok_or(Error::Field("expected_mine_rate_numeric"))
    }
}

#[derive(Clone)]
pub struct Input(Source);
#[derive(Clone)]
enum Source {
    Legacy(Result<Json, Error>),
    Captured(Arc<Context>),
}
impl std::fmt::Debug for Input {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MineRateInput").finish_non_exhaustive()
    }
}
impl PartialEq for Input {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Source::Legacy(a), Source::Legacy(b)) => a == b,
            (Source::Captured(a), Source::Captured(b)) => {
                Arc::ptr_eq(a, b)
                    || (a
                        .operator_environment()
                        .and_then(|e| e.get("aecore", "expected_mine_rate"))
                        == b.operator_environment()
                            .and_then(|e| e.get("aecore", "expected_mine_rate"))
                        && a.mine_rate_value() == b.mine_rate_value())
            }
            _ => false,
        }
    }
}
impl Eq for Input {}
impl Input {
    pub(crate) fn select(resolved: &Resolved<'_>) -> Self {
        match resolved.get(&["mining", "expected_mine_rate"]) {
            Ok(Some(value)) => return Self(Source::Legacy(Ok(value.clone()))),
            Err(error) => return Self(Source::Legacy(Err(error))),
            Ok(None) => (),
        }
        if resolved
            .raw_application("aecore", "expected_mine_rate")
            .is_none()
            && let Some(context) = resolved.captured_mine_rate_context()
        {
            return Self(Source::Captured(context));
        }
        Self(Source::Legacy(resolved.user_or_application(
            &["mining", "expected_mine_rate"],
            "aecore",
            "expected_mine_rate",
            &json!(180_000),
        )))
    }
    pub fn read(&self) -> Result<Value, Error> {
        match &self.0 {
            Source::Legacy(value) => value.clone().map(Value::Json),
            Source::Captured(context) => Ok(context
                .mine_rate_value()?
                .map_or_else(|| Value::Json(json!(180_000)), Value::Native)),
        }
    }
    pub(crate) fn legacy(&self) -> Result<&Json, Error> {
        match &self.0 {
            Source::Legacy(value) => value.as_ref().map_err(Clone::clone),
            Source::Captured(_) => Err(Error::Setup(
                "mine-rate input requires coherent context replacement",
            )),
        }
    }
    pub(crate) fn retarget(&self) -> MineRate {
        if let Source::Legacy(Ok(value)) = &self.0 {
            return value
                .as_number()
                .and_then(|n| n.as_str().parse().ok())
                .map_or(MineRate::NonInteger, MineRate::Integer);
        }
        let input = self.clone();
        MineRate::Deferred(RateBinding::new(Arc::new(move || {
            input
                .read()
                .map(|v| v.integer())
                .map_err(|_| TargetError::RateRead)
        })))
    }
}
