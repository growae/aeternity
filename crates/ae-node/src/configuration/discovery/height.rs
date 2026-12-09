use super::*;
use crate::configuration::application_input::Term;
use ae_chain::gossip::height::{Numeric, ReadError, Source};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) enum Policy {
    Legacy(u64),
    Captured(Arc<resolution::Context>),
}
impl PartialEq for Policy {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Legacy(a), Self::Legacy(b)) => a == b,
            (Self::Captured(a), Self::Captured(b)) => {
                Arc::ptr_eq(a, b)
                    || (a
                        .operator_environment()
                        .and_then(|e| e.get("aecore", "gossip_allowed_height_from_top"))
                        == b.operator_environment()
                            .and_then(|e| e.get("aecore", "gossip_allowed_height_from_top"))
                        && a.gossip_height_value() == b.gossip_height_value())
            }
            _ => false,
        }
    }
}
impl Eq for Policy {}
impl Policy {
    pub(crate) fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        // User/embedding errors retain their eager domain and precedence.
        if r.get(&["sync", "gossip_allowed_height_from_top"])?
            .is_none()
            && r.raw_application("aecore", "gossip_allowed_height_from_top")
                .is_none()
            && let Some(context) = r.captured_gossip_height_context()
        {
            return Ok(Self::Captured(context));
        }
        let n = integer(
            &r.user_or_application(
                &["sync", "gossip_allowed_height_from_top"],
                "aecore",
                "gossip_allowed_height_from_top",
                &json!(5),
            )?,
            "gossip_allowed_height_from_top",
        )?;
        Ok(Self::Legacy(n))
    }
    pub(crate) fn legacy(&self) -> Option<u64> {
        match self {
            Self::Legacy(n) => Some(*n),
            Self::Captured(_) => None,
        }
    }
    pub(crate) fn finite(&self) -> Result<u64, Error> {
        match self {
            Self::Legacy(n) => Ok(*n),
            Self::Captured(context) => {
                let Term::Integer(value) = context.gossip_height_value()? else {
                    return Err(Error::Field("gossip_allowed_height_from_top"));
                };
                value
                    .to_string()
                    .parse()
                    .map_err(|_| Error::Range("gossip_allowed_height_from_top"))
            }
        }
    }
}
impl Source for Policy {
    fn read(&self) -> Result<Numeric, ReadError> {
        match self {
            Self::Legacy(n) => Ok(Numeric::from(*n)),
            Self::Captured(context) => {
                match context
                    .gossip_height_value()
                    .map_err(|e| ReadError::Expansion(format!("{e:?}")))?
                {
                    Term::Integer(value) => Ok(Numeric::integer(value)),
                    Term::Float(bits) => Numeric::float(f64::from_bits(bits)),
                    _ => Err(ReadError::Arithmetic),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
