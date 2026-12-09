use super::*;
use crate::configuration::application_input::Term;
use ae_sync::quota::{ReadError, Selection, Source};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) enum Policy {
    Legacy(usize),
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
                        .and_then(|e| e.get("aecore", "sync_max_gossip"))
                        == b.operator_environment()
                            .and_then(|e| e.get("aecore", "sync_max_gossip"))
                        && a.gossip_quota_value() == b.gossip_quota_value())
            }
            _ => false,
        }
    }
}
impl Eq for Policy {}
impl Policy {
    pub(crate) fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        // User/embedding errors retain their eager domain and precedence.
        if r.get(&["sync", "max_gossip"])?.is_none()
            && r.raw_application("aecore", "sync_max_gossip").is_none()
            && let Some(context) = r.captured_gossip_quota_context()
        {
            return Ok(Self::Captured(context));
        }
        let n = size(
            &r.user_or_application(
                &["sync", "max_gossip"],
                "aecore",
                "sync_max_gossip",
                &json!(16),
            )?,
            "max_gossip",
        )?;
        if n > 65_536 {
            return Err(Error::Range("max_gossip"));
        }
        Ok(Self::Legacy(n))
    }
    pub(crate) fn legacy(&self) -> Option<usize> {
        match self {
            Self::Legacy(n) => Some(*n),
            Self::Captured(_) => None,
        }
    }
    pub(crate) fn finite(&self) -> Result<usize, Error> {
        match self {
            Self::Legacy(n) => Ok(*n),
            Self::Captured(context) => {
                let Term::Integer(value) = context.gossip_quota_value()? else {
                    return Err(Error::Field("max_gossip"));
                };
                if value <= 0.into() {
                    return Err(Error::Range("max_gossip"));
                }
                value
                    .to_string()
                    .parse()
                    .map_err(|_| Error::Range("max_gossip"))
            }
        }
    }
}
impl Source for Policy {
    fn read(&self) -> Result<Selection, ReadError> {
        match self {
            Self::Legacy(n) => Selection::legacy(*n),
            Self::Captured(context) => {
                match context
                    .gossip_quota_value()
                    .map_err(|_| ReadError::Expansion)?
                {
                    Term::Integer(value) => Selection::captured(value),
                    _ => Err(ReadError::Value),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
