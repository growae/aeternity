use super::*;
use crate::configuration::application_input::Term;
use ae_sync::pool::interval::{ReadError, Selection, Source};
use std::sync::Arc;
#[derive(Clone, Debug)]
pub(crate) enum Policy {
    Legacy(u64),
    // The schema accepts signed integers. A user value outside the local
    // timer domain fails only when a successful Finish installs its timer.
    DeferredUser(serde_json::Number),
    Captured(Arc<resolution::Context>),
}
impl PartialEq for Policy {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Legacy(a), Self::Legacy(b)) => a == b,
            (Self::DeferredUser(a), Self::DeferredUser(b)) => a == b,
            (Self::Captured(a), Self::Captured(b)) => {
                Arc::ptr_eq(a, b)
                    || (a
                        .operator_environment()
                        .and_then(|e| e.get("aecore", "mempool_sync_interval"))
                        == b.operator_environment()
                            .and_then(|e| e.get("aecore", "mempool_sync_interval"))
                        && a.pool_interval_value() == b.pool_interval_value())
            }
            _ => false,
        }
    }
}
impl Eq for Policy {}
impl Policy {
    pub(crate) fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        let user = r.get(&["mempool", "sync_interval"])?;
        if user.is_none()
            && r.raw_application("aecore", "mempool_sync_interval")
                .is_none()
            && let Some(context) = r.captured_pool_interval_context()
        {
            return Ok(Self::Captured(context));
        }
        let value = r.user_or_application(
            &["mempool", "sync_interval"],
            "aecore",
            "mempool_sync_interval",
            &json!(1_800_000),
        )?;
        // Keep the legacy domain for representable durations. Explicit host
        // Context values retain eager validation.
        if let Some(n) = value.as_u64()
            && tokio::time::Instant::now()
                .checked_add(Duration::from_millis(n))
                .is_some()
        {
            return Ok(Self::Legacy(n));
        }
        if user.is_some()
            && let Value::Number(n) = value
            && !n.as_str().contains(['.', 'e', 'E'])
        {
            return Ok(Self::DeferredUser(n));
        }
        Err(Error::Range("mempool.sync_interval"))
    }
    pub(crate) fn legacy(&self) -> Option<u64> {
        if let Self::Legacy(n) = self {
            Some(*n)
        } else {
            None
        }
    }
    pub(crate) fn eager_ms(&self) -> Result<u64, Error> {
        match self {
            Self::Legacy(n) => Ok(*n),
            Self::DeferredUser(_) => Err(Error::Range("mempool.sync_interval")),
            Self::Captured(context) => {
                let Term::Integer(n) = context.pool_interval_value()? else {
                    return Err(Error::Field("mempool.sync_interval"));
                };
                let selected = Selection::captured(n).map_err(|e| match e {
                    ReadError::Value => Error::Field("mempool.sync_interval"),
                    _ => Error::Range("mempool.sync_interval"),
                })?;
                if tokio::time::Instant::now()
                    .checked_add(Duration::from_millis(selected.millis()))
                    .is_none()
                {
                    return Err(Error::Range("mempool.sync_interval"));
                }
                Ok(selected.millis())
            }
        }
    }
}
impl Source for Policy {
    fn read(&self) -> Result<Selection, ReadError> {
        match self {
            Self::Legacy(n) => Ok(Selection::legacy(*n)),
            Self::DeferredUser(n) if n.as_str().starts_with('-') => Err(ReadError::Value),
            Self::DeferredUser(_) => Err(ReadError::TimerRange),
            Self::Captured(context) => match context
                .pool_interval_value()
                .map_err(|_| ReadError::Expansion)?
            {
                Term::Integer(n) => Selection::captured(n),
                _ => Err(ReadError::Value),
            },
        }
    }
}

#[cfg(test)]
mod tests;
