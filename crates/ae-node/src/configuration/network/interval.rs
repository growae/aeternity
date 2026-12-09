use super::*;
use crate::configuration::application_input::Term;
use ae_sync::pool::interval::{ReadError, Selection, Source};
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
        if r.get(&["mempool", "sync_interval"])?.is_none()
            && r.raw_application("aecore", "mempool_sync_interval")
                .is_none()
            && let Some(context) = r.captured_pool_interval_context()
        {
            return Ok(Self::Captured(context));
        }
        let n = number(
            &r.user_or_application(
                &["mempool", "sync_interval"],
                "aecore",
                "mempool_sync_interval",
                &json!(1_800_000),
            )?,
            "mempool.sync_interval",
        )?;
        // Preserve eager Legacy representability even with a retained reader.
        // The captured portable ceiling never narrows this u64 path.
        if tokio::time::Instant::now()
            .checked_add(Duration::from_millis(n))
            .is_none()
        {
            return Err(Error::Range("mempool.sync_interval"));
        }
        Ok(Self::Legacy(n))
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
