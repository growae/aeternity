use super::*;
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct Query {
    pub(crate) n: i64,
    pub(crate) operations: Option<Vec<String>>,
    pub(crate) tags: Option<Vec<String>>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    Parameters,
    Invalid(&'static str),
    Capacity,
}
impl Default for Query {
    fn default() -> Self {
        Self {
            n: 10,
            operations: None,
            tags: None,
        }
    }
}
impl Query {
    pub fn new(
        n: i64,
        operations: Option<Vec<String>>,
        tags: Option<Vec<String>>,
    ) -> Result<Self, QueryError> {
        for filter in [&operations, &tags].into_iter().flatten() {
            if filter.len() > 64 || filter.iter().any(|s| s.len() > 64) {
                return Err(QueryError::Capacity);
            }
        }
        Ok(Self {
            n,
            operations,
            tags,
        })
    }
    pub fn from_params(params: &Value) -> Result<Self, QueryError> {
        let params = params.as_object().ok_or(QueryError::Parameters)?;
        let n = match params.get("n") {
            None => 10,
            Some(value) => {
                let text = match value {
                    // The frame decoder limits numeric tokens independently
                    // from strings. A decimal string may include leading zeros.
                    Value::String(s) => s.as_str(),
                    Value::Number(n) => {
                        let text = n.as_str();
                        if text.len() > ae_codec::jsx::Limits::default().number_bytes {
                            return Err(QueryError::Capacity);
                        }
                        text
                    }
                    _ => return Err(QueryError::Invalid("n")),
                };
                // Validate the full spelling even after the count overflows.
                let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
                if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(QueryError::Invalid("n"));
                }
                if text.starts_with('-') {
                    1
                } else {
                    digits.parse::<i64>().unwrap_or(i64::MAX)
                }
            }
        };
        let read =
            |key: &'static str, allowed: &[&str]| -> Result<Option<Vec<String>>, QueryError> {
                let Some(value) = params.get(key) else {
                    return Ok(None);
                };
                let values = value.as_array().ok_or(QueryError::Invalid(key))?;
                // aesc_fsm:match_filter uses membership. Check every element,
                // but retain at most one string per allowed atom.
                let mut selected: Vec<String> = Vec::new();
                for item in values {
                    let value = item.as_str().ok_or(QueryError::Invalid(key))?;
                    if !allowed.contains(&value) {
                        return Err(QueryError::Invalid(key));
                    }
                    if !selected.iter().any(|s| s == value) {
                        selected.push(value.to_owned());
                    }
                }
                Ok(Some(selected))
            };
        Self::new(
            n,
            read("type", &["rpt", "rcv", "snd", "req"])?,
            read(
                "tag",
                &[
                    "info",
                    "on_chain_tx",
                    "conflict",
                    "update",
                    "leave",
                    "error",
                    "debug",
                ],
            )?,
        )
    }
}

#[derive(Debug)]
pub struct Snapshot {
    entries: Vec<Logged>,
    _bytes: OwnedSemaphorePermit,
}
impl Snapshot {
    pub fn entries(&self) -> &[Logged] {
        &self.entries
    }
}
impl Session {
    pub fn history_snapshot(&self, query: &Query) -> Result<Snapshot, Error> {
        self.check_owner()?;
        let entries = self.history(query.n, query.operations.as_deref(), query.tags.as_deref());
        // Empty replies still retain a vector, permit and response envelope.
        let bytes = entries.iter().map(|e| e.bytes).sum::<usize>().max(256);
        let permit = self
            .history_bytes
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map_err(|_| Error::Capacity)?;
        Ok(Snapshot {
            entries: entries.into_iter().cloned().collect(),
            _bytes: permit,
        })
    }
}
