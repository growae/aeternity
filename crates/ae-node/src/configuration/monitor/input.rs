use super::{Error, Resolved, parse_integer};
use crate::configuration::{
    application_input::Term,
    resolution::{Context, Strategy},
};
use ae_codec::api::{self, ApiType};
use ae_types::Unsigned;
use serde_json::{Value, json};
use std::{fmt, sync::Arc};

#[derive(Clone, Copy)]
pub(super) enum Field {
    Public,
    Private,
    Active,
    Autostart,
    Amount,
    Fee,
    Ttl,
    Interval,
}
impl Field {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::Public => "publisher_pubkey",
            Self::Private => "publisher_privkey",
            Self::Active => "active",
            Self::Autostart => "publisher_autostart",
            Self::Amount => "publisher_spend_amount",
            Self::Fee => "publisher_fee",
            Self::Ttl => "publisher_spend_ttl",
            Self::Interval => "publisher_interval",
        }
    }
    fn path(self) -> &'static [&'static str] {
        match self {
            Self::Public => &["monitoring", "publisher", "pubkey"],
            Self::Private => &["monitoring", "publisher", "privkey"],
            Self::Active => &["monitoring", "active"],
            Self::Autostart => &["monitoring", "publisher", "autostart"],
            Self::Amount => &["monitoring", "publisher", "amount"],
            Self::Fee => &["monitoring", "publisher", "fee"],
            Self::Ttl => &["monitoring", "publisher", "ttl"],
            Self::Interval => &["monitoring", "publisher", "interval"],
        }
    }
    fn default(self) -> Value {
        match self {
            Self::Public | Self::Private => json!(""),
            Self::Active | Self::Autostart => json!(false),
            Self::Amount => json!(20_000),
            Self::Fee => json!(0),
            Self::Ttl => json!(10),
            Self::Interval => json!(10_000),
        }
    }
}

#[derive(Clone)]
pub(super) enum Input {
    Legacy(Result<Value, Error>),
    Captured {
        key: &'static str,
        context: Arc<Context>,
    },
}
impl fmt::Debug for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Legacy(_) => "LegacyInput { .. }",
            Self::Captured { .. } => "CapturedInput { .. }",
        })
    }
}
impl PartialEq for Input {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Legacy(a), Self::Legacy(b)) => a == b,
            (
                Self::Captured {
                    key: a_key,
                    context: a,
                },
                Self::Captured {
                    key: b_key,
                    context: b,
                },
            ) => {
                a_key == b_key
                    && (Arc::ptr_eq(a, b)
                        || (a.operator_environment().and_then(|e| e.get("aemon", a_key))
                            == b.operator_environment().and_then(|e| e.get("aemon", b_key))
                            && a.monitoring_value(a_key) == b.monitoring_value(b_key)))
            }
            _ => false,
        }
    }
}
impl Eq for Input {}
impl Input {
    pub(super) fn select(resolved: &Resolved<'_>, field: Field) -> Self {
        let path = field.path();
        match resolved.get(path) {
            Ok(Some(value)) => return Self::Legacy(Ok(value.clone())),
            Err(error) => return Self::Legacy(Err(error)),
            Ok(None) => {}
        }
        if resolved.raw_application("aemon", field.key()).is_none()
            && let Some(context) = resolved.captured_monitoring(field.key())
        {
            return Self::Captured {
                key: field.key(),
                context,
            };
        }
        let fallback = field.default();
        Self::Legacy(
            resolved
                .find(
                    path,
                    &[
                        Strategy::Application {
                            app: "aemon",
                            key: field.key(),
                        },
                        Strategy::Value(&fallback),
                    ],
                )
                .and_then(|value| value.ok_or(Error::Field("monitoring"))),
        )
    }
    pub(super) fn captured(&self) -> bool {
        matches!(self, Self::Captured { .. })
    }
    pub(super) fn legacy(&self) -> Result<&Value, Error> {
        match self {
            Self::Legacy(value) => value.as_ref().map_err(Clone::clone),
            Self::Captured { .. } => Err(Error::Setup(
                "monitoring input requires coherent context replacement",
            )),
        }
    }
    // Native getters return expanded terms unchanged. Type/range conversion is
    // deliberately separate and happens only at the selected consumer below.
    fn term(&self) -> Result<Term, Error> {
        match self {
            Self::Captured { key, context } => context.monitoring_value(key),
            Self::Legacy(_) => Err(Error::Field("monitoring_captured_input")),
        }
    }
    pub(super) fn boolean(&self, field: &'static str) -> Result<bool, Error> {
        if self.captured() {
            match self.term()?.atom() {
                Some("true") => Ok(true),
                Some("false") => Ok(false),
                _ => Err(Error::Field(field)),
            }
        } else {
            self.legacy()?.as_bool().ok_or(Error::Field(field))
        }
    }
    pub(super) fn integer(&self) -> Result<Unsigned, Error> {
        if !self.captured() {
            return parse_integer(self.legacy()?);
        }
        let Term::Integer(value) = self.term()? else {
            return Err(Error::Field("monitoring_publisher_integer"));
        };
        let value = value
            .to_biguint()
            .ok_or(Error::Field("monitoring_publisher_integer"))?;
        Unsigned::from_field_bytes(&value.to_bytes_be())
            .map_err(|_| Error::Field("monitoring_publisher_integer"))
    }
    pub(super) fn key(&self, kind: ApiType, field: &'static str) -> Result<Vec<u8>, Error> {
        if self.captured() {
            let term = self.term()?;
            let encoded = term.binary().ok_or(Error::Field(field))?;
            if encoded.is_empty() {
                return Ok(Vec::new());
            }
            // Native raw_key ignores the decoded tag; decode still checks its
            // checksum and prefix-specific width. The service checks size/pair.
            let encoded = std::str::from_utf8(encoded).map_err(|_| Error::Field(field))?;
            api::decode(encoded)
                .map(|(_, bytes)| bytes)
                .map_err(|_| Error::Field(field))
        } else {
            let encoded = self.legacy()?.as_str().ok_or(Error::Field(field))?;
            if encoded.is_empty() {
                return Ok(Vec::new());
            }
            api::decode_as(kind, encoded).map_err(|_| Error::Field(field))
        }
    }
}

#[cfg(test)]
mod tests;
