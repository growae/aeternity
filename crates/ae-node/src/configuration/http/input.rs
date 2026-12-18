// Typed application getters for ordinary HTTP configuration. Native terms are
// retained until a consumer chooses its domain; the JSON embedding API is kept.
use crate::configuration::{
    application_input::Term,
    resolution::{Context, Error, Resolved, Strategy},
};
use num_bigint::BigInt;
use num_traits::FromPrimitive;
use serde_json::{Value, json};
use std::{fmt, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Field {
    Debug,
    GasLimit,
    Price,
    Utilization,
    Timeout,
    ReplayTimeout,
    Heap,
    Metering,
    CacheEnabled,
    CacheAge,
    CacheTime,
}
impl Field {
    pub(crate) fn path(self) -> &'static [&'static str] {
        match self {
            Self::Debug => &["http", "internal", "debug_endpoints"],
            Self::GasLimit => &["http", "external", "gas_limit"],
            Self::Price => &["http", "gas_price", "min_relay_gas_price"],
            Self::Utilization => &["http", "gas_price", "reporting_utilization_override"],
            Self::Timeout => &["http", "dry_run", "timeout_ms"],
            Self::ReplayTimeout => &["http", "dry_run", "replay_timeout_ms"],
            Self::Heap => &["http", "dry_run", "max_heap_words"],
            Self::Metering => &["http", "dry_run", "store_read_gas_metering"],
            Self::CacheEnabled => &["http", "cache", "enabled"],
            Self::CacheAge => &["http", "cache", "aged_blocks_time"],
            Self::CacheTime => &["http", "cache", "aged_blocks_cache_time"],
        }
    }
    pub(crate) fn application(self) -> &'static [&'static str] {
        &self.path()[1..]
    }
    fn fallback(self) -> Value {
        match self {
            Self::Debug | Self::CacheEnabled => json!(false),
            Self::GasLimit => json!(6_000_000),
            Self::Price => Value::Null,
            Self::Utilization => json!(0),
            Self::Timeout => json!(3000),
            Self::ReplayTimeout => json!(10000),
            Self::Heap => json!(256000000),
            Self::Metering => json!(true),
            Self::CacheAge | Self::CacheTime => json!(86400),
        }
    }
    fn schema(self) -> bool {
        matches!(self, Self::Debug | Self::GasLimit)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Selected {
    Legacy(Value),
    Native(Term),
}

#[derive(Clone)]
pub(crate) enum Input {
    Legacy(Result<Value, Error>),
    MineRate(crate::configuration::chain::mine_rate::Input),
    Captured {
        field: Field,
        fallback: Value,
        context: Arc<Context>,
    },
}
impl fmt::Debug for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Legacy(_) => "LegacyHttpInput { .. }",
            Self::MineRate(_) => "MineRateHttpInput { .. }",
            Self::Captured { .. } => "CapturedHttpInput { .. }",
        })
    }
}
impl PartialEq for Input {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Legacy(a), Self::Legacy(b)) => a == b,
            (Self::MineRate(a), Self::MineRate(b)) => a == b,
            (
                Self::Captured {
                    field: a,
                    fallback: af,
                    context: ac,
                },
                Self::Captured {
                    field: b,
                    fallback: bf,
                    context: bc,
                },
            ) => {
                a == b
                    && af == bf
                    && (Arc::ptr_eq(ac, bc)
                        || (ac
                            .operator_environment()
                            .and_then(|e| e.get("aehttp", a.application()[0]))
                            == bc
                                .operator_environment()
                                .and_then(|e| e.get("aehttp", b.application()[0]))
                            && ac.http_application_value(a.application())
                                == bc.http_application_value(b.application())))
            }
            _ => false,
        }
    }
}
impl Eq for Input {}
impl Input {
    pub(crate) fn select(resolved: &Resolved<'_>, field: Field) -> Self {
        Self::with_fallback(resolved, field, field.fallback())
    }
    pub(crate) fn with_fallback(resolved: &Resolved<'_>, field: Field, fallback: Value) -> Self {
        match resolved.get(field.path()) {
            Ok(Some(value)) => return Self::Legacy(Ok(value.clone())),
            Err(error) => return Self::Legacy(Err(error)),
            Ok(None) => (),
        }
        let application = field.application();
        // Presence of the explicit top-level key shadows the captured tree,
        // even when its property lookup does not find this particular leaf.
        if resolved.raw_application("aehttp", application[0]).is_none()
            && let Some(context) = resolved.captured_http_context(application[0])
        {
            let fallback = if field.schema() {
                match resolved.find(
                    field.path(),
                    &[Strategy::SchemaDefault, Strategy::Value(&fallback)],
                ) {
                    Ok(Some(value)) => value,
                    Ok(None) => return Self::Legacy(Err(Error::Lookup)),
                    Err(error) => return Self::Legacy(Err(error)),
                }
            } else {
                fallback
            };
            return Self::Captured {
                field,
                fallback,
                context,
            };
        }
        let mut strategies = vec![Strategy::ApplicationPath {
            app: "aehttp",
            path: application,
        }];
        if field.schema() {
            strategies.push(Strategy::SchemaDefault);
        }
        strategies.push(Strategy::Value(&fallback));
        Self::Legacy(
            resolved
                .find(field.path(), &strategies)
                .and_then(|v| v.ok_or(Error::Lookup)),
        )
    }
    pub(crate) fn selected(&self) -> Result<Selected, Error> {
        match self {
            Self::Legacy(value) => value.clone().map(Selected::Legacy),
            Self::MineRate(input) => input.read().map(|value| match value {
                crate::configuration::chain::mine_rate::Value::Json(value) => {
                    Selected::Legacy(value)
                }
                crate::configuration::chain::mine_rate::Value::Native(value) => {
                    Selected::Native(value)
                }
            }),
            Self::Captured {
                field,
                fallback,
                context,
            } => Ok(match context.http_application_value(field.application())? {
                Some(term) => Selected::Native(term),
                None => Selected::Legacy(fallback.clone()),
            }),
        }
    }
    #[cfg(test)]
    fn captured(&self) -> bool {
        matches!(self, Self::Captured { .. })
    }
    pub(crate) fn json(&self) -> Result<Value, Error> {
        match self.selected()? {
            Selected::Legacy(value) => Ok(value),
            Selected::Native(term) => native_json(&term),
        }
    }
    // Reflection must not convert a captured-only term into a user-map value.
    pub(crate) fn legacy(&self) -> Result<&Value, Error> {
        match self {
            Self::Legacy(value) => value.as_ref().map_err(Clone::clone),
            Self::MineRate(input) => input.legacy(),
            Self::Captured { .. } => Err(Error::Setup(
                "HTTP input requires coherent context replacement",
            )),
        }
    }
    pub(crate) fn boolean(&self, key: &'static str) -> Result<bool, Error> {
        match self.selected()? {
            Selected::Legacy(value) => value.as_bool().ok_or(Error::Field(key)),
            Selected::Native(term) => match term.atom() {
                Some("true") => Ok(true),
                Some("false") => Ok(false),
                _ => Err(Error::Field(key)),
            },
        }
    }
    pub(crate) fn integer(&self) -> Result<Option<BigInt>, Error> {
        Ok(match self.selected()? {
            Selected::Legacy(value) => value.as_number().and_then(|v| v.as_str().parse().ok()),
            Selected::Native(Term::Integer(value)) => Some(value),
            Selected::Native(_) => None,
        })
    }
    pub(crate) fn required_integer(&self, key: &'static str) -> Result<BigInt, Error> {
        self.integer()?.ok_or(Error::Field(key))
    }
    pub(crate) fn positive_integer(&self) -> Result<Option<BigInt>, Error> {
        Ok(self.integer()?.filter(|n| n > &BigInt::ZERO))
    }
    pub(crate) fn configured_timeout(&self) -> Result<super::super::dry_run::Timeout, Error> {
        use super::super::dry_run::Timeout;
        let value = match self.selected()? {
            Selected::Native(Term::Atom(atom)) if atom == "infinity" => {
                return Ok(Timeout::Unbounded);
            }
            Selected::Native(term) => native_json(&term)?,
            Selected::Legacy(value) => value,
        };
        Ok(
            if value
                .as_number()
                .and_then(|v| v.as_str().parse::<BigInt>().ok())
                == Some(BigInt::ZERO)
            {
                Timeout::Unbounded
            } else {
                Timeout::Milliseconds(value)
            },
        )
    }
    pub(crate) fn older_than(&self, seconds: &BigInt) -> Result<bool, Error> {
        let threshold = match self.selected()? {
            Selected::Legacy(Value::Number(number)) => match number.as_str().parse::<BigInt>() {
                Ok(integer) => return Ok(seconds > &integer),
                Err(_) => number.as_f64().ok_or(Error::Field("http_cache_integer"))?,
            },
            Selected::Native(Term::Integer(value)) => return Ok(seconds > &value),
            Selected::Native(Term::Float(bits)) => f64::from_bits(bits),
            // Numbers precede every other Erlang term in ordinary comparison.
            _ => return Ok(false),
        };
        // Diff is integral. Keep it exact even beyond floating-point precision.
        let floor =
            BigInt::from_f64(threshold.floor()).ok_or(Error::Field("http_cache_integer"))?;
        Ok(seconds > &floor)
    }
}
pub(crate) fn native_json(term: &Term) -> Result<Value, Error> {
    match term {
        Term::Integer(value) => value
            .to_string()
            .parse::<serde_json::Number>()
            .map(Value::Number)
            .map_err(|_| Error::Encoding),
        Term::Float(bits) => serde_json::Number::from_f64(f64::from_bits(*bits))
            .map(Value::Number)
            .ok_or(Error::Encoding),
        Term::Atom(atom) if atom == "true" => Ok(json!(true)),
        Term::Atom(atom) if atom == "false" => Ok(json!(false)),
        Term::Bits { bytes, length } if length.is_multiple_of(8) => {
            String::from_utf8(bytes.clone())
                .map(Value::String)
                .map_err(|_| Error::Encoding)
        }
        _ => Err(Error::Setup(
            "HTTP getter has no scalar JSON representation",
        )),
    }
}

#[cfg(test)]
mod tests;
