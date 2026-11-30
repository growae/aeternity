use super::*;
const PATCH_BYTES: usize = 1 << 20;

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Operation {
    Status,
    Update {
        json: String,
        notify: bool,
        revision: Option<u64>,
    },
}
impl std::fmt::Debug for Operation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Status => f.write_str("ConfigurationStatus"),
            Self::Update {
                notify, revision, ..
            } => f
                .debug_struct("ConfigurationUpdate")
                .field("notify", notify)
                .field("revision", revision)
                .finish_non_exhaustive(),
        }
    }
}
impl Operation {
    #[cfg(unix)]
    pub fn mutates(&self) -> bool {
        matches!(self, Self::Update { .. })
    }
}
fn number(value: &str) -> io::Result<u64> {
    if value.is_empty() || value.len() > 20 || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid configuration command number"));
    }
    value
        .parse()
        .map_err(|_| invalid("configuration command number out of range"))
}
pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 9 || arguments.iter().map(String::len).sum::<usize>() > PATCH_BYTES + 512 {
        return Err(invalid("configuration command limit reached"));
    }
    let update = match arguments.get(1).map(String::as_str) {
        Some("status") => false,
        Some("update") => true,
        _ => return Err(invalid("invalid configuration command")),
    };
    let start = if update { 3 } else { 2 };
    let json = if update {
        let json = arguments
            .get(2)
            .filter(|v| !v.is_empty() && v.len() <= PATCH_BYTES)
            .ok_or_else(|| invalid("configuration update requires JSON"))?;
        Some(json.clone())
    } else {
        None
    };
    let (mut notify, mut revision, mut timeout) = (None, None, None);
    let mut options = arguments[start..].iter();
    while let Some(option) = options.next() {
        let value = options
            .next()
            .ok_or_else(|| invalid("missing configuration option value"))?;
        match option.as_str() {
            "--notify" if update && notify.is_none() => {
                notify = Some(match value.as_str() {
                    "true" => true,
                    "false" => false,
                    _ => return Err(invalid("invalid configuration notification option")),
                })
            }
            "--revision" if update && revision.is_none() => revision = Some(number(value)?),
            "-t" if timeout.is_none() => {
                let value = number(value)?;
                if value > 60_000 {
                    return Err(invalid("configuration timeout out of range"));
                }
                timeout = Some(value);
            }
            _ => return Err(invalid("invalid or duplicate configuration option")),
        }
    }
    Ok(Request {
        operation: super::Operation::Configuration(match json {
            Some(json) => Operation::Update {
                json,
                notify: notify.unwrap_or(true),
                revision,
            },
            None => Operation::Status,
        }),
        timeout: Duration::from_millis(timeout.unwrap_or(10_000)),
        arguments,
    })
}

#[cfg(unix)]
pub(super) fn submit(
    client: Option<&crate::configuration::updates::Client>,
    operation: Operation,
    accepting: impl FnOnce() -> bool,
) -> Result<Pending, Response> {
    use crate::configuration::{Configuration, Format, updates::CacheError};
    let client = client.ok_or_else(|| Response::error("Configuration cache unavailable"))?;
    let failure = |error| {
        Response::error(match error {
            CacheError::Conflict
            | CacheError::Publication(crate::configuration::updates::PublishError::Source(
                ae_sync::resilience::Error::Conflict,
            )) => "Configuration changed before update; nothing was stored",
            CacheError::Revision => "Configuration revision exhausted",
            CacheError::Busy => "Configuration transition in progress; nothing was stored",
            CacheError::Configuration(_) => "Configuration update rejected by validation or limits",
            CacheError::Publication(_) => {
                "Configuration update rejected by runtime policy or source"
            }
            _ => "Configuration cache unavailable",
        })
    };
    let value = match operation {
        Operation::Status => {
            if !accepting() {
                return Err(Response::error("Configuration cache unavailable"));
            }
            let snapshot = client.snapshot().map_err(failure)?;
            serde_json::json!({"revision":snapshot.revision,"source_revision":snapshot.source.revision,"transitioning":snapshot.transitioning,"depth":snapshot.source.value.depth,"from_start":snapshot.source.value.from_start,"cached_depth":snapshot.policy.state.configured_depth().unwrap_or(0),"active_depth":snapshot.policy.state.recorded_active(),"synchronized":snapshot.policy.state.synchronized()})
        }
        Operation::Update {
            json,
            notify,
            revision,
        } => {
            let patch = Configuration::parse(json.as_bytes(), Format::Json)
                .map_err(|_| Response::error("Invalid configuration patch"))?;
            let accepted = client
                .update(patch, notify, revision, accepting)
                .map_err(failure)?;
            let delivery = match accepted.publication.delivery {
                None => "none",
                Some(ae_sync::resilience::Delivery::Accepted) => "accepted",
                Some(ae_sync::resilience::Delivery::Coalesced) => "coalesced",
                Some(ae_sync::resilience::Delivery::Unavailable) => "unavailable",
                Some(ae_sync::resilience::Delivery::Rejected(_)) => "rejected",
            };
            serde_json::json!({"stored":true,"revision":accepted.revision,"source_revision":accepted.publication.configuration.revision,"resilience_notification":delivery})
        }
    };
    Ok(Pending::Reply(Response::ok(format!("{value}\n"))))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[test]
    fn configuration_command_limits_options_and_debug_redaction() {
        let args = [
            "config",
            "update",
            r#"{"keys":{"peer_password":"hidden-value"}}"#,
            "--notify",
            "false",
            "--revision",
            "42",
            "-t",
            "100",
        ];
        let request = parse(args.map(str::to_owned).into()).unwrap();
        assert!(!format!("{request:?}").contains("hidden-value"));
        assert!(request.operation.mutates());
        assert_eq!(request.operation.outcome(), "configuration update");
        for args in [
            vec!["config"],
            vec!["config", "update"],
            vec!["config", "status", "--notify", "false"],
            vec!["config", "update", "{}", "--notify", "maybe"],
            vec!["config", "update", "{}", "--revision", "-1"],
            vec!["config", "update", "{}", "-t", "60001"],
            vec![
                "config",
                "update",
                "{}",
                "--revision",
                "1",
                "--revision",
                "2",
            ],
        ] {
            assert!(parse(args.into_iter().map(str::to_owned).collect()).is_err());
        }
        assert!(
            parse(vec![
                "config".into(),
                "update".into(),
                "x".repeat(PATCH_BYTES + 1)
            ])
            .is_err()
        );
        assert!(
            !parse(vec!["config".into(), "status".into()])
                .unwrap()
                .operation
                .mutates()
        );
    }
}
