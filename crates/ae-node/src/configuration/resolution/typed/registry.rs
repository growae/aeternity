use super::*;

pub(in super::super) fn key(app: &str, key: &str) -> bool {
    app == "aecore"
        && matches!(
            key,
            "ping_interval"
                | "sync_single_outbound_per_group"
                | "sync_resolver_max_retries"
                | "sync_resolver_backoff_times"
        )
}
pub(in super::super) fn scalar(
    context: &Context,
    app: &str,
    key: &str,
) -> Result<Option<Value>, Error> {
    context.validate()?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get(app, key))
    else {
        return Ok(None);
    };
    let term = State::new(context)?.expand(app, raw, &[], 0)?;
    let integer = |term: &Term| match term {
        Term::Integer(_) => value::getter(term),
        _ => Err(Error::Setup("registry getter requires an integer")),
    };
    Ok(Some(match key {
        "sync_single_outbound_per_group" => match term.atom() {
            Some("true") => Value::Bool(true),
            Some("false") => Value::Bool(false),
            _ => return Err(Error::Setup("registry group getter requires true or false")),
        },
        "sync_resolver_backoff_times" => {
            let rows = term.list().ok_or(Error::Setup(
                "registry backoff getter requires a proper list",
            ))?;
            if rows.len() > 1024 {
                return Err(Error::Limit);
            }
            Value::Array(rows.iter().map(integer).collect::<Result<_, _>>()?)
        }
        _ => integer(&term)?,
    }))
}
