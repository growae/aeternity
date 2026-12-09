use super::*;

// These are explicit captured keys, not aliases for user peers/default flags.
// Missing keys retain the established packaged fallback: Environment may be a
// partial override rather than the complete effective release environment.
pub(in super::super) fn list(context: &Context, key: &str) -> Result<Option<Vec<Vec<u8>>>, Error> {
    context.validate()?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get("aecore", key))
    else {
        return Ok(None);
    };
    let mut state = State::new(context)?;
    let expanded = state.expand("aecore", raw, &[], 0)?;
    let Term::List(rows) = expanded else {
        return Err(Error::Field("peer list"));
    };
    let mut result = Vec::new();
    for row in rows {
        state.work.charge(1, 0)?;
        let mut bytes = Vec::new();
        // Native parse_peer_address accepts a binary or list_to_binary input.
        // Never stringify an atom, float, tuple or non-byte bitstring.
        if !value::iolist(&row, &mut bytes, &mut state.work, 0)? {
            return Err(Error::Encoding);
        }
        result.push(bytes);
    }
    Ok(Some(result))
}
