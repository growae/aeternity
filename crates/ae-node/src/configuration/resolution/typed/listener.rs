use super::*;
use ae_p2p::registry::limit::{
    Limit, MAX_BYTES as LIMIT_BYTES, MAX_DEPTH as LIMIT_DEPTH, MAX_NODES as LIMIT_NODES,
    Value as Native,
};

pub(in super::super) fn maximum(context: &Context) -> Result<Option<Limit>, Error> {
    application_maximum(context, "sync_max_inbound_hard")
}

pub(in super::super) fn application_maximum(
    context: &Context,
    key: &str,
) -> Result<Option<Limit>, Error> {
    context.validate()?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get("aecore", key))
    else {
        return Ok(None);
    };
    let expanded = State::new(context)?.expand("aecore", raw, &[], 0)?;
    // Validate the smaller admission representation before allocating its
    // containers. Expansion already uses the shared setup work allowance.
    fn check(t: &Term, depth: usize, nodes: &mut usize, bytes: &mut usize) -> Result<(), Error> {
        if depth > LIMIT_DEPTH {
            return Err(Error::Limit);
        }
        *nodes = nodes.checked_sub(1).ok_or(Error::Limit)?;
        let payload = match t {
            Term::Atom(v) => v.len(),
            Term::Integer(v) => usize::try_from(v.bits().div_ceil(8)).map_err(|_| Error::Limit)?,
            Term::Float(_) => 8,
            Term::Bits { bytes, .. } => bytes.len(),
            Term::ExternalFun {
                module, function, ..
            } => module
                .len()
                .checked_add(function.len())
                .ok_or(Error::Limit)?,
            Term::List(v) | Term::Tuple(v) => {
                for t in v {
                    check(t, depth + 1, nodes, bytes)?;
                }
                0
            }
            Term::Improper(v, tail) => {
                for t in v {
                    check(t, depth + 1, nodes, bytes)?;
                }
                check(tail, depth + 1, nodes, bytes)?;
                0
            }
            Term::Map(v) => {
                for (k, v) in v {
                    check(k, depth + 1, nodes, bytes)?;
                    check(v, depth + 1, nodes, bytes)?;
                }
                0
            }
        };
        *bytes = bytes
            .checked_sub(64usize.checked_add(payload).ok_or(Error::Limit)?)
            .ok_or(Error::Limit)?;
        Ok(())
    }
    fn convert(t: Term) -> Native {
        match t {
            Term::Atom(v) => Native::Atom(v),
            Term::Integer(v) => Native::Integer(v),
            Term::Float(v) => Native::Float(v),
            Term::Bits { bytes, length } if length.is_multiple_of(8) => Native::Binary(bytes),
            Term::Bits { bytes, length } => Native::Bits { bytes, length },
            Term::List(v) => Native::List(v.into_iter().map(convert).collect()),
            Term::Tuple(v) => Native::Tuple(v.into_iter().map(convert).collect()),
            Term::Improper(v, tail) => Native::Improper(
                v.into_iter().map(convert).collect(),
                Box::new(convert(*tail)),
            ),
            Term::Map(v) => Native::Map(
                v.into_iter()
                    .map(|(k, v)| (convert(k), convert(v)))
                    .collect(),
            ),
            Term::ExternalFun {
                module,
                function,
                arity,
            } => Native::ExternalFun {
                module,
                function,
                arity,
            },
        }
    }
    let mut nodes = LIMIT_NODES;
    let mut bytes = LIMIT_BYTES;
    check(&expanded, 0, &mut nodes, &mut bytes)?;
    Limit::new(convert(expanded))
        .map(Some)
        .map_err(|_| Error::Limit)
}
