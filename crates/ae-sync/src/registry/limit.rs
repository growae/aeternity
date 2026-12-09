use ae_p2p::registry::limit::{Limit, MAX_BYTES, MAX_DEPTH, MAX_NODES, Value as Native};
use ae_vm_fate::{
    Limits,
    diagnostic::{self, Style, Term},
    maps::{Traversal, order},
};
use serde_json::{Value, json};
use std::borrow::Cow;

pub fn from_json(value: &Value) -> Result<Limit, ae_p2p::registry::Error> {
    use ae_p2p::registry::Error;
    fn read(
        value: &Value,
        depth: usize,
        bytes: &mut usize,
        nodes: &mut usize,
    ) -> Result<Native, Error> {
        if depth > MAX_DEPTH || *nodes == 0 {
            return Err(Error::ResourceLimit);
        }
        *nodes -= 1;
        let payload = match value {
            Value::String(s) => s.len(),
            Value::Number(n) => n.as_str().len(),
            _ => 0,
        };
        *bytes = bytes
            .checked_sub(64 + payload)
            .ok_or(Error::ResourceLimit)?;
        Ok(match value {
            Value::Null => Native::Atom("null".into()),
            Value::Bool(b) => Native::Atom(b.to_string()),
            Value::String(s) => Native::Binary(s.as_bytes().to_vec()),
            Value::Number(n) => {
                if n.as_str().contains(['.', 'e', 'E']) {
                    Native::Float(
                        n.as_f64()
                            .filter(|f| f.is_finite())
                            .ok_or(Error::Configuration)?
                            .to_bits(),
                    )
                } else {
                    Native::Integer(n.as_str().parse().map_err(|_| Error::Configuration)?)
                }
            }
            Value::Array(a) => {
                if a.len() > *nodes {
                    return Err(Error::ResourceLimit);
                }
                Native::List(
                    a.iter()
                        .map(|v| read(v, depth + 1, bytes, nodes))
                        .collect::<Result<_, _>>()?,
                )
            }
            Value::Object(m) => {
                if m.len() > *nodes / 2 {
                    return Err(Error::ResourceLimit);
                }
                let entries: Vec<_> = m.iter().collect();
                let keys: Vec<_> = entries.iter().map(|(k, _)| k.as_bytes()).collect();
                let indices = order::binary_indices(
                    &keys,
                    Traversal::Fold,
                    Limits {
                        max_bytes: *bytes,
                        max_nodes: *nodes,
                        max_depth: MAX_DEPTH,
                    },
                )
                .map_err(|_| Error::ResourceLimit)?;
                let mut pairs = Vec::with_capacity(entries.len());
                for i in indices {
                    let (k, v) = entries[i];
                    *nodes = nodes.checked_sub(1).ok_or(Error::ResourceLimit)?;
                    *bytes = bytes
                        .checked_sub(64 + k.len())
                        .ok_or(Error::ResourceLimit)?;
                    pairs.push((
                        Native::Binary(k.as_bytes().to_vec()),
                        read(v, depth + 1, bytes, nodes)?,
                    ));
                }
                Native::Map(pairs)
            }
        })
    }
    let mut bytes = MAX_BYTES;
    let mut nodes = MAX_NODES;
    Limit::new(read(value, 0, &mut bytes, &mut nodes)?)
}

pub fn json(limit: &Limit) -> Value {
    fn value(v: &Native) -> Value {
        match v {
            Native::Integer(n) => serde_json::from_str(&n.to_string()).expect("bounded integer"),
            Native::Float(bits) => json!(f64::from_bits(*bits)),
            Native::Atom(s) => match s.as_str() {
                "true" => json!(true),
                "false" => json!(false),
                "null" => Value::Null,
                _ => json!({"atom": s}),
            },
            Native::Binary(b) => match std::str::from_utf8(b) {
                Ok(s) => json!(s),
                Err(_) => json!({"binary": b}),
            },
            Native::List(v) => Value::Array(v.iter().map(value).collect()),
            Native::Improper(v, tail) => {
                json!({"improper": v.iter().map(value).collect::<Vec<_>>(), "tail": value(tail)})
            }
            Native::Bits { bytes, length } => json!({"bits": bytes, "length": length}),
            Native::ExternalFun {
                module,
                function,
                arity,
            } => json!({"external_fun": [json!(module), json!(function), json!(arity)]}),
            Native::Tuple(v) => json!({"tuple": v.iter().map(value).collect::<Vec<_>>()}),
            Native::Map(v) => {
                let object: Option<serde_json::Map<_, _>> = v
                    .iter()
                    .map(|(k, v)| match k {
                        Native::Binary(b) => std::str::from_utf8(b)
                            .ok()
                            .map(|s| (s.to_owned(), value(v))),
                        _ => None,
                    })
                    .collect();
                object.map(Value::Object).unwrap_or_else(|| json!({"map": v.iter().map(|(k,v)| [value(k),value(v)]).collect::<Vec<_>>()}))
            }
        }
    }
    value(limit.value())
}

// The caller supplies the actual log column: ~p can wrap composite terms.
pub fn text(limit: &Limit, column: usize) -> Result<String, ae_vm_fate::Error> {
    fn term(v: &Native) -> Result<Term<'_>, ae_vm_fate::Error> {
        Ok(match v {
            Native::Integer(n) => Term::Integer(Cow::Borrowed(n)),
            Native::Float(bits) => Term::FloatBits(*bits),
            Native::Atom(s) => Term::Atom(Cow::Borrowed(s)),
            Native::Binary(b) => Term::Binary(Cow::Borrowed(b)),
            Native::List(v) => Term::List(v.iter().map(term).collect::<Result<_, _>>()?),
            Native::Tuple(v) => Term::Tuple(v.iter().map(term).collect::<Result<_, _>>()?),
            Native::Map(v) => Term::Map(
                v.iter()
                    .map(|(k, v)| Ok((term(k)?, term(v)?)))
                    .collect::<Result<_, ae_vm_fate::Error>>()?,
            ),
            // These additive raw listener values are not peer-counter inputs.
            // The existing diagnostic formatter has no such term variants.
            Native::Improper(..) | Native::Bits { .. } | Native::ExternalFun { .. } => {
                return Err(ae_vm_fate::Error::InvalidType);
            }
        })
    }
    let (bytes, _) = diagnostic::format(
        &term(limit.value())?,
        Style::Pretty,
        -1,
        column,
        Limits {
            max_bytes: MAX_BYTES * 32,
            max_nodes: MAX_NODES * 16,
            max_depth: MAX_DEPTH + 1,
        },
    )?;
    // io_lib uses byte characters for binaries; retain their Latin-1 spelling.
    Ok(bytes.into_iter().map(char::from).collect())
}

pub fn message(
    outbound: usize,
    maximum_outbound: &Limit,
    inbound: usize,
    maximum_inbound: &Limit,
    verified: usize,
    unverified: usize,
    standby: usize,
) -> Result<String, ae_vm_fate::Error> {
    let mut result = format!("Peer connections outbound: {outbound}/");
    result.push_str(&text(maximum_outbound, result.len() + 1)?);
    result.push_str(&format!(", inbound: {inbound}/"));
    let column = result.rsplit('\n').next().unwrap_or("").chars().count() + 1;
    result.push_str(&text(maximum_inbound, column)?);
    result.push_str(&format!(
        ", verified {verified}, unverified {unverified}, standby {standby}"
    ));
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    mod capture {
        include!("../../../ae-p2p/tests/common/limits.rs");
    }

    #[test]
    fn native_limits_keep_all_numeric_bits_terms_and_log_messages() {
        let data: Value = serde_json::from_str(include_str!(
            "../../../ae-p2p/tests/fixtures/erlang_peer_limits.json"
        ))
        .unwrap();
        let rows = data["logging"].as_array().unwrap();
        assert_eq!(rows.len(), 24);
        for row in rows {
            let limit = capture::native(&row["input"]);
            assert_eq!(
                message(2, &limit, 1, &limit, 0, 0, 0).unwrap(),
                row["text"],
                "{row}"
            );
            let encoded = json(&limit);
            if !matches!(limit.value(), Native::Tuple(_))
                && !matches!(limit.value(), Native::Atom(s) if s == "infinity")
            {
                assert_eq!(from_json(&encoded).unwrap(), limit);
            }
        }
    }
}
