// aec_trees:apply_txs_on_state_trees and aehttp_helpers:dry_run_results.
// A strict dry-run retains {Class, Reason} when Sophia decoding raises.
use super::{Cow, Error, Term, batch, transactions};
use ae_codec::{
    object::{Field, FieldType},
    sophia::diagnostics::{Exception, Term as Rlp},
};
use ae_vm_aevm::{
    outer_call::Fault,
    runtime::{Fault as Runtime, Native},
};
use num_bigint::{BigInt, Sign};

#[cfg(test)]
mod tests;

pub(super) fn decoder<A, C>(failure: &batch::Failure<A, C>) -> Option<&Native> {
    let batch::Failure::Transaction(error) = failure else {
        return None;
    };
    let transactions::Error::Aevm(error) = error.as_ref() else {
        return None;
    };
    let Fault::Runtime(Runtime::Native(native)) = error.as_ref() else {
        return None;
    };
    match native {
        Native::ContractCode(_)
        | Native::BadMatchBinary(_)
        | Native::ChainException {
            class: "error",
            reason: "function_clause" | "leading_zeroes_in_size",
        } => Some(native),
        _ => None,
    }
}

fn atom(name: &str) -> Term<'_> {
    Term::Atom(Cow::Borrowed(name))
}
fn binary(bytes: &[u8]) -> Term<'_> {
    Term::Binary(Cow::Borrowed(bytes))
}

// Bound the temporary representation before the shared formatter applies its
// own input and output limits. Binary values and names stay borrowed.
struct Projection {
    nodes: usize,
    depth: usize,
}
impl Projection {
    fn visit(&mut self, depth: usize, children: usize) -> Result<(), Error> {
        self.nodes = self.nodes.checked_sub(1).ok_or(Error::Capacity)?;
        if depth > self.depth || children > self.nodes {
            return Err(Error::Capacity);
        }
        Ok(())
    }
    fn values<'a>(&mut self, values: &'a [Rlp], depth: usize) -> Result<Term<'a>, Error> {
        self.visit(depth, values.len())?;
        Ok(Term::List(
            values
                .iter()
                .map(|v| self.value(v, depth + 1))
                .collect::<Result<_, _>>()?,
        ))
    }
    fn value<'a>(&mut self, value: &'a Rlp, depth: usize) -> Result<Term<'a>, Error> {
        match value {
            Rlp::Binary(b) => {
                self.visit(depth, 0)?;
                Ok(binary(b))
            }
            Rlp::List(items) => self.values(items, depth),
        }
    }
    fn kind<'a>(&mut self, kind: &'a FieldType, depth: usize) -> Result<Term<'a>, Error> {
        self.visit(depth, 0)?;
        Ok(match kind {
            FieldType::Integer => atom("int"),
            FieldType::Boolean => atom("bool"),
            FieldType::Binary => atom("binary"),
            FieldType::List(t) => Term::List(vec![self.kind(t, depth + 1)?]),
            FieldType::Tuple(v) => {
                if v.len() > self.nodes {
                    return Err(Error::Capacity);
                }
                Term::Tuple(
                    v.iter()
                        .map(|t| self.kind(t, depth + 1))
                        .collect::<Result<_, _>>()?,
                )
            }
            FieldType::Id | FieldType::Record(_) => return Err(Error::NativeShape),
        })
    }
    fn field<'a>(&mut self, f: &'a Field) -> Result<Term<'a>, Error> {
        self.visit(0, 2)?;
        Ok(Term::Tuple(vec![atom(&f.name), self.kind(&f.kind, 1)?]))
    }
}

pub(super) fn exception<A, C>(
    failure: &batch::Failure<A, C>,
    limits: ae_vm_fate::Limits,
) -> Result<Option<Term<'_>>, Error> {
    let Some(native) = decoder(failure) else {
        return Ok(None);
    };
    let mut p = Projection {
        nodes: limits.max_nodes,
        depth: limits.max_depth.min(128),
    };
    let reason = match native {
        Native::BadMatchBinary(b) => Term::Tuple(vec![atom("badmatch"), binary(b)]),
        Native::ChainException { reason, .. } => atom(reason),
        Native::ContractCode(e) => match e.as_ref() {
            Exception::Atom(reason) => atom(reason),
            Exception::BadMatch(v) => Term::Tuple(vec![atom("badmatch"), p.value(v, 0)?]),
            Exception::Trailing {
                decoded,
                input,
                tail,
            } => Term::Tuple(vec![
                atom("trailing"),
                p.value(decoded, 0)?,
                binary(input),
                binary(tail),
            ]),
            Exception::IllegalCodeObject {
                tag,
                version,
                fields,
            } => {
                if version.as_bytes().len() > limits.max_bytes {
                    return Err(Error::Capacity);
                }
                Term::Tuple(vec![
                    atom("illegal_code_object"),
                    Term::Tuple(vec![
                        atom(tag.name()),
                        Term::Integer(Cow::Owned(BigInt::from_bytes_be(
                            Sign::Plus,
                            version.as_bytes(),
                        ))),
                        p.values(fields, 0)?,
                    ]),
                ])
            }
            Exception::IllegalTemplateOrValues { template, values } => {
                p.visit(0, template.len())?;
                Term::Tuple(vec![
                    atom("illegal_template_or_values"),
                    Term::List(
                        template
                            .iter()
                            .map(|f| p.field(f))
                            .collect::<Result<_, _>>()?,
                    ),
                    p.values(values, 0)?,
                ])
            }
            Exception::IllegalField {
                field,
                value,
                offending_type,
                offending_value,
            } => Term::Tuple(vec![
                atom("illegal_field"),
                atom(&field.name),
                p.kind(&field.kind, 0)?,
                p.value(value, 0)?,
                p.kind(offending_type, 0)?,
                p.value(offending_value, 0)?,
            ]),
        },
        _ => return Err(Error::NativeShape),
    };
    Ok(Some(Term::Tuple(vec![atom("error"), reason])))
}
