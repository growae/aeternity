// aect_sophia:prepare_for_json/2, Aeternity fa2a6d7.
// Copyright (c) 2017, Aeternity Anstalt. ISC: repository LICENSE.
// This prepares a native JSON-shaped term, not UTF-8 JSON text. In particular,
// strings remain binaries and words remain arbitrary signed integers.
pub use ae_vm_fate::diagnostic::Term;
pub use ae_vm_fate::maps::order::raw::Profile;
use ae_vm_fate::{
    Error, Limits,
    diagnostic::{self, Style},
    maps::Traversal,
};
use num_bigint::BigInt;
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Error,
    Throw,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Failure<'a> {
    Native { class: Class, reason: Term<'a> },
    Operational(Error),
}
impl From<Error> for Failure<'_> {
    fn from(error: Error) -> Self {
        Self::Operational(error)
    }
}
type Result<'a, T> = std::result::Result<T, Failure<'a>>;

pub fn prepare_for_json<'a>(
    ty: &'a Term<'_>,
    value: &'a Term<'_>,
    profile: &Profile,
    limits: Limits,
) -> Result<'a, Term<'a>> {
    let mut work = Work {
        profile,
        left: limits,
    };
    work.input(ty, 0)?;
    work.input(value, 0)?;
    work.convert(ty, value, 0)
}
fn atom(name: &'static str) -> Term<'static> {
    Term::Atom(Cow::Borrowed(name))
}
fn binary(value: &'static [u8]) -> Term<'static> {
    Term::Binary(Cow::Borrowed(value))
}
fn is_atom(value: &Term<'_>, name: &str) -> bool {
    matches!(value, Term::Atom(v) if v == name)
}
fn native<'a>(name: &'static str) -> Failure<'a> {
    Failure::Native {
        class: Class::Error,
        reason: atom(name),
    }
}
struct Work<'p> {
    profile: &'p Profile,
    left: Limits,
}
impl Work<'_> {
    fn nodes(&mut self, n: usize) -> std::result::Result<(), Error> {
        self.left.max_nodes = self
            .left
            .max_nodes
            .checked_sub(n)
            .ok_or(Error::ResourceLimit)?;
        Ok(())
    }
    fn bytes(&mut self, n: usize) -> std::result::Result<(), Error> {
        self.left.max_bytes = self
            .left
            .max_bytes
            .checked_sub(n)
            .ok_or(Error::ResourceLimit)?;
        Ok(())
    }
    fn reserve(&mut self, n: usize) -> std::result::Result<(), Error> {
        self.bytes(
            n.checked_mul(std::mem::size_of::<Term<'_>>())
                .ok_or(Error::ResourceLimit)?,
        )
    }
    fn enter(&mut self, depth: usize) -> std::result::Result<(), Error> {
        if depth > self.left.max_depth {
            return Err(Error::ResourceLimit);
        }
        self.nodes(1)
    }
    fn input(&mut self, term: &Term<'_>, depth: usize) -> std::result::Result<(), Error> {
        self.enter(depth)?;
        match term {
            Term::Integer(n) => self
                .bytes(usize::try_from(n.bits().div_ceil(8)).map_err(|_| Error::ResourceLimit)?)?,
            Term::FloatBits(_) => self.bytes(8)?,
            Term::Atom(a) => self.bytes(a.len())?,
            Term::Binary(b) | Term::Bitstring { bytes: b, .. } => self.bytes(b.len())?,
            Term::Tuple(v) | Term::List(v) => {
                for t in v {
                    self.input(t, depth + 1)?;
                }
            }
            Term::Improper(v, tail) => {
                for t in v {
                    self.input(t, depth + 1)?;
                }
                self.input(tail, depth + 1)?;
            }
            Term::Map(v) => {
                for (k, v) in v {
                    self.input(k, depth + 1)?;
                    self.input(v, depth + 1)?;
                }
            }
        }
        Ok(())
    }
    fn typed<'a>(&mut self, ty: &'static [u8], value: Term<'a>) -> Result<'a, Term<'a>> {
        self.nodes(5)?;
        self.reserve(5)?;
        Ok(Term::Map(vec![
            (binary(b"type"), binary(ty)),
            (binary(b"value"), value),
        ]))
    }
    fn convert<'a>(
        &mut self,
        ty: &'a Term<'_>,
        value: &'a Term<'_>,
        depth: usize,
    ) -> Result<'a, Term<'a>> {
        self.enter(depth)?;
        if is_atom(ty, "word") {
            if let Term::Integer(n) = value {
                return self.typed(b"word", Term::Integer(Cow::Borrowed(n)));
            }
        } else if is_atom(ty, "string") {
            if let Term::Binary(v) = value {
                return self.typed(b"string", Term::Binary(Cow::Borrowed(v)));
            }
        } else if let Term::Tuple(t) = ty {
            match t.as_slice() {
                [name, inner] if is_atom(name, "option") => {
                    if is_atom(value, "none") {
                        return self.typed(b"option", binary(b"None"));
                    }
                    if let Term::Tuple(v) = value
                        && let [some, item] = v.as_slice()
                        && is_atom(some, "some")
                    {
                        let result = self.convert(inner, item, depth + 1)?;
                        return self.typed(b"option", result);
                    }
                }
                [name, types] if is_atom(name, "tuple") => {
                    let Term::Tuple(values) = value else {
                        return Err(native("badarg"));
                    };
                    let Term::List(types) = types else {
                        return Err(native("function_clause"));
                    };
                    if types.len() != values.len() {
                        return Err(native("function_clause"));
                    }
                    let result = self.pairs(types, values, depth + 1)?;
                    return self.typed(b"tuple", Term::List(result));
                }
                [name, inner] if is_atom(name, "list") => {
                    let mut result = Vec::new();
                    let mut tail = value;
                    loop {
                        self.enter(depth)?;
                        let (items, next) = match tail {
                            Term::List(v) => (v, None),
                            Term::Improper(v, t) => (v, Some(t.as_ref())),
                            _ => {
                                self.reserve(2)?;
                                let reason = self.borrow(tail, None, depth + 1)?;
                                return Err(Failure::Native {
                                    class: Class::Error,
                                    reason: Term::Tuple(vec![atom("bad_generator"), reason]),
                                });
                            }
                        };
                        self.reserve(items.len())?;
                        for item in items {
                            result.push(self.convert(inner, item, depth + 1)?);
                        }
                        if let Some(next) = next {
                            tail = next;
                        } else {
                            break;
                        }
                    }
                    return self.typed(b"list", Term::List(result));
                }
                [name, cons] if is_atom(name, "variant") => {
                    if let (Term::List(cons), Term::Tuple(v)) = (cons, value)
                        && let [variant, Term::Integer(tag), args] = v.as_slice()
                        && is_atom(variant, "variant")
                        && tag.as_ref() < &BigInt::from(cons.len())
                    {
                        let i =
                            usize::try_from(tag.as_ref()).map_err(|_| native("function_clause"))?;
                        let types = cons.get(i).ok_or_else(|| native("function_clause"))?;
                        let (Term::List(types), Term::List(args)) = (types, args) else {
                            return Err(native("badarg"));
                        };
                        if types.len() == args.len() {
                            self.reserve(1)?;
                            let mut result = vec![Term::Integer(Cow::Borrowed(tag))];
                            result.extend(self.pairs(types, args, depth + 1)?);
                            return self.typed(b"variant", Term::List(result));
                        }
                    }
                }
                [name, key_type, value_type] if is_atom(name, "map") => {
                    if let Term::Map(values) = value {
                        let indices = self.order(values, Traversal::ToList)?;
                        self.reserve(values.len())?;
                        let mut result = Vec::new();
                        for index in indices {
                            self.nodes(3)?;
                            self.reserve(5)?;
                            let (key, value) = &values[index];
                            let key = self.convert(key_type, key, depth + 1)?;
                            let value = self.convert(value_type, value, depth + 1)?;
                            result.push(Term::Map(vec![
                                (binary(b"key"), key),
                                (binary(b"val"), value),
                            ]));
                        }
                        return self.typed(b"map", Term::List(result));
                    }
                }
                _ => {}
            }
        }
        self.invalid(ty, value, depth)
    }
    fn pairs<'a>(
        &mut self,
        types: &'a [Term<'_>],
        values: &'a [Term<'_>],
        depth: usize,
    ) -> Result<'a, Vec<Term<'a>>> {
        self.reserve(values.len())?;
        types
            .iter()
            .zip(values)
            .map(|(t, v)| self.convert(t, v, depth))
            .collect()
    }
    fn order(
        &mut self,
        values: &[(Term<'_>, Term<'_>)],
        mode: Traversal,
    ) -> std::result::Result<Vec<usize>, Error> {
        self.bytes(
            values
                .len()
                .checked_mul(std::mem::size_of::<&Term<'_>>())
                .ok_or(Error::ResourceLimit)?,
        )?;
        let keys: Vec<_> = values.iter().map(|(k, _)| k).collect();
        let (indices, left) = self.profile.indices(&keys, mode, self.left)?;
        self.left = left;
        Ok(indices)
    }
    fn borrow<'a>(
        &mut self,
        value: &'a Term<'_>,
        order: Option<Traversal>,
        depth: usize,
    ) -> Result<'a, Term<'a>> {
        self.enter(depth)?;
        self.reserve(1)?;
        Ok(match value {
            Term::Integer(n) => Term::Integer(Cow::Borrowed(n)),
            Term::FloatBits(n) => Term::FloatBits(*n),
            Term::Atom(a) => Term::Atom(Cow::Borrowed(a)),
            Term::Binary(b) => Term::Binary(Cow::Borrowed(b)),
            Term::Bitstring { bytes, tail_bits } => Term::Bitstring {
                bytes: Cow::Borrowed(bytes),
                tail_bits: *tail_bits,
            },
            Term::List(v) | Term::Tuple(v) => {
                self.reserve(v.len())?;
                let out = v
                    .iter()
                    .map(|v| self.borrow(v, order, depth + 1))
                    .collect::<Result<'_, Vec<_>>>()?;
                if matches!(value, Term::List(_)) {
                    Term::List(out)
                } else {
                    Term::Tuple(out)
                }
            }
            Term::Improper(v, t) => {
                self.reserve(v.len() + 1)?;
                let out = v
                    .iter()
                    .map(|v| self.borrow(v, order, depth + 1))
                    .collect::<Result<'_, Vec<_>>>()?;
                Term::Improper(out, Box::new(self.borrow(t, order, depth + 1)?))
            }
            Term::Map(v) => {
                self.reserve(v.len().checked_mul(2).ok_or(Error::ResourceLimit)?)?;
                let indices = match order {
                    Some(mode) => self.order(v, mode)?,
                    None => (0..v.len()).collect(),
                };
                Term::Map(
                    indices
                        .into_iter()
                        .map(|i| {
                            Ok((
                                self.borrow(&v[i].0, order, depth + 1)?,
                                self.borrow(&v[i].1, order, depth + 1)?,
                            ))
                        })
                        .collect::<Result<'_, Vec<_>>>()?,
                )
            }
        })
    }
    fn invalid<'a>(
        &mut self,
        ty: &'a Term<'_>,
        value: &'a Term<'_>,
        depth: usize,
    ) -> Result<'a, Term<'a>> {
        let ty = self.borrow(ty, Some(Traversal::Fold), depth)?;
        let value = self.borrow(value, Some(Traversal::Fold), depth)?;
        let (printed_type, left) = diagnostic::format(&ty, Style::Pretty, -1, 7, self.left)?;
        self.left = left;
        let column = printed_type
            .iter()
            .fold(7usize, |col, &b| if b == b'\n' { 1 } else { col + 1 });
        let (printed_value, left) = diagnostic::format(
            &value,
            Style::Pretty,
            -1,
            column.checked_add(5).ok_or(Error::ResourceLimit)?,
            self.left,
        )?;
        self.left = left;
        let prefix = b"Invalid Sophia type: Type: ";
        let size = prefix
            .len()
            .checked_add(printed_type.len())
            .and_then(|n| n.checked_add(5))
            .and_then(|n| n.checked_add(printed_value.len()))
            .ok_or(Error::ResourceLimit)?;
        self.bytes(size)?;
        self.nodes(3)?;
        self.reserve(3)?;
        let mut message = Vec::with_capacity(size);
        message.extend(prefix);
        message.extend(printed_type);
        message.extend(b" Res:");
        message.extend(printed_value);
        Err(Failure::Native {
            class: Class::Throw,
            reason: Term::Tuple(vec![atom("error"), Term::Binary(Cow::Owned(message))]),
        })
    }
}
