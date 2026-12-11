// SPDX-License-Identifier: Apache-2.0
// Raw Sophia/Erlang terms use the same OTP26 comparison/hash kernels as FATE,
// without the FATE-specific tuple/variant/object wrappers.
use super::{Mixing, Otp26, Term, WordSize, bytes_used, compare_terms, hash, term_indices};
use crate::{Budget, Error, Limits, diagnostic, maps::Traversal};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct Profile {
    kernel: Otp26,
    atoms: BTreeMap<String, u32>,
}
impl Profile {
    pub fn new(
        word_size: WordSize,
        mixing: Mixing,
        atoms: BTreeMap<String, u32>,
    ) -> Result<Self, Error> {
        let mut ids: Vec<_> = atoms.values().copied().collect();
        ids.sort_unstable();
        if ids.windows(2).any(|v| v[0] == v[1])
            || (word_size == WordSize::Bits32 && ids.iter().any(|&i| i >= 1 << 26))
        {
            return Err(Error::InvalidOrderProfile);
        }
        Ok(Self {
            kernel: Otp26 {
                word_size,
                mixing,
                atoms: BTreeMap::new(),
            },
            atoms,
        })
    }
    pub fn hash(&self, value: &diagnostic::Term<'_>, limits: Limits) -> Result<u32, Error> {
        let mut budget = Budget::new(limits);
        let term = self.term(value, &mut budget, &mut 0, 0)?;
        hash::term(&self.kernel, &term, &mut budget, 0)
    }
    pub fn indices(
        &self,
        keys: &[&diagnostic::Term<'_>],
        mode: Traversal,
        limits: Limits,
    ) -> Result<(Vec<usize>, Limits), Error> {
        let mut budget = Budget::new(limits);
        let mut bytes = 0;
        reserve(keys.len(), &budget, &mut bytes)?;
        let terms = keys
            .iter()
            .map(|t| self.term(t, &mut budget, &mut bytes, 0))
            .collect::<Result<Vec<_>, _>>()?;
        let refs: Vec<_> = terms.iter().collect();
        let mut indices = term_indices(&refs, &mut budget, 0)?;
        for pair in indices.windows(2) {
            if compare_terms(refs[pair[0]], refs[pair[1]], &mut budget, 0)?.is_eq() {
                return Err(Error::InvalidMapKey);
            }
        }
        if keys.len() > 32 && mode != Traversal::TermSorted {
            let hashes = terms
                .iter()
                .map(|t| hash::term(&self.kernel, t, &mut budget, 0))
                .collect::<Result<Vec<_>, _>>()?;
            indices.sort_by_key(|&i| hash::nibble_key(hashes[i]));
            if mode == Traversal::ToList {
                indices.reverse();
            }
        }
        Ok((
            indices,
            Limits {
                max_nodes: limits.max_nodes - budget.nodes,
                max_bytes: limits.max_bytes - bytes,
                ..limits
            },
        ))
    }
    fn term<'a>(
        &self,
        value: &'a diagnostic::Term<'_>,
        budget: &mut Budget,
        bytes: &mut usize,
        depth: usize,
    ) -> Result<Term<'a>, Error> {
        budget.visit(depth)?;
        Ok(match value {
            diagnostic::Term::Integer(n) => super::integer(n, budget, bytes, depth)?,
            diagnostic::Term::FloatBits(bits) => {
                if !f64::from_bits(*bits).is_finite() {
                    return Err(Error::InvalidValue);
                }
                bytes_used(8, budget, bytes)?;
                Term::Float(*bits)
            }
            diagnostic::Term::Atom(name) => {
                bytes_used(name.len(), budget, bytes)?;
                Term::RawAtom(name, self.atoms.get(name.as_ref()).copied())
            }
            diagnostic::Term::Binary(b) => {
                bytes_used(b.len(), budget, bytes)?;
                Term::Binary(b)
            }
            diagnostic::Term::Bitstring {
                bytes: b,
                tail_bits,
            } => {
                if !(1..=7).contains(tail_bits)
                    || b.is_empty()
                    || b[b.len() - 1] & ((1 << (8 - tail_bits)) - 1) != 0
                {
                    return Err(Error::InvalidValue);
                }
                bytes_used(b.len(), budget, bytes)?;
                Term::Bitstring(b, *tail_bits)
            }
            diagnostic::Term::Improper(v, tail) => {
                reserve(v.len(), budget, bytes)?;
                let mut children = v
                    .iter()
                    .map(|t| self.term(t, budget, bytes, depth + 1))
                    .collect::<Result<Vec<_>, _>>()?;
                let tail = self.term(tail, budget, bytes, depth + 1)?;
                if children.is_empty() {
                    return Ok(tail);
                }
                match tail {
                    Term::List(v) => {
                        reserve(v.len(), budget, bytes)?;
                        children.extend(v);
                        Term::List(children)
                    }
                    Term::Improper(v, tail) => {
                        reserve(v.len(), budget, bytes)?;
                        children.extend(v);
                        Term::Improper(children, tail)
                    }
                    tail => {
                        reserve(1, budget, bytes)?;
                        Term::Improper(children, Box::new(tail))
                    }
                }
            }
            diagnostic::Term::Tuple(v) | diagnostic::Term::List(v) => {
                reserve(v.len(), budget, bytes)?;
                let children = v
                    .iter()
                    .map(|t| self.term(t, budget, bytes, depth + 1))
                    .collect::<Result<Vec<_>, _>>()?;
                if matches!(value, diagnostic::Term::Tuple(_)) {
                    Term::Tuple(children)
                } else {
                    Term::List(children)
                }
            }
            diagnostic::Term::Map(v) => {
                reserve(
                    v.len().checked_mul(2).ok_or(Error::ResourceLimit)?,
                    budget,
                    bytes,
                )?;
                let pairs = v
                    .iter()
                    .map(|(k, v)| {
                        Ok((
                            self.term(k, budget, bytes, depth + 1)?,
                            self.term(v, budget, bytes, depth + 1)?,
                        ))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                let keys: Vec<_> = pairs.iter().map(|(k, _)| k).collect();
                let indices = term_indices(&keys, budget, depth + 1)?;
                for pair in indices.windows(2) {
                    if compare_terms(keys[pair[0]], keys[pair[1]], budget, depth + 1)?.is_eq() {
                        return Err(Error::InvalidMapKey);
                    }
                }
                let mut pairs: Vec<_> = pairs.into_iter().map(Some).collect();
                Term::Map(
                    indices
                        .into_iter()
                        .map(|i| pairs[i].take().unwrap())
                        .collect(),
                )
            }
        })
    }
}
fn reserve(n: usize, budget: &Budget, bytes: &mut usize) -> Result<(), Error> {
    if n > budget.limits.max_nodes.saturating_sub(budget.nodes) {
        return Err(Error::ResourceLimit);
    }
    bytes_used(
        n.checked_mul(std::mem::size_of::<Term<'_>>() + 32)
            .ok_or(Error::ResourceLimit)?,
        budget,
        bytes,
    )
}
