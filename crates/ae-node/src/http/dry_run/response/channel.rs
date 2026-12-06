// aec_trees / aeu_mp_trees in-memory record diagnostics, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Cow, Error, Term};
use ae_trie::{MemoryStore, Trie};

// Force-progress wire decoding reconstructs each in-memory tree from its
// transport entries; an ordinary reserve failure preserves those trees and
// inserts one failed call into a freshly pruned call tree. Rebuild that exact
// cache history here. This does not recreate caches of an Erlang transaction
// record that was constructed directly and never decoded from wire bytes.

fn atom(value: &'static str) -> Term<'static> {
    Term::Atom(Cow::Borrowed(value))
}
fn record(tag: &'static str, fields: Vec<Term<'static>>) -> Term<'static> {
    Term::Tuple(std::iter::once(atom(tag)).chain(fields).collect())
}

struct Budget {
    nodes: usize,
    bytes: usize,
    depth: usize,
}
impl Budget {
    fn charge(&mut self, bytes: usize) -> Result<(), Error> {
        self.nodes = self.nodes.checked_sub(1).ok_or(Error::Capacity)?;
        self.bytes = self.bytes.checked_sub(bytes).ok_or(Error::Capacity)?;
        Ok(())
    }
    fn value(
        &mut self,
        value: &ae_codec::rlp::Rlp<'_>,
        depth: usize,
    ) -> Result<Term<'static>, Error> {
        if depth > self.depth {
            return Err(Error::Capacity);
        }
        match value {
            ae_codec::rlp::Rlp::Bytes(bytes) => {
                self.charge(bytes.len())?;
                Ok(Term::Binary(Cow::Owned(bytes.to_vec())))
            }
            ae_codec::rlp::Rlp::List(values) => {
                self.charge(values.len().checked_mul(32).ok_or(Error::Capacity)?)?;
                Ok(Term::List(
                    values
                        .iter()
                        .map(|v| self.value(v, depth + 1))
                        .collect::<Result<_, _>>()?,
                ))
            }
        }
    }
    fn mtree(&mut self, tree: &Trie<MemoryStore>) -> Result<Term<'static>, Error> {
        self.charge(256)?;
        let mut cache = Vec::new();
        for (hash, bytes) in tree.store().nodes() {
            self.charge(64)?;
            let value = ae_codec::rlp::decode_with_limits(
                bytes,
                ae_codec::rlp::DecodeLimits {
                    max_input_bytes: self.bytes,
                    max_items: self.nodes,
                    max_depth: self.depth,
                },
            )
            .map_err(|error| match error {
                ae_codec::rlp::DecodeError::ResourceLimit => Error::Capacity,
                _ => Error::NativeShape,
            })?;
            cache.push((
                Term::Binary(Cow::Owned(hash.0.to_vec())),
                self.value(&value, 0)?,
            ));
        }
        Ok(record(
            "mpt",
            vec![
                Term::Binary(Cow::Owned(
                    tree.root_hash().map_or_else(Vec::new, |h| h.0.to_vec()),
                )),
                record(
                    "db",
                    vec![atom("aeu_mp_trees"), Term::Map(vec![]), Term::Map(cache)],
                ),
                atom("none"),
            ],
        ))
    }
}

pub(super) fn trees(bytes: &[u8], limits: ae_vm_fate::Limits) -> Result<Term<'static>, Error> {
    if bytes.len() > limits.max_bytes {
        return Err(Error::Capacity);
    }
    let state = ae_state::Trees::deserialize_from_binary(
        bytes,
        MemoryStore::default(),
        MemoryStore::default(),
        ae_state::transport::Config {
            limits: ae_state::transport::Limits {
                max_input_bytes: limits.max_bytes,
                max_items: limits.max_nodes,
                max_depth: limits.max_depth.min(256),
                max_entries: limits.max_nodes,
                max_work_bytes: limits.max_bytes,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .map_err(|error| match error {
        ae_state::transport::Error::ResourceLimit => Error::Capacity,
        _ => Error::NativeShape,
    })?;
    let mut budget = Budget {
        nodes: limits.max_nodes,
        bytes: limits.max_bytes,
        depth: limits.max_depth.min(256),
    };
    Ok(record(
        "trees",
        vec![
            budget.mtree(state.accounts.tree())?,
            record("call_tree", vec![budget.mtree(state.calls.tree())?]),
            budget.mtree(state.channels.tree())?,
            record("contract_tree", vec![budget.mtree(state.contracts.tree())?]),
            record(
                "ns_tree",
                vec![
                    budget.mtree(state.names.tree())?,
                    budget.mtree(state.names.cache())?,
                ],
            ),
            record(
                "oracle_tree",
                vec![
                    budget.mtree(state.oracles.tree())?,
                    budget.mtree(state.oracles.cache())?,
                ],
            ),
        ],
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value as J;
    use std::sync::LazyLock;

    fn unpack(value: &J, values: &[J]) -> J {
        match value {
            J::Object(map) if map.len() == 1 && map.contains_key("$ref") => {
                unpack(&values[map["$ref"].as_u64().unwrap() as usize], values)
            }
            J::Object(map) => J::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), unpack(v, values)))
                    .collect(),
            ),
            J::Array(items) => J::Array(items.iter().map(|v| unpack(v, values)).collect()),
            value => value.clone(),
        }
    }
    static NATIVE: LazyLock<J> = LazyLock::new(|| {
        let packed: J = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/erlang_force_progress_wire_diagnostics.json"
        )))
        .unwrap();
        unpack(&packed["root"], packed["values"].as_array().unwrap())
    });
    fn failure(
        state: Vec<u8>,
    ) -> ae_execution::transactions::batch::Failure<MemoryStore, MemoryStore> {
        ae_execution::transactions::batch::Failure::Transaction(Box::new(
            ae_execution::transactions::Error::Channel(Box::new(
                ae_execution::channels::Error::Native(
                    ae_execution::channels::NativeFailure::ForceProgressCatch(state),
                ),
            )),
        ))
    }

    #[test]
    fn original_force_progress_wire_diagnostics_match_complete_native_responses() {
        let cases = NATIVE["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 39);
        for row in cases {
            let error = failure(hex::decode(row["caught_state"].as_str().unwrap()).unwrap());
            let actual = super::super::reason(&error, Default::default()).unwrap();
            let expected = row["formatted_reason"].as_str().unwrap();
            if actual != expected {
                let offset = actual
                    .bytes()
                    .zip(expected.bytes())
                    .position(|(a, b)| a != b)
                    .unwrap_or(actual.len().min(expected.len()));
                panic!(
                    "{}: mismatch at {offset}, lengths {}/{}, actual {:?}, expected {:?}",
                    row["input"],
                    actual.len(),
                    expected.len(),
                    &actual.as_bytes()[offset.saturating_sub(30)..actual.len().min(offset + 100)],
                    &expected.as_bytes()
                        [offset.saturating_sub(30)..expected.len().min(offset + 100)]
                );
            }
        }
    }

    #[test]
    fn force_progress_diagnostics_respect_rendering_budgets_without_replacing_the_reason() {
        let row = &NATIVE["cases"][0];
        let state = hex::decode(row["caught_state"].as_str().unwrap()).unwrap();
        let bytes = state.len();
        let error = failure(state);
        for limits in [
            ae_vm_fate::Limits {
                max_bytes: bytes - 1,
                ..Default::default()
            },
            ae_vm_fate::Limits {
                max_nodes: 1,
                ..Default::default()
            },
            ae_vm_fate::Limits {
                max_depth: 1,
                ..Default::default()
            },
        ] {
            assert!(
                matches!(super::super::reason(&error, limits), Err(Error::Capacity)),
                "{limits:?}"
            );
        }
        assert_eq!(
            super::super::reason(&error, Default::default()).unwrap(),
            row["formatted_reason"]
        );
    }
}
