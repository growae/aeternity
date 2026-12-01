// aehttp_dispatch_int and aehttp_helpers, aeternity fa2a6d7. ISC: LICENSE.
mod budget;
mod operations;
mod paying;
pub use paying::{Authentication, build_paying_for};
pub mod schema;
pub(crate) mod service;
mod stages;
#[cfg(test)]
mod tests;
mod wire;
use ae_codec::{
    api::{self, ApiType},
    object::{FieldType, Value as Wire},
};
use ae_tx::{TransactionKind, WireTransaction};
use ae_types::{AccountPublicKey, Id, IdTag, Unsigned};
use ae_vm_fate::{
    maps::{MapOrder, Traversal},
    value::Value as Fate,
};
use budget::Budget;
use num_bigint::{BigInt, Sign};
pub use operations::Operation;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug)]
pub enum SourceError<E> {
    Native,
    Capacity,
    Operational(E),
}
// Each top_state call selects the current top independently, like the original
// helpers. A named contract performs two selections. Implementations retain the
// selected state only for that lookup and must not submit or mutate transactions.
pub trait Source {
    type Error;
    type State;
    fn nonce(&mut self, account: [u8; 32]) -> Result<Option<Unsigned>, SourceError<Self::Error>>;
    fn top_state(&mut self) -> Result<Self::State, SourceError<Self::Error>>;
    fn resolve_contract(
        &mut self,
        state: &Self::State,
        name: [u8; 32],
    ) -> Result<Option<Id>, SourceError<Self::Error>>;
    fn contract_code_exists(
        &mut self,
        state: &Self::State,
        contract: [u8; 32],
    ) -> Result<bool, SourceError<Self::Error>>;
    fn oracle_exists(
        &mut self,
        state: &Self::State,
        oracle: [u8; 32],
    ) -> Result<bool, SourceError<Self::Error>>;
    fn query_exists(
        &mut self,
        state: &Self::State,
        oracle: [u8; 32],
        query: [u8; 32],
    ) -> Result<bool, SourceError<Self::Error>>;
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub input_bytes: usize,
    pub items: usize,
    // Recursion is additionally capped at 256 even for a larger caller limit.
    pub depth: usize,
    pub key_bytes: usize,
    pub number_chars: usize,
    pub base58_bytes: usize,
    // Complete JSON response size, including API encoding and contract ID.
    pub output_bytes: usize,
    pub work_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            input_bytes: 1 << 20,
            items: 16_384,
            depth: 64,
            key_bytes: 256,
            number_chars: 4096,
            base58_bytes: 4096,
            output_bytes: 2 << 20,
            work_bytes: 64 << 20,
        }
    }
}
pub struct Config<'a, O> {
    // Explicit runtime atom profile; arbitrary request strings never extend it.
    pub existing_keys: &'a BTreeSet<String>,
    pub order: &'a O,
    pub limits: Limits,
}
#[derive(Debug)]
pub enum Error<E> {
    Rejected { code: u16, reason: String },
    Capacity,
    Source(E),
    MapOrder(ae_vm_fate::Error),
    InvalidOrder,
}
fn reject<E>(code: u16, reason: impl Into<String>) -> Error<E> {
    Error::Rejected {
        code,
        reason: reason.into(),
    }
}
fn internal<E>() -> Error<E> {
    reject(500, "Internal server error")
}
fn source<E>(e: SourceError<E>) -> Error<E> {
    match e {
        SourceError::Native => internal(),
        SourceError::Capacity => Error::Capacity,
        SourceError::Operational(e) => Error::Source(e),
    }
}

// Schema validation and HTTP authorization/admission belong to the caller.
// This mirrors the internal construction helpers, including invalid unsigned
// transactions that the consensus validation layer would later reject.
pub fn build<S: Source, O: MapOrder>(
    operation: Operation,
    input: &Value,
    source: &mut S,
    config: &Config<'_, O>,
) -> Result<Value, Error<S::Error>> {
    prepare(operation, input, &BTreeSet::new(), source, config)
}
fn prepare<S: Source, O: MapOrder>(
    operation: Operation,
    input: &Value,
    undefined: &BTreeSet<String>,
    source: &mut S,
    config: &Config<'_, O>,
) -> Result<Value, Error<S::Error>> {
    prepare_budget(
        operation,
        input,
        undefined,
        source,
        config,
        Budget::new(config.limits),
    )
    .map(|(value, _)| value)
}
fn prepare_budget<S: Source, O: MapOrder>(
    operation: Operation,
    input: &Value,
    undefined: &BTreeSet<String>,
    source: &mut S,
    config: &Config<'_, O>,
    mut budget: Budget,
) -> Result<(Value, Budget), Error<S::Error>> {
    budget.input(input, 0)?;
    let input = input.as_object().ok_or_else(internal)?;
    budget.keys(input, config)?;
    let mut builder = Builder {
        input,
        undefined,
        data: BTreeMap::new(),
        budget,
    };
    for step in operation.steps() {
        builder.step(step, source)?;
    }
    builder.finish(operation)
}
enum DefaultValue {
    Omit,
    Zero,
}
enum Decode {
    Id(&'static [IdTag]),
    Bytes(ApiType),
}
enum Step {
    Required(&'static [&'static str]),
    Optional(&'static str, DefaultValue),
    Decode(&'static [(&'static str, Decode)]),
    OptionalDecode(&'static str, ApiType),
    Conditional(&'static [&'static str], ApiType),
    Integers(&'static [&'static str]),
    Bytes(&'static [&'static str]),
    Nonce(&'static str),
    Contract(&'static str),
    Pointers(&'static str),
    Name(&'static str),
    Delegates(&'static str),
    Poi(&'static str),
    Ttl(&'static str, bool),
    Oracle(&'static str),
    OracleQuery(&'static str, &'static str),
}
enum Field<'a> {
    Raw(&'a Value),
    Integer(BigInt),
    Wire(Wire),
    Ttl(u64, &'a Value),
    Split(Vec<Wire>, Vec<Wire>),
}
struct Builder<'a> {
    input: &'a Map<String, Value>,
    undefined: &'a BTreeSet<String>,
    data: BTreeMap<&'static str, Field<'a>>,
    budget: Budget,
}
impl<'a> Builder<'a> {
    fn raw<E>(&self, key: &str) -> Result<&'a Value, Error<E>> {
        match self.data.get(key) {
            Some(Field::Raw(v)) => Ok(v),
            _ => Err(internal()),
        }
    }
    fn id<E>(&self, key: &str) -> Result<Id, Error<E>> {
        match self.data.get(key) {
            Some(Field::Wire(Wire::Id(id))) => Ok(*id),
            _ => Err(internal()),
        }
    }
    fn bytes<E>(&self, key: &str) -> Result<&[u8], Error<E>> {
        match self.data.get(key) {
            Some(Field::Wire(Wire::Binary(b))) => Ok(b),
            _ => Err(internal()),
        }
    }
    fn absent(&self, key: &str) -> bool {
        self.undefined.contains(key) || !self.input.contains_key(key)
    }
}
