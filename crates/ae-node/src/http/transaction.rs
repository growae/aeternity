// aetx / aetx_sign and transaction for_client callbacks, aeternity fa2a6d7.
// Copyright (c) 2017-2026, Aeternity developers. ISC: repository LICENSE.
use ae_codec::api::{self, ApiType};
use ae_tx::{SignedTransaction, Transaction, TransactionKind, TransactionRef, Wrapper};
use ae_types::{Hash256, Id, Signature, Unsigned};
use num_bigint::BigUint;
use serde_json::{Map, Value};
use std::cell::{Cell, OnceCell};

pub mod calls;
mod channels;
mod leaf;
mod pending;
pub(super) use pending::{PendingPage, pending_list};

// Operational rendering limits; these do not change transaction validity.
// JSON credit conservatively charges escaped text, keys and value overhead.
// It is not an exact allocator-byte measurement. Work credit also charges
// quadratic base58/integer conversions and repeated wrapper encoding.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub layers: usize,
    pub json_bytes: usize,
    pub work_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            layers: 64,
            json_bytes: 64 << 20,
            work_bytes: 256 << 20,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    ResourceLimit,
    InvalidInfo,
    State(ae_state::transport::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
#[derive(Debug, Clone, Copy)]
pub enum Location {
    Inner,
    Pending,
    Mined { height: u64, block: Hash256 },
}

#[derive(Default)]
struct PendingBudget {
    remaining: Cell<usize>,
    escape_bytes: Cell<usize>,
    unused_growth: Cell<usize>,
    peak_row_work: Cell<usize>,
}

struct Budget {
    json: Cell<usize>,
    work: Cell<usize>,
    pending: Option<PendingBudget>,
}
impl Budget {
    fn strict(json: usize, work: usize) -> Self {
        Self {
            json: Cell::new(json),
            work: Cell::new(work),
            pending: None,
        }
    }
    fn new(tx: TransactionRef<'_>, limits: Limits) -> Result<Self, Error> {
        let b = Self::strict(limits.json_bytes, limits.work_bytes);
        b.input(tx, limits)?;
        Ok(b)
    }
    fn input(&self, tx: TransactionRef<'_>, limits: Limits) -> Result<(), Error> {
        // serde_json Value serialization and destruction recurse. Bound that
        // depth even when callers request a larger local wrapper allowance.
        if tx.layers().len() > limits.layers.min(256) {
            return Err(Error::ResourceLimit);
        }
        self.work(tx.leaf().wire_size())?;
        for layer in tx.layers() {
            self.work(layer.wire_size())?;
        }
        Ok(())
    }
    fn take(credit: &Cell<usize>, n: usize) -> Result<(), Error> {
        credit.set(credit.get().checked_sub(n).ok_or(Error::ResourceLimit)?);
        Ok(())
    }
    fn work(&self, n: usize) -> Result<(), Error> {
        if let Some(pending) = &self.pending {
            Self::take(&pending.remaining, n)?;
        }
        Self::take(&self.work, n)
    }
    fn charge(&self, n: usize) -> Result<(), Error> {
        if let Some(pending) = &self.pending {
            // Account for tree storage and growth before allocating a field.
            let cost = n.checked_mul(2).ok_or(Error::ResourceLimit)?;
            Self::take(&pending.remaining, cost)?;
        }
        Self::take(&self.json, n)
    }
    // These finalized strings are moved into the Value tree and never
    // modified by integer conversion. Only their measured spare growth
    // allowance can cover JSON escapes, never per-field metadata credit.
    fn finalized(&self, text: String, width: usize) -> Value {
        if let Some(pending) = &self.pending {
            let charged = width.min(text.len());
            let unused = charged.saturating_mul(2).saturating_sub(text.capacity());
            pending
                .unused_growth
                .set(pending.unused_growth.get().saturating_add(unused));
        }
        Value::String(text)
    }
    fn string(&self, raw: &[u8]) -> Result<Value, Error> {
        self.work(raw.len())?;
        // Keep the small field allowance. For large fields the width pass
        // measures both retained UTF-8 and expansion in the output buffer.
        if raw.len() <= 64 {
            self.charge(raw.len() * 6 + 64)?;
            return Ok(Value::String(super::text::binary(raw)));
        }
        self.work(raw.len())?;
        let (text, extra) = super::text::json_widths(raw);
        let width = if let Some(pending) = &self.pending {
            let escapes = &pending.escape_bytes;
            escapes.set(
                escapes
                    .get()
                    .checked_add(extra)
                    .ok_or(Error::ResourceLimit)?,
            );
            text
        } else {
            text.saturating_add(extra)
        };
        self.charge(width.saturating_add(64))?;
        // Normalization has finished. The immutable string has a known
        // capacity before we start the next field. Return only its unused
        // growth allowance now, without also adding it to unused_growth
        // for the final output pass. Keep metadata and work fully charged.
        let value = super::text::binary_sized(raw, text);
        if let Some(pending) = &self.pending {
            let saved = text.saturating_mul(2).saturating_sub(value.capacity());
            pending
                .remaining
                .set(pending.remaining.get().saturating_add(saved));
        }
        Ok(Value::String(value))
    }
    fn number_cost(&self, width: usize) -> Result<(), Error> {
        self.charge(width.saturating_mul(3).saturating_add(64))?;
        self.work(width.saturating_mul(width))
    }
    fn number(&self, n: &Unsigned) -> Result<Value, Error> {
        self.number_cost(n.as_bytes().len())?;
        if let Ok(value) = n.to_u64() {
            return Ok(Value::from(value));
        }
        let decimal = BigUint::from_bytes_be(n.as_bytes()).to_str_radix(10);
        Ok(serde_json::from_str(&decimal).expect("unsigned integer JSON"))
    }
    fn encoded_cost(&self, kind: ApiType, bytes: &[u8]) -> Result<usize, Error> {
        let size = bytes.len();
        let checked = size.saturating_add(4);
        let mut width = size.saturating_mul(2);
        let work = if kind.is_base64() {
            // The payload and encoded_tx may both carry the same large bytes.
            // Charge each padded Base64 body including its checksum. Keep the
            // existing small-value allowance when the fixed margin covers it.
            width = width.min(checked.div_ceil(3).saturating_mul(4));
            size
        } else {
            checked.saturating_pow(2)
        };
        self.charge(width.saturating_add(128))?;
        self.work(work)?;
        Ok(width)
    }
    fn encoded(&self, kind: ApiType, bytes: &[u8]) -> Result<Value, Error> {
        let width = self.encoded_cost(kind, bytes)?;
        Ok(self.finalized(api::encode(kind, bytes), width))
    }
    fn id(&self, id: Id) -> Result<Value, Error> {
        self.charge(160)?;
        self.work(36 * 36)?;
        Ok(Value::String(api::encode_id(id)))
    }
    fn array<T>(
        &self,
        values: impl IntoIterator<Item = T>,
        mut f: impl FnMut(T) -> Result<Value, Error>,
    ) -> Result<Value, Error> {
        self.charge(64)?;
        let mut out = Vec::new();
        for value in values {
            out.push(f(value)?);
        }
        Ok(Value::Array(out))
    }
    fn signatures(&self, values: &[Signature]) -> Result<Value, Error> {
        self.array(values, |s| self.encoded(ApiType::Signature, s.as_ref()))
    }
}
struct Object<'a> {
    budget: &'a Budget,
    fields: Map<String, Value>,
}
impl<'a> Object<'a> {
    fn new(budget: &'a Budget) -> Result<Self, Error> {
        budget.charge(64)?;
        Ok(Self {
            budget,
            fields: Map::new(),
        })
    }
    fn insert(&mut self, key: &str, value: Value) -> Result<(), Error> {
        self.budget
            .charge(key.len().saturating_mul(6).saturating_add(64))?;
        self.fields.insert(key.into(), value);
        Ok(())
    }
    fn raw(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.insert(key, self.budget.string(bytes)?)
    }
    fn text(&mut self, key: &str, text: &str) -> Result<(), Error> {
        self.raw(key, text.as_bytes())
    }
    fn number(&mut self, key: &str, n: &Unsigned) -> Result<(), Error> {
        self.insert(key, self.budget.number(n)?)
    }
    fn small(&mut self, key: &str, n: u64) -> Result<(), Error> {
        // Unsigned encodes zero with one byte and omits leading zeroes.
        let width = n.max(1).ilog2() as usize / 8 + 1;
        self.budget.number_cost(width)?;
        self.insert(key, Value::from(n))
    }
    fn encoded(&mut self, key: &str, kind: ApiType, bytes: &[u8]) -> Result<(), Error> {
        self.insert(key, self.budget.encoded(kind, bytes)?)
    }
    fn id(&mut self, key: &str, id: Id) -> Result<(), Error> {
        self.insert(key, self.budget.id(id)?)
    }
    fn ttl(&mut self, n: &Unsigned) -> Result<(), Error> {
        if n != &0.into() {
            self.number("ttl", n)?;
        }
        Ok(())
    }
    fn finish(self) -> Value {
        Value::Object(self.fields)
    }
}

pub fn unsigned(tx: TransactionRef<'_>, limits: Limits) -> Result<Value, Error> {
    unsigned_with(tx, &Budget::new(tx, limits)?)
}
fn signed_inner(
    value: Value,
    kind: TransactionKind,
    signatures: &[Signature],
    budget: &Budget,
) -> Result<Value, Error> {
    let mut out = Object::new(budget)?;
    out.insert("tx", value)?;
    if kind != TransactionKind::GaMeta {
        out.insert("signatures", budget.signatures(signatures)?)?;
    }
    Ok(out.finish())
}
fn unsigned_with(tx: TransactionRef<'_>, budget: &Budget) -> Result<Value, Error> {
    let mut value = leaf::render(tx.leaf(), budget)?;
    let mut kind = tx.leaf().kind();
    // Build from the inside out without recursive transaction traversal.
    for layer in tx.layers() {
        let inner = signed_inner(value, kind, layer.inner_signatures(), budget)?;
        let mut out = Object::new(budget)?;
        match layer.wrapper() {
            Wrapper::GaMeta(m) => {
                out.text("type", "GAMetaTx")?;
                out.small("version", if m.ttl.is_some() { 1 } else { 2 })?;
                out.encoded("ga_id", ApiType::AccountPubkey, m.account.as_ref())?;
                out.encoded("auth_data", ApiType::ContractBytearray, &m.auth_data)?;
                out.number("abi_version", &m.abi_version)?;
                out.number("fee", &m.fee)?;
                out.number("gas", &m.gas)?;
                out.number("gas_price", &m.gas_price)?;
                if let Some(ttl) = &m.ttl {
                    out.ttl(ttl)?;
                }
            }
            Wrapper::PayingFor(p) => {
                out.text("type", "PayingForTx")?;
                out.small("version", 1)?;
                out.encoded("payer_id", ApiType::AccountPubkey, p.payer.as_ref())?;
                out.number("nonce", &p.nonce)?;
                out.number("fee", &p.fee)?;
            }
        }
        out.insert("tx", inner)?;
        kind = layer.wrapper().kind();
        value = out.finish();
    }
    Ok(value)
}
pub fn signed(
    tx: &SignedTransaction<Transaction>,
    location: Location,
    limits: Limits,
) -> Result<Value, Error> {
    signed_with(
        tx,
        location,
        &Budget::new(tx.transaction().view(), limits)?,
        None,
    )
}
pub(super) fn list<T: std::borrow::Borrow<SignedTransaction<Transaction>>>(
    txs: &[T],
    location: Location,
    limits: Limits,
) -> Result<Value, Error> {
    let budget = Budget::strict(limits.json_bytes, limits.work_bytes);
    list_with(txs, location, limits, &budget)
}

fn list_with<T: std::borrow::Borrow<SignedTransaction<Transaction>>>(
    txs: &[T],
    location: Location,
    limits: Limits,
    budget: &Budget,
) -> Result<Value, Error> {
    // All mined entries in this response refer to the same microblock.
    let block_hash = (txs.len() > 1).then(OnceCell::new);
    let mut out = Object::new(budget)?;
    out.insert(
        "transactions",
        budget.array(txs, |tx| {
            let tx = tx.borrow();
            let before = budget.work.get();
            budget.input(tx.transaction().view(), limits)?;
            let row = signed_with(tx, location, budget, block_hash.as_ref())?;
            if let Some(pending) = &budget.pending {
                let work = before - budget.work.get();
                pending
                    .peak_row_work
                    .set(pending.peak_row_work.get().max(work));
            }
            Ok(row)
        })?,
    )?;
    Ok(out.finish())
}
fn signed_with(
    tx: &SignedTransaction<Transaction>,
    location: Location,
    budget: &Budget,
    block_hash: Option<&OnceCell<String>>,
) -> Result<Value, Error> {
    let view = tx.transaction().view();
    let value = unsigned_with(view, budget)?;
    let Value::Object(fields) = signed_inner(value, view.kind(), tx.signatures(), budget)? else {
        unreachable!()
    };
    if matches!(location, Location::Inner) {
        return Ok(Value::Object(fields));
    }
    budget.work(tx.signatures().len().saturating_mul(80))?;
    let bytes = tx.encode();
    budget.work(bytes.len())?;
    let mut out = Object { budget, fields };
    match location {
        Location::Pending => {
            budget.charge(64)?;
            out.insert("block_height", Value::from(-1))?;
            out.text("block_hash", "none")?;
        }
        Location::Mined { height, block } => {
            out.small("block_height", height)?;
            // Preserve the same JSON and work limits per item on cache hits.
            let kind = ApiType::MicroBlockHash;
            budget.encoded_cost(kind, block.as_ref())?;
            let encode = || api::encode(kind, block.as_ref());
            let hash = match block_hash {
                Some(cache) => cache.get_or_init(encode).clone(),
                None => encode(),
            };
            out.insert("block_hash", Value::String(hash))?;
        }
        Location::Inner => unreachable!(),
    }
    out.encoded(
        "hash",
        ApiType::TxHash,
        ae_crypto::blake2b_256(&bytes).as_ref(),
    )?;
    out.encoded("encoded_tx", ApiType::Transaction, &bytes)?;
    Ok(out.finish())
}

#[cfg(test)]
mod tests;
