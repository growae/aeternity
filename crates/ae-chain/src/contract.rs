// aec_chain contract queries and aehttp_helpers:get_poi, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::repository::{self as repo, Read, Record, View, point};
use ae_codec::rlp;
use ae_state::{
    contracts::{Code, Contract, Contracts},
    transport::{self, Proofs},
};
use ae_trie::{Nibbles, Value};
use ae_types::IdTag;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Metadata,
    Code,
    Proof,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Metadata(Contract),
    Code(Vec<u8>),
    Proof(Vec<u8>),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    NotPresent,
    AccountNotPresent,
    Cancelled,
    NoStateTrees,
    InvalidObject,
    ResourceLimit,
    Backend(repo::Error),
}
impl From<repo::Error> for Error {
    fn from(e: repo::Error) -> Self {
        match e {
            repo::Error::ResourceLimit
            | repo::Error::Trie(ae_trie::Error::ResourceLimit)
            | repo::Error::Trie(ae_trie::Error::Decode(rlp::DecodeError::ResourceLimit)) => {
                Self::ResourceLimit
            }
            e => Self::Backend(e),
        }
    }
}
impl From<ae_state::contracts::Error> for Error {
    fn from(e: ae_state::contracts::Error) -> Self {
        use ae_state::contracts::Error as E;
        match e {
            E::Tree(e) => repo::Error::Trie(e).into(),
            E::ResourceLimit
            | E::Object(ae_codec::object::ObjectError::Rlp(rlp::DecodeError::ResourceLimit)) => {
                Self::ResourceLimit
            }
            _ => Self::InvalidObject,
        }
    }
}
impl From<transport::Error> for Error {
    fn from(e: transport::Error) -> Self {
        match e {
            transport::Error::ResourceLimit => Self::ResourceLimit,
            transport::Error::Contract(e) => e.into(),
            transport::Error::Tree(e) => repo::Error::Trie(e).into(),
            _ => Self::InvalidObject,
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub proof: transport::Limits,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            reads: point::Limits {
                read_bytes: 16 << 20,
                ..Default::default()
            },
            proof: transport::Limits {
                max_input_bytes: 8 << 20,
                max_items: 65_536,
                max_depth: 64,
                max_entries: 65_536,
                max_key_bytes: 256,
                max_work_bytes: 32 << 20,
            },
        }
    }
}
impl Limits {
    pub fn for_kind(kind: Kind) -> Self {
        let mut limits = Self::default();
        if kind == Kind::Proof {
            // A single Lima store at 324380 required 329,505 reads. The
            // full proof and its sorted node index have independent caps.
            limits.reads.reads = 352 * 1024;
            limits.reads.read_bytes = 48 << 20;
            limits.proof.max_input_bytes = 48 << 20;
            limits.proof.max_entries = 384 * 1024;
            limits.proof.max_items = 4 << 20;
            // Store verification accounts for every visited node in its
            // field and encoded forms, plus both copies of the contents.
            // This is cumulative work, separate from snapshot read bytes.
            limits.proof.max_work_bytes = 4 * limits.proof.max_input_bytes;
            // FATE store suffixes include serialized map keys. A mainnet
            // proof at 322935 contains a 734-byte suffix.
            limits.proof.max_key_bytes = 4 << 10;
        }
        limits
    }
}
// Large proofs walk hundreds of thousands of store nodes. Stop before
// the next backend read if the request was dropped during traversal.
#[derive(Clone)]
struct ProofSource<'a, S> {
    inner: &'a point::Meter<S>,
    cancelled: &'a dyn Fn() -> bool,
}
impl<S: Read> ae_trie::NodeReader for ProofSource<'_, S> {
    fn node(&self, hash: &ae_types::Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        if (self.cancelled)() {
            return Err(ae_trie::Error::ResourceLimit);
        }
        self.inner.node(hash)
    }
    fn decode_limits(&self) -> rlp::DecodeLimits {
        self.inner.decode_limits()
    }
}
pub struct Reader<S> {
    view: View<point::Meter<S>>,
    limits: Limits,
}
impl<S: Read> Reader<S> {
    pub fn new(view: &View<S>, limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            view: point::view(view, limits.reads)?,
            limits,
        })
    }
    fn check_value(&self, bytes: &[u8]) -> Result<(), Error> {
        rlp::decode_with_limits(
            bytes,
            rlp::DecodeLimits {
                max_input_bytes: self
                    .limits
                    .reads
                    .value_bytes
                    .min(self.limits.reads.rlp.max_input_bytes),
                ..self.limits.reads.rlp
            },
        )
        .map_err(|e| Error::from(repo::Error::Trie(e.into())))?;
        Ok(())
    }
    fn contract(
        &self,
        tree: &Contracts<point::Meter<S>>,
        key: [u8; 32],
    ) -> Result<Contract, Error> {
        let bytes = match tree
            .tree()
            .get(&Nibbles::from_bytes(&key))
            .map_err(repo::Error::from)?
        {
            Some(Value::Bytes(bytes)) => bytes,
            None => return Err(Error::NotPresent),
            _ => return Err(Error::InvalidObject),
        };
        self.check_value(&bytes)?;
        let contract = Contract::deserialize(key, &bytes)?;
        // Native get_contract opens a lazy store even for metadata/code.
        // A missing store is not the same as a missing contract record.
        let store = tree.read_store(key)?;
        contract.validate_writes(store.write_cache())?;
        Ok(contract)
    }
    pub fn query(&self, key: [u8; 32], kind: Kind) -> Result<Reply, Error> {
        self.query_with_cancel(key, kind, || false)
    }
    pub fn query_with_cancel(
        &self,
        key: [u8; 32],
        kind: Kind,
        cancelled: impl Fn() -> bool,
    ) -> Result<Reply, Error> {
        if cancelled() {
            return Err(Error::Cancelled);
        }
        let top = self.view.status().tip.ok_or(Error::NoStateTrees)?;
        let raw = self
            .view
            .source()
            .get(&repo::key(repo::RECORDS, top.0))?
            .ok_or(Error::NoStateTrees)?;
        self.check_value(&raw)?;
        let record = Record::decode(&raw)?;
        let header = self.view.require_header(top)?;
        if record.roots.state.hash().0 != header.common().state_hash {
            return Err(repo::Error::Corrupt("contract state binding").into());
        }
        if kind == Kind::Proof {
            let source = ProofSource {
                inner: self.view.source(),
                cancelled: &cancelled,
            };
            let result = Contracts::from_root(record.roots.state.contracts, source)
                .map_err(transport::Error::from)
                .and_then(|tree| {
                    Proofs::encode_contract(&record.roots.state, key, &tree, self.limits.proof)
                });
            if cancelled() {
                return Err(Error::Cancelled);
            }
            return result.map(Reply::Proof).map_err(|e| match e {
                transport::Error::NotPresent => Error::NotPresent,
                transport::Error::EmptyAccountsProof => Error::AccountNotPresent,
                e => e.into(),
            });
        }
        let tree = Contracts::from_root(record.roots.state.contracts, self.view.source().clone())?;
        let contract = self.contract(&tree, key)?;
        if kind == Kind::Metadata {
            return Ok(Reply::Metadata(contract));
        }
        let code = match contract.code {
            Code::Inline(code) => code,
            Code::Reference(reference) if reference.tag == IdTag::Contract => {
                let reference = self.contract(&tree, reference.value).map_err(|e| match e {
                    Error::NotPresent => Error::InvalidObject,
                    e => e,
                })?;
                match reference.code {
                    Code::Inline(code) => code,
                    Code::Reference(_) => return Err(Error::InvalidObject),
                }
            }
            _ => return Err(Error::InvalidObject),
        };
        Ok(Reply::Code(code))
    }
}

#[cfg(test)]
mod tests;
