#![forbid(unsafe_code)]
// Aeternity fa2a6d7, aeu_mp_trees.erl. Extensions always reference hashes;
// branch children inline RLP shorter than 32 bytes as byte strings.
// Copyright (c) 2017, aeternity developers. ISC notice in repository LICENSE.
use ae_codec::rlp::{self, Rlp};
use ae_crypto::blake2b_256;
use ae_types::Hash256;
use std::{collections::BTreeMap, fmt, sync::Arc};

mod overlay;
pub mod scan;
pub mod sync;
mod traversal;
pub use overlay::{Overlay, OverlayLimits};
pub use traversal::{IteratorOptions, OwnedReadView, ReadView, TrieIterator, transaction_root};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    EmptyKey,
    InvalidNibble,
    InvalidPath,
    InvalidNode,
    InvalidReference,
    MissingNode(Hash256),
    HashMismatch(Hash256),
    Backend(String),
    ResourceLimit,
    Decode(rlp::DecodeError),
    WrongValue,
    NoSuchSubtree,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
impl From<rlp::DecodeError> for Error {
    fn from(e: rlp::DecodeError) -> Self {
        Self::Decode(e)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Nibbles(Vec<u8>);
impl Nibbles {
    pub fn new(nibbles: Vec<u8>) -> Result<Self, Error> {
        if nibbles.iter().any(|n| *n > 15) {
            return Err(Error::InvalidNibble);
        }
        Ok(Self(nibbles))
    }
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self(bytes.iter().flat_map(|b| [b >> 4, b & 15]).collect())
    }
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Bytes(Vec<u8>),
    List(Vec<Value>),
}
impl Value {
    pub fn empty() -> Self {
        Self::Bytes(Vec::new())
    }
    pub fn is_empty(&self) -> bool {
        matches!(self,Self::Bytes(b) if b.is_empty())
    }
    pub fn encode(&self) -> Vec<u8> {
        rlp::encode(&self.borrowed())
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        Ok(Self::from_rlp(&rlp::decode(bytes)?))
    }
    pub fn from_rlp(node: &Rlp<'_>) -> Self {
        match node {
            Rlp::Bytes(b) => Self::Bytes(b.to_vec()),
            Rlp::List(items) => Self::List(items.iter().map(Self::from_rlp).collect()),
        }
    }
    fn borrowed(&self) -> Rlp<'_> {
        match self {
            Self::Bytes(b) => Rlp::Bytes(b),
            Self::List(items) => Rlp::List(items.iter().map(Self::borrowed).collect()),
        }
    }
}

pub trait NodeReader {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error>;
    // Historical contract PoI store traversal reads supplied nodes without
    // rechecking their hashes. Normal state backends keep this enabled.
    fn verify_node_hashes(&self) -> bool {
        true
    }
    fn decode_limits(&self) -> rlp::DecodeLimits {
        rlp::DecodeLimits::default()
    }
}
pub trait NodeWriter: NodeReader {
    fn put_node(&mut self, hash: Hash256, bytes: Vec<u8>) -> Result<(), Error>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemoryStore {
    // A state view may share the same store across all eight tries.
    // Copy its nodes only when a snapshot first diverges.
    nodes: Arc<BTreeMap<Hash256, Vec<u8>>>,
}
impl MemoryStore {
    pub fn nodes(&self) -> &BTreeMap<Hash256, Vec<u8>> {
        &self.nodes
    }
}
impl NodeReader for MemoryStore {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.nodes.get(hash).cloned())
    }
}
impl NodeWriter for MemoryStore {
    fn put_node(&mut self, hash: Hash256, bytes: Vec<u8>) -> Result<(), Error> {
        if blake2b_256(&bytes) != hash {
            return Err(Error::HashMismatch(hash));
        }
        if let Some(nodes) = Arc::get_mut(&mut self.nodes) {
            nodes.insert(hash, bytes);
        } else if self.nodes.get(&hash) != Some(&bytes) {
            Arc::make_mut(&mut self.nodes).insert(hash, bytes);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reference {
    Empty,
    Inline(Vec<u8>),
    Hash(Hash256),
}
impl Reference {
    fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        match bytes.len() {
            0 => Ok(Self::Empty),
            1..=31 => Ok(Self::Inline(bytes.to_vec())),
            32 => Ok(Self::Hash(Hash256(
                bytes.try_into().expect("length checked"),
            ))),
            _ => Err(Error::InvalidReference),
        }
    }
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Empty => &[],
            Self::Inline(b) => b,
            Self::Hash(h) => h.as_ref(),
        }
    }
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

#[derive(Debug, Clone)]
enum Node {
    Empty,
    Leaf {
        path: Vec<u8>,
        value: Value,
    },
    Extension {
        path: Vec<u8>,
        child: Hash256,
    },
    Branch {
        children: Box<[Reference; 16]>,
        value: Value,
    },
}

pub fn compact_path(path: &Nibbles, leaf: bool) -> Vec<u8> {
    pack_path(path.as_slice(), leaf)
}
fn pack_path(path: &[u8], leaf: bool) -> Vec<u8> {
    let odd = path.len() % 2 == 1;
    let mut out = Vec::with_capacity(1 + path.len() / 2);
    out.push((u8::from(leaf) * 2 + u8::from(odd)) << 4 | if odd { path[0] } else { 0 });
    for pair in path[usize::from(odd)..].chunks_exact(2) {
        out.push((pair[0] << 4) | pair[1]);
    }
    out
}
pub fn decode_compact_path(bytes: &[u8]) -> Result<(Nibbles, bool), Error> {
    let first = *bytes.first().ok_or(Error::InvalidPath)?;
    let flag = first >> 4;
    if flag > 3 || (flag % 2 == 0 && first & 15 != 0) {
        return Err(Error::InvalidPath);
    }
    let mut path = Vec::with_capacity((bytes.len() - 1) * 2 + usize::from(flag % 2));
    if flag % 2 == 1 {
        path.push(first & 15);
    }
    for byte in &bytes[1..] {
        path.extend([byte >> 4, byte & 15]);
    }
    Ok((Nibbles(path), flag >= 2))
}

fn read_node<S: NodeReader>(reference: &Reference, store: &S) -> Result<Node, Error> {
    read_node_with(reference, store, |_, _| {})
}

fn read_node_with<S: NodeReader>(
    reference: &Reference,
    store: &S,
    capture: impl FnOnce(Hash256, Vec<u8>),
) -> Result<Node, Error> {
    match reference {
        Reference::Empty => Ok(Node::Empty),
        Reference::Inline(b) => decode_node(b, store.decode_limits()),
        Reference::Hash(hash) => {
            let bytes = store.node(hash)?.ok_or(Error::MissingNode(*hash))?;
            if store.verify_node_hashes() && blake2b_256(&bytes) != *hash {
                return Err(Error::HashMismatch(*hash));
            }
            let node = decode_node(&bytes, store.decode_limits())?;
            capture(*hash, bytes);
            Ok(node)
        }
    }
}

fn decode_node(raw: &[u8], limits: rlp::DecodeLimits) -> Result<Node, Error> {
    let Rlp::List(items) = rlp::decode_with_limits(raw, limits)? else {
        return Err(Error::InvalidNode);
    };
    match items.as_slice() {
        [Rlp::Bytes(compact), value] => {
            let (path, leaf) = decode_compact_path(compact)?;
            if leaf {
                let value = Value::from_rlp(value);
                if value.is_empty() {
                    return Err(Error::InvalidNode);
                }
                Ok(Node::Leaf {
                    path: path.0,
                    value,
                })
            } else {
                if path.0.is_empty() {
                    return Err(Error::InvalidPath);
                }
                let Rlp::Bytes(hash) = value else {
                    return Err(Error::InvalidReference);
                };
                let hash = Hash256::try_from(*hash).map_err(|_| Error::InvalidReference)?;
                Ok(Node::Extension {
                    path: path.0,
                    child: hash,
                })
            }
        }
        _ if items.len() == 17 => {
            let mut children = Box::new(std::array::from_fn(|_| Reference::Empty));
            for (child, item) in children.iter_mut().zip(&items[..16]) {
                let Rlp::Bytes(bytes) = item else {
                    return Err(Error::InvalidReference);
                };
                *child = Reference::from_bytes(bytes)?;
            }
            Ok(Node::Branch {
                children,
                value: Value::from_rlp(&items[16]),
            })
        }
        _ => Err(Error::InvalidNode),
    }
}

fn path_bytes(path: &[u8], leaf: bool, value: Rlp<'_>) -> Vec<u8> {
    rlp::encode_list(&[Rlp::Bytes(&pack_path(path, leaf)), value])
}
fn branch_bytes<'a>(children: &'a [Reference; 16], value: Rlp<'a>) -> Vec<u8> {
    // Even inline nodes occupy byte strings. Only slot 16 can hold a list.
    let mut fields = [const { Rlp::Bytes(&[]) }; 17];
    for (field, child) in fields.iter_mut().zip(children) {
        *field = Rlp::Bytes(child.as_bytes());
    }
    fields[16] = value;
    rlp::encode_list(&fields)
}
fn node_bytes(node: &Node) -> Result<Vec<u8>, Error> {
    match node {
        Node::Empty => Err(Error::InvalidNode),
        Node::Leaf { path, value } => Ok(path_bytes(path, true, value.borrowed())),
        Node::Extension { path, child } => Ok(path_bytes(path, false, Rlp::Bytes(child.as_ref()))),
        Node::Branch { children, value } => Ok(branch_bytes(children, value.borrowed())),
    }
}

// Transaction commitments only need the returned reference. Persistent
// updates also emit each hashed node to the caller's store.
impl Reference {
    fn encoded(
        bytes: Vec<u8>,
        emit: &mut impl FnMut(Hash256, Vec<u8>) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        if bytes.len() < 32 {
            return Ok(Self::Inline(bytes));
        }
        let hash = blake2b_256(&bytes);
        emit(hash, bytes)?;
        Ok(Self::Hash(hash))
    }

    fn into_hash(
        self,
        emit: &mut impl FnMut(Hash256, Vec<u8>) -> Result<(), Error>,
    ) -> Result<Hash256, Error> {
        match self {
            Self::Empty => Err(Error::InvalidReference),
            Self::Hash(hash) => Ok(hash),
            Self::Inline(bytes) => {
                let hash = blake2b_256(&bytes);
                emit(hash, bytes)?;
                Ok(hash)
            }
        }
    }
}
fn store_node<S: NodeWriter>(node: Node, store: &mut S) -> Result<Reference, Error> {
    if matches!(node, Node::Empty) {
        return Ok(Reference::Empty);
    }
    Reference::encoded(node_bytes(&node)?, &mut |hash, bytes| {
        store.put_node(hash, bytes)
    })
}
fn force_hash<S: NodeWriter>(reference: Reference, store: &mut S) -> Result<Hash256, Error> {
    reference.into_hash(&mut |hash, bytes| store.put_node(hash, bytes))
}
fn resolve_short<S: NodeReader>(reference: Reference, store: &S) -> Result<Reference, Error> {
    if let Reference::Hash(hash) = reference {
        let node = read_node(&Reference::Hash(hash), store)?;
        let bytes = node_bytes(&node)?;
        if bytes.len() < 32 {
            Ok(Reference::Inline(bytes))
        } else {
            Ok(Reference::Hash(hash))
        }
    } else {
        Ok(reference)
    }
}
fn extension<S: NodeWriter>(
    path: &[u8],
    child: Reference,
    store: &mut S,
) -> Result<Reference, Error> {
    if path.is_empty() {
        return resolve_short(child, store);
    }
    let child = force_hash(child, store)?;
    store_node(
        Node::Extension {
            path: path.to_vec(),
            child,
        },
        store,
    )
}
fn split_branch<S: NodeWriter>(
    prefix: &[u8],
    children: Box<[Reference; 16]>,
    value: Value,
    store: &mut S,
) -> Result<Reference, Error> {
    let branch = store_node(Node::Branch { children, value }, store)?;
    if prefix.is_empty() {
        // A fresh branch already has its canonical inline or hashed form.
        // Only a shortened existing extension may need to recover a short child.
        return Ok(branch);
    }
    extension(prefix, branch, store)
}
fn leaf<S: NodeWriter>(path: &[u8], value: Value, store: &mut S) -> Result<Reference, Error> {
    store_node(
        Node::Leaf {
            path: path.to_vec(),
            value,
        },
        store,
    )
}
fn common(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(a, b)| a == b).count()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    Upsert,
    Insert,
}

// None propagates an unchanged subtree without staging any ancestor writes.
// A deletion that removes the subtree returns Some(Reference::Empty).
fn put<S: NodeWriter>(
    mode: WriteMode,
    reference: &Reference,
    key: &[u8],
    value: Value,
    store: &mut S,
) -> Result<Option<Reference>, Error> {
    match read_node(reference, store)? {
        Node::Empty => leaf(key, value, store).map(Some),
        Node::Leaf { path, value: old } => {
            let n = common(key, &path);
            if n == key.len() && n == path.len() {
                if mode == WriteMode::Insert || value == old {
                    return Ok(None);
                }
                return leaf(key, value, store).map(Some);
            }
            let mut children = Box::new(std::array::from_fn(|_| Reference::Empty));
            let mut branch_value = Value::empty();
            if n == path.len() {
                branch_value = old;
            } else {
                children[usize::from(path[n])] = leaf(&path[n + 1..], old, store)?;
            }
            if n == key.len() {
                branch_value = value;
            } else {
                children[usize::from(key[n])] = leaf(&key[n + 1..], value, store)?;
            }
            split_branch(&key[..n], children, branch_value, store).map(Some)
        }
        Node::Extension { path, child } => {
            let n = common(key, &path);
            if n == path.len() {
                let Some(child) = put(mode, &Reference::Hash(child), &key[n..], value, store)?
                else {
                    return Ok(None);
                };
                return extension(&path, child, store).map(Some);
            }
            let mut children = Box::new(std::array::from_fn(|_| Reference::Empty));
            children[usize::from(path[n])] =
                extension(&path[n + 1..], Reference::Hash(child), store)?;
            let branch_value = if n == key.len() {
                value
            } else {
                children[usize::from(key[n])] = leaf(&key[n + 1..], value, store)?;
                Value::empty()
            };
            split_branch(&key[..n], children, branch_value, store).map(Some)
        }
        Node::Branch {
            mut children,
            value: old,
        } => {
            let value = if let Some((first, rest)) = key.split_first() {
                let slot = &mut children[usize::from(*first)];
                let Some(child) = put(mode, slot, rest, value, store)? else {
                    return Ok(None);
                };
                *slot = child;
                old
            } else if old == value || (mode == WriteMode::Insert && !old.is_empty()) {
                return Ok(None);
            } else {
                value
            };
            store_node(Node::Branch { children, value }, store).map(Some)
        }
    }
}

fn prepend<S: NodeWriter>(
    prefix: &[u8],
    reference: Reference,
    store: &mut S,
) -> Result<Reference, Error> {
    match read_node(&reference, store)? {
        Node::Empty => Ok(Reference::Empty),
        Node::Leaf { path, value } => leaf(&[prefix, &path].concat(), value, store),
        Node::Extension { path, child } => {
            extension(&[prefix, &path].concat(), Reference::Hash(child), store)
        }
        Node::Branch { .. } => extension(prefix, reference, store),
    }
}
fn reduce_branch<S: NodeWriter>(
    children: Box<[Reference; 16]>,
    value: Value,
    store: &mut S,
) -> Result<Reference, Error> {
    let count = children.iter().filter(|r| !r.is_empty()).count() + usize::from(!value.is_empty());
    if count == 0 {
        return Ok(Reference::Empty);
    }
    if count == 1 {
        if !value.is_empty() {
            return leaf(&[], value, store);
        }
        let (index, child) = children
            .iter()
            .enumerate()
            .find(|(_, r)| !r.is_empty())
            .expect("one child");
        return prepend(&[index as u8], child.clone(), store);
    }
    store_node(Node::Branch { children, value }, store)
}
fn delete<S: NodeWriter>(
    reference: &Reference,
    key: &[u8],
    store: &mut S,
) -> Result<Option<Reference>, Error> {
    match read_node(reference, store)? {
        Node::Empty => Ok(None),
        Node::Leaf { path, .. } => Ok((key == path).then_some(Reference::Empty)),
        Node::Extension { path, child } => {
            if !key.starts_with(&path) {
                return Ok(None);
            }
            let Some(child) = delete(&Reference::Hash(child), &key[path.len()..], store)? else {
                return Ok(None);
            };
            prepend(&path, child, store).map(Some)
        }
        Node::Branch {
            mut children,
            mut value,
        } => {
            if let Some((first, rest)) = key.split_first() {
                let slot = &mut children[usize::from(*first)];
                let Some(child) = delete(slot, rest, store)? else {
                    return Ok(None);
                };
                *slot = child;
            } else if value.is_empty() {
                return Ok(None);
            } else {
                value = Value::empty();
            }
            reduce_branch(children, value, store).map(Some)
        }
    }
}

#[derive(Debug, Clone)]
pub struct Trie<S = MemoryStore> {
    root: Option<Hash256>,
    store: S,
}
// Savepoints are valid only in the tree/backend that created them. Rolling
// back changes root publication, not append-only content-addressed writes.
#[derive(Debug, Clone, Copy)]
pub struct Savepoint(Option<Hash256>);
impl Default for Trie<MemoryStore> {
    fn default() -> Self {
        Self::new(MemoryStore::default())
    }
}
impl<S: NodeReader> Trie<S> {
    pub fn new(store: S) -> Self {
        Self { root: None, store }
    }
    pub fn from_root(root: Option<Hash256>, store: S) -> Result<Self, Error> {
        if let Some(hash) = root {
            read_node(&Reference::Hash(hash), &store)?;
        }
        Ok(Self { root, store })
    }
    // Construct a view without reading its root. Every subsequent traversal
    // still verifies nodes through the reader; this does not validate a root.
    pub fn from_root_lazy(root: Option<Hash256>, store: S) -> Self {
        Self { root, store }
    }
    pub fn root_hash(&self) -> Option<Hash256> {
        self.root
    }
    pub fn clear(&mut self) {
        self.root = None;
    }
    pub fn savepoint(&self) -> Savepoint {
        Savepoint(self.root)
    }
    pub fn rollback(&mut self, savepoint: Savepoint) {
        self.root = savepoint.0;
    }
    pub fn store(&self) -> &S {
        &self.store
    }
    pub fn into_store(self) -> S {
        self.store
    }
    fn root_reference(&self) -> Reference {
        self.root.map_or(Reference::Empty, Reference::Hash)
    }
    pub fn get(&self, key: &Nibbles) -> Result<Option<Value>, Error> {
        self.walk(key, None, |_, _| {})
    }

    // Reuse a proven empty prefix across nearby point lookups in one
    // immutable snapshot. Keep no payloads and never walk unrelated branches.
    pub fn lookup_cursor(&self) -> impl FnMut(&Nibbles) -> Result<Option<Value>, Error> + '_ {
        let mut absent = None::<Vec<u8>>;
        move |key| {
            if absent
                .as_ref()
                .is_some_and(|prefix| key.as_slice().starts_with(prefix))
            {
                return Ok(None);
            }
            self.walk(key, None, |remaining, path| {
                // Empty children exclude the whole subtree. For a compressed
                // path, include the differing nibble. A key that ends within
                // the path cannot exclude any of its descendants.
                let extra = path.map_or(0, |path| common(remaining, path) + 1);
                if extra > remaining.len() {
                    return;
                }
                let end = key.as_slice().len() - remaining.len() + extra;
                if end <= 128 && self.store.verify_node_hashes() {
                    let saved = absent.get_or_insert_with(Vec::new);
                    saved.clear();
                    saved.extend_from_slice(&key.as_slice()[..end]);
                }
            })
        }
    }
    pub fn lookup_with_proof(&self, key: &Nibbles) -> Result<(Option<Value>, MemoryStore), Error> {
        let mut proof = MemoryStore::default();
        let value = self.walk(key, Some(&mut proof), |_, _| {})?;
        Ok((value, proof))
    }
    fn walk(
        &self,
        key: &Nibbles,
        mut proof: Option<&mut MemoryStore>,
        miss: impl FnOnce(&[u8], Option<&[u8]>),
    ) -> Result<Option<Value>, Error> {
        let mut reference = self.root_reference();
        let mut remaining = key.as_slice();
        loop {
            let node = match (proof.as_deref_mut(), &reference) {
                (Some(proof), Reference::Hash(hash)) => {
                    // Decode the exact bytes accepted into the proof. Fetching the
                    // same node again would charge a bounded reader twice.
                    let bytes = self.store.node(hash)?.ok_or(Error::MissingNode(*hash))?;
                    proof.put_node(*hash, bytes)?;
                    decode_node(&proof.nodes()[hash], self.store.decode_limits())?
                }
                _ => read_node(&reference, &self.store)?,
            };
            match node {
                Node::Empty => {
                    miss(remaining, None);
                    return Ok(None);
                }
                Node::Leaf { path, value } if path == remaining => return Ok(Some(value)),
                Node::Extension { path, child } if remaining.starts_with(&path) => {
                    remaining = &remaining[path.len()..];
                    reference = Reference::Hash(child);
                }
                Node::Leaf { path, .. } | Node::Extension { path, .. } => {
                    miss(remaining, Some(&path));
                    return Ok(None);
                }
                Node::Branch { children, value } => {
                    if let Some((first, rest)) = remaining.split_first() {
                        reference = children[usize::from(*first)].clone();
                        remaining = rest;
                    } else {
                        return Ok((!value.is_empty()).then_some(value));
                    }
                }
            }
        }
    }
}
impl<S: NodeWriter> Trie<S> {
    // Publish the new root only after every update succeeds. Content-addressed
    // nodes written before a backend failure may remain unreachable until GC.
    pub fn apply_batch(
        &mut self,
        updates: impl IntoIterator<Item = (Nibbles, Value)>,
    ) -> Result<(), Error> {
        let root = self.root;
        for (key, value) in updates {
            if let Err(error) = self.put(&key, value) {
                self.root = root;
                return Err(error);
            }
        }
        Ok(())
    }
    pub fn put(&mut self, key: &Nibbles, value: Value) -> Result<(), Error> {
        if key.0.is_empty() {
            return Err(Error::EmptyKey);
        }
        if value.is_empty() {
            return self.delete(key);
        }
        self.write_nonempty(key, value, WriteMode::Upsert)
            .map(|_| ())
    }

    // aeu_mtrees:insert rejects an occupied key, even if the value matches.
    // Return true on acceptance. Empty bytes retain put's deletion semantics,
    // so an absent key stays absent and an existing key cannot be erased.
    pub fn insert_if_absent(&mut self, key: &Nibbles, value: Value) -> Result<bool, Error> {
        if key.0.is_empty() {
            return Err(Error::EmptyKey);
        }
        if value.is_empty() {
            return Ok(self.get(key)?.is_none());
        }
        self.write_nonempty(key, value, WriteMode::Insert)
    }

    fn write_nonempty(
        &mut self,
        key: &Nibbles,
        value: Value,
        mode: WriteMode,
    ) -> Result<bool, Error> {
        let Some(root) = put(
            mode,
            &self.root_reference(),
            key.as_slice(),
            value,
            &mut self.store,
        )?
        else {
            return Ok(false);
        };
        self.root = Some(force_hash(root, &mut self.store)?);
        Ok(true)
    }
    pub fn delete(&mut self, key: &Nibbles) -> Result<(), Error> {
        let Some(root) = delete(&self.root_reference(), key.as_slice(), &mut self.store)? else {
            return Ok(());
        };
        let hash = if root.is_empty() {
            None
        } else {
            Some(force_hash(root, &mut self.store)?)
        };
        self.root = hash;
        Ok(())
    }
}

pub fn verify_proof<S: NodeReader>(
    root: Option<Hash256>,
    key: &Nibbles,
    expected: Option<&Value>,
    proof: S,
) -> Result<(), Error> {
    let actual = Trie::from_root(root, proof)?.get(key)?;
    if actual.as_ref() == expected {
        Ok(())
    } else {
        Err(Error::WrongValue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn memory_snapshots_share_nodes_until_the_first_distinct_write() {
        let mut original = MemoryStore::default();
        let data = vec![42; 64];
        let hash = blake2b_256(&data);
        original.put_node(hash, data.clone()).unwrap();
        let mut next = original.clone();
        let saved = next.clone();
        let other = vec![43; 64];
        let second = blake2b_256(&other);

        assert!(std::ptr::eq(original.nodes(), next.nodes()));
        next.put_node(hash, data.clone()).unwrap();
        assert_eq!(
            next.put_node(hash, other.clone()),
            Err(Error::HashMismatch(hash))
        );
        assert!(std::ptr::eq(original.nodes(), next.nodes()));

        next.put_node(second, other.clone()).unwrap();
        assert!(!std::ptr::eq(original.nodes(), next.nodes()));
        assert_eq!(next.node(&second).unwrap(), Some(other));
        assert_eq!(next.node(&hash).unwrap(), Some(data));
        assert_eq!(original.node(&second).unwrap(), None);
        assert_eq!(saved, original);
        assert!(std::ptr::eq(original.nodes(), saved.nodes()));
    }

    #[test]
    fn compact_paths_preserve_odd_nibbles_and_leaf_flags() {
        for raw in [vec![], vec![1], vec![1, 2], vec![1, 2, 3]] {
            for leaf in [false, true] {
                let path = Nibbles::new(raw.clone()).unwrap();
                assert_eq!(
                    decode_compact_path(&compact_path(&path, leaf)),
                    Ok((path, leaf))
                );
            }
        }
        assert!(decode_compact_path(&[0x21]).is_err());
        assert!(decode_compact_path(&[0x40]).is_err());
        assert!(Nibbles::new(vec![16]).is_err());
    }
    #[test]
    fn tiny_root_is_forced_to_hash_and_empty_value_deletes() {
        let mut tree = Trie::default();
        let key = Nibbles::from_bytes(&[1]);
        tree.put(&key, Value::Bytes(vec![2])).unwrap();
        assert_eq!(
            hex::encode(tree.root_hash().unwrap().0),
            "0addd93179631f2545173d56ec7fd76acb76854ae6c8d479f2a5ece469b5354a"
        );
        assert_eq!(tree.store().nodes().len(), 1);
        tree.put(&key, Value::empty()).unwrap();
        assert_eq!(tree.root_hash(), None);
        tree.put(&key, Value::List(vec![])).unwrap();
        assert_eq!(tree.get(&key).unwrap(), Some(Value::List(vec![])));
    }
    #[test]
    fn insertion_order_and_collapse_preserve_roots() {
        let keys = [vec![1], vec![1, 2], vec![1, 2, 3], vec![1, 3], vec![2]];
        let mut a = Trie::default();
        let mut b = Trie::default();
        for key in &keys {
            a.put(
                &Nibbles::new(key.clone()).unwrap(),
                Value::Bytes(key.clone()),
            )
            .unwrap();
        }
        for key in keys.iter().rev() {
            b.put(
                &Nibbles::new(key.clone()).unwrap(),
                Value::Bytes(key.clone()),
            )
            .unwrap();
        }
        assert_eq!(a.root_hash(), b.root_hash());
        for key in &keys {
            a.delete(&Nibbles::new(key.clone()).unwrap()).unwrap();
        }
        assert_eq!(a.root_hash(), None);
    }
    #[test]
    fn collecting_a_proof_reads_the_same_nodes_once_as_a_plain_lookup() {
        use std::cell::Cell;
        struct Metered<'a> {
            inner: &'a MemoryStore,
            reads: Cell<usize>,
            limit: usize,
        }
        impl NodeReader for Metered<'_> {
            fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
                if self.reads.get() >= self.limit {
                    return Err(Error::ResourceLimit);
                }
                self.reads.set(self.reads.get() + 1);
                self.inner.node(hash)
            }
        }
        let mut original = Trie::default();
        for end in [0x10, 0x12, 0x20] {
            original
                .put(
                    &Nibbles::from_bytes(&[0xa1, end]),
                    Value::Bytes(vec![end; 64]),
                )
                .unwrap();
        }
        for end in [0x10, 0x11, 0x20, 0x30] {
            let key = Nibbles::from_bytes(&[0xa1, end]);
            let root = original.root_hash();
            let view = |limit| {
                Trie::from_root_lazy(
                    root,
                    Metered {
                        inner: original.store(),
                        reads: Cell::new(0),
                        limit,
                    },
                )
            };
            let plain = view(usize::MAX);
            let expected = plain.get(&key).unwrap();
            let budget = plain.store().reads.get();
            assert!(budget >= 2);
            let bounded = view(budget);
            let (found, proof) = bounded.lookup_with_proof(&key).unwrap();
            assert_eq!(expected, found);
            assert_eq!(bounded.store().reads.get(), budget);
            assert_eq!(proof.nodes().len(), budget);
            verify_proof(root, &key, found.as_ref(), proof).unwrap();
            assert_eq!(
                view(budget - 1).lookup_with_proof(&key),
                Err(Error::ResourceLimit)
            );
        }
    }

    #[test]
    fn presence_absence_and_incomplete_proofs_are_distinct() {
        let mut tree = Trie::default();
        let key = Nibbles::from_bytes(&[1, 2]);
        let value = Value::Bytes(vec![7; 100]);
        tree.put(&key, value.clone()).unwrap();
        let (found, proof) = tree.lookup_with_proof(&key).unwrap();
        assert_eq!(found, Some(value.clone()));
        verify_proof(tree.root_hash(), &key, Some(&value), proof.clone()).unwrap();
        assert_eq!(
            verify_proof(tree.root_hash(), &key, None, proof),
            Err(Error::WrongValue)
        );
        assert!(verify_proof(tree.root_hash(), &key, None, MemoryStore::default()).is_err());
        let absent = Nibbles::from_bytes(&[2]);
        let (found, proof) = tree.lookup_with_proof(&absent).unwrap();
        assert_eq!(found, None);
        verify_proof(tree.root_hash(), &absent, None, proof).unwrap();
    }
}
