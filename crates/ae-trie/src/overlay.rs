use crate::{Error, NodeReader, NodeWriter};
use ae_crypto::blake2b_256;
use ae_types::Hash256;
use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug, Clone, Copy)]
pub struct OverlayLimits {
    pub nodes: usize,
    pub bytes: usize,
}
impl Default for OverlayLimits {
    fn default() -> Self {
        Self {
            nodes: 1_000_000,
            bytes: 256 * 1024 * 1024,
        }
    }
}
type Nodes = BTreeMap<Hash256, Vec<u8>>;
// A fork copies only the buckets that it writes. Use three nibbles so
// a large replay does not copy a whole byte-prefix worth of node bodies
// on the first update in every microblock. Empty groups share one allocation.
type Buckets = [Arc<Nodes>; 16];
type Group = [Arc<Buckets>; 16];

fn prefix(hash: &Hash256) -> (usize, usize, usize) {
    let first = usize::from(hash.0[0]);
    (first >> 4, first & 15, usize::from(hash.0[1] >> 4))
}

// Small overlays, and overlays with a single writer, keep the original tree.
// Split only when a snapshot with many staged nodes first diverges.
enum Index {
    Flat(Nodes, AtomicBool),
    Split(Box<Split>),
}

struct Split {
    groups: [Arc<Group>; 16],
    len: usize,
    ordered: OnceLock<Nodes>,
}

impl Split {
    fn new() -> Self {
        let empty = Arc::new(Nodes::new());
        let buckets = Arc::new(std::array::from_fn(|_| empty.clone()));
        let group = Arc::new(std::array::from_fn(|_| buckets.clone()));
        Self {
            groups: std::array::from_fn(|_| group.clone()),
            len: 0,
            ordered: OnceLock::new(),
        }
    }

    fn insert(&mut self, hash: Hash256, bytes: Vec<u8>) {
        let (i, j, k) = prefix(&hash);
        let group = Arc::make_mut(&mut self.groups[i]);
        let buckets = Arc::make_mut(&mut group[j]);
        Arc::make_mut(&mut buckets[k]).insert(hash, bytes);
        self.len += 1;
    }
}

impl Default for Index {
    fn default() -> Self {
        Self::flat(Nodes::new())
    }
}

impl Clone for Index {
    fn clone(&self) -> Self {
        match self {
            Self::Flat(nodes, observed)
                if nodes.len() < 128 || observed.load(Ordering::Relaxed) =>
            {
                Self::flat(nodes.clone())
            }
            Self::Flat(nodes, _) => {
                let mut parts = Box::new(Split::new());
                for (hash, bytes) in nodes {
                    parts.insert(*hash, bytes.clone());
                }
                Self::Split(parts)
            }
            Self::Split(parts) => {
                if let Some(nodes) = parts.ordered.get() {
                    return Self::flat(nodes.clone());
                }
                Self::Split(Box::new(Split {
                    groups: parts.groups.clone(),
                    len: parts.len,
                    ordered: OnceLock::new(),
                }))
            }
        }
    }
}

impl fmt::Debug for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Flat(nodes, _) => nodes.fmt(f),
            Self::Split(parts) => f.debug_map().entries(parts.iter()).finish(),
        }
    }
}

impl Split {
    fn iter(&self) -> impl Iterator<Item = (&Hash256, &Vec<u8>)> {
        self.groups
            .iter()
            .flat_map(|group| group.iter())
            .flat_map(|buckets| buckets.iter())
            .flat_map(|bucket| bucket.iter())
    }
}

impl Index {
    fn flat(nodes: Nodes) -> Self {
        Self::Flat(nodes, AtomicBool::new(false))
    }

    fn ordered(&self) -> &Nodes {
        match self {
            Self::Flat(nodes, observed) => {
                // Remember ordered consumers only until the next write. The
                // hint affects allocation strategy, never contents or limits.
                observed.store(true, Ordering::Relaxed);
                nodes
            }
            Self::Split(parts) => parts.ordered.get_or_init(|| {
                parts
                    .iter()
                    .map(|(hash, bytes)| (*hash, bytes.clone()))
                    .collect()
            }),
        }
    }

    fn get(&self, hash: &Hash256) -> Option<&Vec<u8>> {
        match self {
            Self::Flat(nodes, _) => nodes.get(hash),
            Self::Split(parts) => {
                let (i, j, k) = prefix(hash);
                parts.groups[i][j][k].get(hash)
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Flat(nodes, _) => nodes.len(),
            Self::Split(parts) => parts.len,
        }
    }

    fn insert(&mut self, hash: Hash256, bytes: Vec<u8>) {
        if let Self::Split(parts) = self
            && let Some(nodes) = parts.ordered.take()
        {
            *self = Self::flat(nodes);
        }
        match self {
            Self::Flat(nodes, observed) => {
                *observed.get_mut() = false;
                nodes.insert(hash, bytes);
            }
            Self::Split(parts) => parts.insert(hash, bytes),
        }
    }
}

// Clones share immutable staged nodes until a write. A discarded execution
// cannot leak its changes into its parent or another transaction snapshot.
#[derive(Debug, Clone)]
pub struct Overlay<S> {
    base: S,
    nodes: Arc<Index>,
    bytes: usize,
    limits: OverlayLimits,
}
impl<S> Overlay<S> {
    pub fn new(base: S, limits: OverlayLimits) -> Self {
        Self {
            base,
            nodes: Arc::default(),
            bytes: 0,
            limits,
        }
    }
    // Requesting the complete ordered map can retain a second copy of
    // the staged payload. Use pending_node for reachable-path traversal.
    pub fn pending(&self) -> &BTreeMap<Hash256, Vec<u8>> {
        self.nodes.ordered()
    }
    // Read only this overlay, without consulting the backing store.
    pub fn pending_node(&self, hash: &Hash256) -> Option<&[u8]> {
        self.nodes.get(hash).map(Vec::as_slice)
    }
    pub fn base(&self) -> &S {
        &self.base
    }
}
impl<S: NodeReader> NodeReader for Overlay<S> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
        match self.nodes.get(hash) {
            Some(b) => Ok(Some(b.clone())),
            None => self.base.node(hash),
        }
    }
    fn decode_limits(&self) -> ae_codec::rlp::DecodeLimits {
        self.base.decode_limits()
    }
}
impl<S: NodeReader> NodeWriter for Overlay<S> {
    fn put_node(&mut self, hash: Hash256, bytes: Vec<u8>) -> Result<(), Error> {
        if blake2b_256(&bytes) != hash {
            return Err(Error::HashMismatch(hash));
        }
        if self.nodes.get(&hash).is_some() {
            return Ok(());
        }
        let size = self
            .bytes
            .checked_add(bytes.len())
            .ok_or(Error::ResourceLimit)?;
        if self.nodes.len() >= self.limits.nodes || size > self.limits.bytes {
            return Err(Error::ResourceLimit);
        }
        Arc::make_mut(&mut self.nodes).insert(hash, bytes);
        self.bytes = size;
        Ok(())
    }
}
