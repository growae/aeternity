use super::*;
use ae_trie::scan::{Cursor, Limits as ScanLimits, PageLimits};
use std::{cell::Cell, collections::BTreeSet};

// This transient scan certifies readability of the effective physical queue,
// never ownership, deletability or completion of any marked node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub roots: usize,
    pub frontier: usize,
    pub visits: u64,
    pub input_bytes: usize,
    pub node_bytes: usize,
    pub page_nodes: usize,
    pub page_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            roots: 4096,
            frontier: 65_536,
            visits: 100_000,
            input_bytes: 64 * 1024 * 1024,
            node_bytes: 8 * 1024 * 1024,
            page_nodes: 64,
            page_bytes: 8 * 1024 * 1024,
        }
    }
}

pub(crate) struct Context<'a, 'db> {
    pub source: &'a rocksdb::Snapshot<'db>,
    pub byte_limit: usize,
    pub limits: Limits,
}
struct Meter {
    used: Cell<usize>,
    limit: usize,
}
impl Meter {
    fn charge(&self, bytes: usize) -> Result<(), Error> {
        let next = self
            .used
            .get()
            .checked_add(bytes)
            .filter(|n| *n <= self.limit)
            .ok_or(Error::ResourceLimit)?;
        self.used.set(next);
        Ok(())
    }
    fn row(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.charge(
            key.len()
                .checked_add(value.len())
                .ok_or(Error::ResourceLimit)?,
        )
    }
}
fn hash(key: &[u8]) -> Result<Hash256, Error> {
    if key.len() != 33 {
        return Err(Error::Corrupt("GC repair frontier key"));
    }
    Hash256::try_from(&key[1..]).map_err(|_| Error::Corrupt("GC repair frontier hash"))
}
fn mark(source: &rocksdb::Snapshot<'_>, hash: Hash256, meter: &Meter) -> Result<Option<u8>, Error> {
    let key = repo::key(repo::GC_MARKS, hash.0);
    let raw = source.get_pinned(&key).map_err(backend)?;
    meter.row(&key, raw.as_deref().unwrap_or(&[]))?;
    match raw.as_deref() {
        None => Ok(None),
        Some([n @ 0..=1]) => Ok(Some(*n)),
        _ => Err(Error::Corrupt("GC repair frontier mark")),
    }
}
impl Context<'_, '_> {
    pub(crate) fn verify(
        &self,
        prior: &State,
        next: &State,
        contents: &repo::Writes,
        writes: &repo::Writes,
    ) -> Result<(), Error> {
        let meter = Meter {
            used: Cell::new(0),
            limit: self.limits.input_bytes,
        };
        let mut roots = BTreeSet::new();
        let mut it = self.source.raw_iterator();
        it.seek([repo::GC_PENDING]);
        while let Some(key) = it
            .key()
            .filter(|key| key.first() == Some(&repo::GC_PENDING))
        {
            let value = it
                .value()
                .ok_or(Error::Corrupt("GC repair frontier value"))?;
            // Borrowed raw iterator slices: validate and budget before copying.
            // An excess row is explicit lookahead, not an accepted truncated scan.
            meter.row(key, value)?;
            let hash = hash(key)?;
            if !value.is_empty() {
                return Err(Error::Corrupt("GC repair frontier value"));
            }
            if roots.len() == self.limits.roots {
                return Err(Error::ResourceLimit);
            }
            if mark(self.source, hash, &meter)? != Some(0) {
                return Err(Error::Corrupt("GC repair queued mark"));
            }
            roots.insert(hash);
            it.next();
        }
        it.status().map_err(backend)?;
        drop(it);
        if u64::try_from(roots.len()).map_err(|_| Error::ResourceLimit)? != prior.pending {
            return Err(Error::Corrupt("GC repair frontier count"));
        }
        // Existing repair augmentation may only add physical work. It must not
        // erase queued ancestry or downgrade an already completed mark.
        for (key, value) in writes {
            if key.first() != Some(&repo::GC_MARKS) && key.first() != Some(&repo::GC_PENDING) {
                continue;
            }
            let raw = value
                .as_deref()
                .ok_or(Error::Corrupt("GC repair removes frontier"))?;
            meter.row(key, raw)?;
            let hash = hash(key)?;
            if key[0] == repo::GC_MARKS {
                if raw != [0] || mark(self.source, hash, &meter)? == Some(1) {
                    return Err(Error::Corrupt("GC repair changes completed mark"));
                }
            } else {
                if !raw.is_empty() {
                    return Err(Error::Corrupt("GC repair frontier value"));
                }
                if !roots.contains(&hash) && roots.len() == self.limits.roots {
                    return Err(Error::ResourceLimit);
                }
                roots.insert(hash);
            }
        }
        for key in writes
            .keys()
            .filter(|key| key.first() == Some(&repo::GC_MARKS))
        {
            if !roots.contains(&hash(key)?) {
                return Err(Error::Corrupt("GC repair orphaned mark"));
            }
        }
        for root in &roots {
            match writes.get(&repo::key(repo::GC_MARKS, root.0)) {
                Some(Some(raw)) if raw.as_slice() == [0] => (),
                None if mark(self.source, *root, &meter)? == Some(0) => (),
                _ => return Err(Error::Corrupt("GC repair effective queued mark")),
            }
        }
        if u64::try_from(roots.len()).map_err(|_| Error::ResourceLimit)? != next.pending {
            return Err(Error::Corrupt("GC repair effective frontier count"));
        }
        let reader = Postimage {
            source: self.source,
            contents,
            meter: &meter,
            node_bytes: self.limits.node_bytes,
        };
        let mut cursor = Cursor::new(
            roots,
            ScanLimits {
                pending: self.limits.frontier,
                nodes: self.limits.visits,
                bytes: u64::try_from(self.limits.input_bytes).map_err(|_| Error::ResourceLimit)?,
            },
        )
        .map_err(scan_error)?;
        while !cursor.is_complete() {
            let page = cursor
                .page(
                    &reader,
                    PageLimits {
                        nodes: self.limits.page_nodes,
                        bytes: self.limits.page_bytes,
                    },
                )
                .map_err(scan_error)?;
            cursor = page.next;
            // Discard authenticated node bytes; no mark, cursor or accounting
            // update represents these proof reads as completed GC work.
        }
        Ok(())
    }
}
fn scan_error(error: ae_trie::Error) -> Error {
    match error {
        ae_trie::Error::ResourceLimit
        | ae_trie::Error::Decode(ae_codec::rlp::DecodeError::ResourceLimit) => Error::ResourceLimit,
        ae_trie::Error::Backend(message) => Error::Backend(message),
        _ => Error::GcActive,
    }
}
struct Postimage<'a, 'db> {
    source: &'a rocksdb::Snapshot<'db>,
    contents: &'a repo::Writes,
    meter: &'a Meter,
    node_bytes: usize,
}
impl Postimage<'_, '_> {
    fn copy(&self, key: &[u8], value: &[u8]) -> Result<Vec<u8>, ae_trie::Error> {
        if value.len() > self.decode_limits().max_input_bytes {
            return Err(ae_trie::Error::ResourceLimit);
        }
        self.meter
            .row(key, value)
            .map_err(|_| ae_trie::Error::ResourceLimit)?;
        Ok(value.to_vec())
    }
}
impl NodeReader for Postimage<'_, '_> {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        let key = repo::key(repo::NODES, hash.0);
        match self.contents.get(&key) {
            Some(Some(raw)) => self.copy(&key, raw).map(Some),
            Some(None) => Err(ae_trie::Error::InvalidNode),
            None => {
                let raw = self
                    .source
                    .get_pinned(&key)
                    .map_err(|error| ae_trie::Error::Backend(error.to_string()))?;
                match raw {
                    Some(raw) => self.copy(&key, &raw).map(Some),
                    None => {
                        self.meter
                            .charge(key.len())
                            .map_err(|_| ae_trie::Error::ResourceLimit)?;
                        Ok(None)
                    }
                }
            }
        }
    }
    fn decode_limits(&self) -> ae_codec::rlp::DecodeLimits {
        let limits = ae_codec::rlp::DecodeLimits::default();
        // A proof may tighten ordinary Snapshot/GC decoding, never accept a
        // stored node that the subsequent normal collector cannot decode.
        ae_codec::rlp::DecodeLimits {
            max_input_bytes: limits.max_input_bytes.min(self.node_bytes),
            ..limits
        }
    }
}
