// Header-only operator scan corresponding to aecli:fork_check at fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{Error as StorageError, HEIGHTS, KEYS, Read, View, fixed_hash, key};
use ae_codec::headers::Header;
use ae_types::Hash256;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    pub top: Option<u32>,
    pub depth: u32,
}
impl Default for Request {
    fn default() -> Self {
        Self {
            top: None,
            depth: 100,
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub heights: usize,
    // Distinct retained headers plus visited height-index rows.
    pub entries: usize,
    pub work: usize,
    pub forks: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            heights: 4096,
            entries: 16384,
            work: 131072,
            forks: 1024,
        }
    }
}
impl Limits {
    // Covers compact caches, map/set overhead, transient row lists and report.
    // The caller must also reserve View::config().header_read_weight().
    pub fn retained_weight(self) -> Result<usize, StorageError> {
        self.entries
            .checked_mul(2048)
            .and_then(|n| n.checked_add(self.heights.checked_mul(256)?))
            .and_then(|n| n.checked_add(self.forks.checked_mul(512)?))
            .and_then(|n| n.checked_add(64 << 10))
            .ok_or(StorageError::ResourceLimit)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fork {
    pub height: u64,
    pub keys: usize,
    pub micros: usize,
    pub first: Hash256,
    pub last: Hash256,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub revision: u64,
    pub top: u64,
    pub depth: u32,
    pub forks: Vec<Fork>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Storage(StorageError),
    Cancelled,
}
impl From<StorageError> for Error {
    fn from(e: StorageError) -> Self {
        Self::Storage(e)
    }
}
#[derive(Clone, Copy)]
struct Link {
    height: u64,
    previous: Hash256,
    key: bool,
}
struct Height {
    keys: Vec<Hash256>,
    micros: BTreeMap<Hash256, usize>,
}
struct Scan<'a, S, C> {
    view: &'a View<S>,
    cancelled: C,
    limits: Limits,
    entries: usize,
    work: usize,
    links: BTreeMap<Hash256, Link>,
    heights: BTreeMap<u64, Height>,
    selected: BTreeMap<u64, Hash256>,
    included: BTreeSet<Hash256>,
}
impl<S: Read, C: FnMut() -> bool> Scan<'_, S, C> {
    fn step(&mut self) -> Result<(), Error> {
        if (self.cancelled)() {
            return Err(Error::Cancelled);
        }
        if self.work == self.limits.work {
            return Err(StorageError::ResourceLimit.into());
        }
        self.work += 1;
        Ok(())
    }
    fn entry(&mut self) -> Result<(), Error> {
        if self.entries == self.limits.entries {
            return Err(StorageError::ResourceLimit.into());
        }
        self.entries += 1;
        Ok(())
    }
    fn header(&mut self, hash: Hash256) -> Result<Link, Error> {
        self.step()?;
        if let Some(link) = self.links.get(&hash) {
            return Ok(*link);
        }
        self.entry()?;
        let header = self.view.require_header(hash)?;
        let link = Link {
            height: header.common().height,
            previous: Hash256(header.common().previous_key_hash),
            key: matches!(header, Header::Key(_)),
        };
        self.links.insert(hash, link);
        Ok(link)
    }
    fn key_header(&mut self, hash: Hash256, height: u64) -> Result<Link, Error> {
        let link = self.header(hash)?;
        if !link.key || link.height != height {
            return Err(StorageError::Corrupt("fork key height").into());
        }
        Ok(link)
    }
    fn selected(&mut self, height: u64) -> Result<Hash256, Error> {
        self.step()?;
        if let Some(hash) = self.selected.get(&height) {
            return Ok(*hash);
        }
        let bytes = self
            .view
            .source()
            .get_bounded(&key(KEYS, height.to_be_bytes()), 32)?
            .ok_or(StorageError::MissingCanonicalKey(height))?;
        let hash = fixed_hash(&bytes)?;
        self.key_header(hash, height)?;
        self.selected.insert(height, hash);
        Ok(hash)
    }
    fn height(&mut self, height: u64) -> Result<(), Error> {
        self.step()?;
        if self.heights.contains_key(&height) {
            return Ok(());
        }
        if self.heights.len() == self.limits.heights {
            return Err(StorageError::ResourceLimit.into());
        }
        let start = key(HEIGHTS, height.to_be_bytes());
        let end = height
            .checked_add(1)
            .map(|n| key(HEIGHTS, n.to_be_bytes()))
            .unwrap_or_else(|| vec![HEIGHTS + 1]);
        let mut hashes = Vec::new();
        let mut interrupted = false;
        let result = self.view.source().visit_range(
            &start,
            &end,
            self.limits.entries - self.entries,
            &mut |k, v| {
                if (self.cancelled)() {
                    interrupted = true;
                    return Err(StorageError::ResourceLimit);
                }
                if self.work == self.limits.work || self.entries == self.limits.entries {
                    return Err(StorageError::ResourceLimit);
                }
                self.work += 1;
                self.entries += 1;
                if k.len() != 41 || !k.starts_with(&start) || !v.is_empty() {
                    return Err(StorageError::Corrupt("fork height index"));
                }
                hashes.push(fixed_hash(&k[9..])?);
                Ok(())
            },
        );
        if interrupted {
            return Err(Error::Cancelled);
        }
        result?;
        let mut indexed = Height {
            keys: Vec::new(),
            micros: BTreeMap::new(),
        };
        for hash in hashes {
            let link = self.header(hash)?;
            if link.height != height {
                return Err(StorageError::Corrupt("fork indexed height").into());
            }
            if link.key {
                indexed.keys.push(hash);
            } else {
                *indexed.micros.entry(link.previous).or_default() += 1;
            }
        }
        // Native RocksDB key iteration prepends ascending hashes. Timestamp
        // order of microblocks cannot change their aggregate count.
        indexed.keys.sort_unstable_by(|a, b| b.cmp(a));
        self.heights.insert(height, indexed);
        Ok(())
    }
    fn branch(&mut self, tip: Hash256, height: u64) -> Result<Fork, Error> {
        let mut fork = Fork {
            height,
            keys: 0,
            micros: 0,
            first: tip,
            last: tip,
        };
        let mut hash = tip;
        let mut at = height;
        loop {
            self.step()?;
            if hash == self.selected(at)? {
                break;
            }
            // Compare key ancestors. Native recursion can fail when the common
            // full-block ancestor is a microblock shared by two competing keys.
            let link = self.key_header(hash, at)?;
            self.height(at)?;
            fork.keys += 1;
            fork.micros = fork
                .micros
                .checked_add(self.heights[&at].micros.get(&hash).copied().unwrap_or(0))
                .ok_or(StorageError::ResourceLimit)?;
            fork.first = hash;
            self.included.insert(hash);
            hash = link.previous;
            at = at
                .checked_sub(1)
                .ok_or(StorageError::Corrupt("fork genesis ancestor"))?;
        }
        Ok(fork)
    }
}

pub fn read<S: Read>(
    view: &View<S>,
    request: Request,
    limits: Limits,
    cancelled: impl FnMut() -> bool,
) -> Result<Report, Error> {
    let mut scan = Scan {
        view,
        cancelled,
        limits,
        entries: 0,
        work: 0,
        links: BTreeMap::new(),
        heights: BTreeMap::new(),
        selected: BTreeMap::new(),
        included: BTreeSet::new(),
    };
    let top = match request.top {
        Some(h) => u64::from(h),
        None => {
            scan.header(view.status().tip.ok_or(StorageError::Uninitialized)?)?
                .height
        }
    };
    // Resolve even depth zero; an open generation without its closing key is
    // unavailable, rather than an apparently successful empty report.
    let mut selected = scan.selected(top)?;
    let floor = top.saturating_sub(u64::from(request.depth));
    if top - floor > limits.heights as u64 {
        return Err(StorageError::ResourceLimit.into());
    }
    let mut report = Report {
        revision: view.status().revision,
        top,
        depth: request.depth,
        forks: Vec::new(),
    };
    for below in (floor..top).rev() {
        let at = below + 1;
        scan.height(at)?;
        if !scan.heights[&at].keys.contains(&selected) {
            return Err(StorageError::Corrupt("fork selected index").into());
        }
        // Copy only the bounded key list; branch reads may add lower heights.
        let keys = scan.heights[&at].keys.clone();
        for hash in keys {
            scan.step()?;
            if hash == selected || scan.included.contains(&hash) {
                continue;
            }
            if report.forks.len() == limits.forks {
                return Err(StorageError::ResourceLimit.into());
            }
            report.forks.push(scan.branch(hash, at)?);
        }
        let parent = scan.key_header(selected, at)?.previous;
        selected = scan.selected(at - 1)?;
        if selected != parent {
            return Err(StorageError::Corrupt("fork selected ancestry").into());
        }
    }
    scan.step()?;
    Ok(report)
}
