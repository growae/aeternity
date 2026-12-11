use super::*;
use ae_chain::repository::retention::{Retiring, Scans};
use ae_trie::scan::{Cursor, Limits as CursorLimits, PageLimits};
mod repair;

const KEY_BYTES: usize = 42;
const MAX_DESCRIPTOR: usize = 160;
const MAX_CURSOR: usize = 65_536 * 33 + 64;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disposition {
    Pending,
    Renewal,
    Done,
}
#[derive(Clone, Debug, PartialEq, Eq)]
struct Scope {
    root: Option<Hash256>,
    disposition: Disposition,
}
impl Scope {
    fn encode(&self) -> Vec<u8> {
        let mut out = vec![
            1,
            match self.disposition {
                Disposition::Pending => 0,
                Disposition::Renewal => 1,
                Disposition::Done => 2,
            },
        ];
        if let Some(root) = self.root {
            out.extend(root.0);
        }
        out
    }
    fn decode(raw: &[u8]) -> Result<Self, Error> {
        if !matches!(raw.len(), 2 | 34) || raw[0] != 1 {
            return Err(Error::Corrupt("GC scope"));
        }
        let disposition = match raw[1] {
            0 => Disposition::Pending,
            1 => Disposition::Renewal,
            2 => Disposition::Done,
            _ => return Err(Error::Corrupt("GC scope state")),
        };
        let root = if raw.len() == 2 {
            None
        } else {
            Some(Hash256::try_from(&raw[2..]).map_err(|_| Error::Corrupt("GC scope root"))?)
        };
        if root.is_none() && disposition == Disposition::Renewal {
            return Err(Error::Corrupt("GC empty renewal"));
        }
        Ok(Self { root, disposition })
    }
}
fn prefix(tag: u8, epoch: u64) -> Vec<u8> {
    repo::key(tag, epoch.to_be_bytes())
}
fn scope_key(epoch: u64, block: Hash256, tree: usize) -> Vec<u8> {
    let mut key = prefix(repo::GC_SCOPES, epoch);
    key.extend(block.0);
    key.push(tree as u8);
    key
}
fn pending_key(key: &[u8]) -> Vec<u8> {
    let mut key = key.to_vec();
    key[0] = repo::GC_SCOPES_PENDING;
    key
}
fn validate_key(key: &[u8], epoch: u64) -> Result<(), Error> {
    if key.len() != KEY_BYTES || !key.starts_with(&prefix(repo::GC_SCOPES, epoch)) || key[41] >= 8 {
        return Err(Error::Corrupt("GC scope key"));
    }
    Ok(())
}
fn bounded(db: &DB, key: &[u8], cap: usize) -> Result<Option<Vec<u8>>, Error> {
    db.get_pinned(key)
        .map_err(backend)?
        .map(|raw| {
            if raw.len() > cap {
                Err(Error::ResourceLimit)
            } else {
                Ok(raw.to_vec())
            }
        })
        .transpose()
}
fn value(db: &DB, writes: &repo::Writes, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    match writes.get(key) {
        Some(v) => Ok(v.clone()),
        None => db.get(key).map_err(backend),
    }
}
fn checked_sub(value: &mut u64, n: usize) -> Result<(), Error> {
    *value = value
        .checked_sub(u64::try_from(n).map_err(|_| Error::ResourceLimit)?)
        .ok_or(Error::Corrupt("GC logical count"))?;
    Ok(())
}
pub(super) fn seed(
    db: &DB,
    state: &mut State,
    writes: &mut repo::Writes,
    block: Hash256,
    roots: &repo::Roots,
) -> Result<(), Error> {
    let Some(scans) = &mut state.scans else {
        return Ok(());
    };
    if state.phase == Phase::Cancelled {
        return Ok(());
    }
    for (tree, root) in roots.array().into_iter().enumerate() {
        if !scans.selection.contains(tree) {
            continue;
        }
        let key = scope_key(state.epoch, block, tree);
        let previous = match writes.get(&key) {
            Some(raw) => raw.clone(),
            None => bounded(db, &key, 34)?,
        };
        if let Some(raw) = previous {
            if Scope::decode(&raw)?.root != root {
                return Err(Error::Corrupt("GC scope rebinding"));
            }
            continue;
        }
        if scans.pending == 0 && scans.completed_wave == scans.wave {
            scans.wave = scans.wave.checked_add(1).ok_or(Error::ResourceLimit)?;
        }
        let raw = Scope {
            root,
            disposition: Disposition::Pending,
        }
        .encode();
        if key.len() * 2 + raw.len() > MAX_DESCRIPTOR {
            return Err(Error::ResourceLimit);
        }
        add(&mut scans.rows, 1)?;
        add(&mut scans.pending, 1)?;
        add(&mut scans.bytes, key.len() + raw.len())?;
        writes.insert(pending_key(&key), Some(vec![]));
        writes.insert(key, Some(raw));
    }
    Ok(())
}
pub(super) fn fresh(prior: &State, state: &mut State, selection: Selection) -> Result<(), Error> {
    let mut scans = Scans::new(selection);
    if let Some(old) = &prior.scans {
        if prior.has_work() {
            return Err(Error::GcActive);
        }
        if old.rows != 0 {
            scans.retiring = Some(Retiring {
                epoch: prior.epoch,
                height: prior.height,
                selection: old.selection,
                rows: old.rows,
                bytes: old.bytes,
            });
        }
    }
    state.scans = Some(scans);
    Ok(())
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Work {
    pub epoch: u64,
    pub key: Vec<u8>,
    scope: Scope,
    checkpoint: Option<Vec<u8>>,
}
impl Work {
    pub fn needs_permit(&self) -> bool {
        self.scope.root.is_some()
    }
    pub fn renewal(&self) -> bool {
        self.scope.disposition == Disposition::Renewal
    }
}
pub(super) struct Progress {
    pub state: State,
    pub visited: usize,
    pub finished: bool,
    pub next: Option<Work>,
}
pub(super) struct Discovery<'a> {
    pub epoch: u64,
    pub view: View<Snapshot<'a>>,
}
fn checkpoint(key: &[u8], root: Hash256, cursor: &Cursor) -> Vec<u8> {
    let mut raw = vec![1];
    raw.extend(key);
    raw.extend(root.0);
    raw.extend(cursor.encode());
    raw
}
fn cursor_record(raw: &[u8], epoch: u64) -> Result<(Vec<u8>, Hash256, Vec<u8>), Error> {
    if raw.len() <= 1 + KEY_BYTES + 32 || raw.len() > 1 + KEY_BYTES + 32 + MAX_CURSOR || raw[0] != 1
    {
        return Err(Error::Corrupt("GC cursor record"));
    }
    let key = raw[1..1 + KEY_BYTES].to_vec();
    validate_key(&key, epoch)?;
    let root = Hash256::try_from(&raw[1 + KEY_BYTES..1 + KEY_BYTES + 32])
        .map_err(|_| Error::Corrupt("GC cursor root"))?;
    let bytes = raw[1 + KEY_BYTES + 32..].to_vec();
    Cursor::decode(&bytes, CursorLimits::default())?;
    Ok((key, root, bytes))
}
fn load_work(db: &DB, state: &State) -> Result<Option<Work>, Error> {
    let Some(scans) = &state.scans else {
        return Ok(None);
    };
    if state.phase == Phase::Cancelled || scans.pending == 0 {
        return Ok(None);
    }
    let (key, captured_root, checkpoint) =
        if let Some(raw) = bounded(db, repo::GC_SCAN_CURSOR, 1 + KEY_BYTES + 32 + MAX_CURSOR)? {
            let (key, root, cursor) = cursor_record(&raw, state.epoch)?;
            (key, Some(root), Some(cursor))
        } else {
            let start = prefix(repo::GC_SCOPES_PENDING, state.epoch);
            let mut it = db.raw_iterator();
            it.seek(&start);
            let mut key = it
                .key()
                .filter(|k| k.starts_with(&start))
                .ok_or(Error::Corrupt("GC missing scope work"))?
                .to_vec();
            if it.value() != Some(&[][..]) {
                return Err(Error::Corrupt("GC pending scope value"));
            }
            it.status().map_err(backend)?;
            key[0] = repo::GC_SCOPES;
            (key, None, None)
        };
    validate_key(&key, state.epoch)?;
    if !scans.selection.contains(usize::from(key[41])) {
        return Err(Error::Corrupt("GC unselected scope"));
    }
    if db.get(pending_key(&key)).map_err(backend)?.as_deref() != Some(&[]) {
        return Err(Error::Corrupt("GC cursor pending binding"));
    }
    let scope = Scope::decode(&bounded(db, &key, 34)?.ok_or(Error::Corrupt("GC missing scope"))?)?;
    if captured_root.is_some_and(|root| scope.root != Some(root))
        || scope.disposition == Disposition::Done
        || (scope.disposition == Disposition::Renewal && checkpoint.is_none())
    {
        return Err(Error::Corrupt("GC scope disposition"));
    }
    if let Some(bytes) = &checkpoint {
        let cursor = Cursor::decode(bytes, CursorLimits::default())?;
        if cursor.is_complete() != (scope.disposition == Disposition::Renewal) {
            return Err(Error::Corrupt("GC cursor completion"));
        }
    }
    Ok(Some(Work {
        epoch: state.epoch,
        key,
        scope,
        checkpoint,
    }))
}
fn done(state: &mut State, writes: &mut repo::Writes, work: &Work) -> Result<(), Error> {
    let scans = state
        .scans
        .as_mut()
        .ok_or(Error::Corrupt("GC logical epoch"))?;
    checked_sub(&mut scans.pending, 1)?;
    scans.complete_wave();
    writes.insert(
        work.key.clone(),
        Some(
            Scope {
                disposition: Disposition::Done,
                ..work.scope.clone()
            }
            .encode(),
        ),
    );
    writes.insert(pending_key(&work.key), None);
    writes.insert(repo::GC_SCAN_CURSOR.to_vec(), None);
    Ok(())
}
impl Database {
    pub(super) fn gc_scan_work(&self) -> Result<Option<Work>, Error> {
        let guard = self.writer.lock().map_err(|_| backend_lock())?;
        self.ensure_policy_recovered()?;
        let state = self.view_locked(&guard)?.retention()?;
        load_work(&self.db, &state)
    }
    fn write_logical(
        &self,
        prior: &State,
        next: &State,
        chain: Status,
        mut writes: repo::Writes,
        limits: Limits,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<(), Error> {
        let raw = next.encode();
        State::decode(&raw)?;
        writes.insert(repo::GC_STATE.to_vec(), Some(raw));
        let batch = batch(writes);
        if limits.rows == 0 || batch.size_in_bytes() > limits.bytes {
            return Err(Error::ResourceLimit);
        }
        check()?;
        self.write_gc(batch)?;
        self.gc_events.advance(prior, next, chain);
        Ok(())
    }
    pub(super) fn gc_logical_page(
        &self,
        observed: &Work,
        limits: Limits,
        remaining: usize,
        renewed: bool,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<Progress, Error> {
        if limits.rows == 0 || limits.bytes == 0 || !(1..=100).contains(&remaining) {
            return Err(Error::ResourceLimit);
        }
        let guard = self.writer.lock().map_err(|_| backend_lock())?;
        self.ensure_policy_recovered()?;
        let view = self.view_locked(&guard)?;
        let prior = view.retention()?;
        if load_work(&self.db, &prior)?.as_ref() != Some(observed) {
            return Ok(Progress {
                state: prior,
                visited: 0,
                finished: true,
                next: None,
            });
        }
        let mut next = prior.clone();
        let mut writes = BTreeMap::new();
        let mut visited = 0;
        let finished;
        if observed.renewal() {
            if !renewed {
                return Err(Error::Corrupt("GC renewal not admitted"));
            }
            done(&mut next, &mut writes, observed)?;
            finished = true;
        } else if let Some(root) = observed.scope.root {
            let cursor = match &observed.checkpoint {
                Some(raw) => Cursor::decode(raw, CursorLimits::default())?,
                None => Cursor::new([root], CursorLimits::default())?,
            };
            let page = cursor.page(
                view.source(),
                PageLimits {
                    nodes: limits.rows.min(remaining),
                    bytes: limits.bytes,
                },
            )?;
            visited = page.nodes.len();
            if visited == 0 {
                return Err(Error::Corrupt("GC empty logical page"));
            }
            for node in &page.nodes {
                if next.active() {
                    let mark_key = repo::key(repo::GC_MARKS, node.hash.0);
                    if marker(value(&self.db, &writes, &mark_key)?)? != Some(1) {
                        writes.insert(mark_key, Some(vec![1]));
                        let key = repo::key(repo::GC_PENDING, node.hash.0);
                        if let Some(v) = value(&self.db, &writes, &key)? {
                            if !v.is_empty() {
                                return Err(Error::Corrupt("GC pending node"));
                            }
                            checked_sub(&mut next.pending, 1)?;
                            writes.insert(key, None);
                        }
                        add(&mut next.nodes, 1)?;
                        add(&mut next.bytes, node.bytes.len())?;
                    }
                }
                let scans = next
                    .scans
                    .as_mut()
                    .ok_or(Error::Corrupt("GC logical epoch"))?;
                add(&mut scans.visits, 1)?;
                add(&mut scans.visited_bytes, node.bytes.len())?;
            }
            finished = page.next.is_complete() && visited < remaining;
            if finished {
                done(&mut next, &mut writes, observed)?;
            } else {
                writes.insert(
                    repo::GC_SCAN_CURSOR.to_vec(),
                    Some(checkpoint(&observed.key, root, &page.next)),
                );
                if page.next.is_complete() {
                    writes.insert(
                        observed.key.clone(),
                        Some(
                            Scope {
                                disposition: Disposition::Renewal,
                                ..observed.scope.clone()
                            }
                            .encode(),
                        ),
                    );
                }
            }
        } else {
            done(&mut next, &mut writes, observed)?;
            finished = true;
        }
        self.write_logical(&prior, &next, view.status(), writes, limits, check)?;
        Ok(Progress {
            next: if finished {
                None
            } else {
                load_work(&self.db, &next)?
            },
            state: next,
            visited,
            finished,
        })
    }
    pub(super) fn gc_cleanup_page(
        &self,
        limits: Limits,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<Option<State>, Error> {
        if limits.rows == 0 || limits.bytes == 0 {
            return Err(Error::ResourceLimit);
        }
        let guard = self.writer.lock().map_err(|_| backend_lock())?;
        self.ensure_policy_recovered()?;
        let view = self.view_locked(&guard)?;
        let prior = view.retention()?;
        let Some(scans) = &prior.scans else {
            return Ok(None);
        };
        let retired = scans.retiring.is_some();
        let (epoch, mut rows, mut bytes) = if let Some(r) = &scans.retiring {
            (r.epoch, r.rows, r.bytes)
        } else if prior.phase == Phase::Cancelled && scans.rows != 0 {
            (prior.epoch, scans.rows, scans.bytes)
        } else {
            return Ok(None);
        };
        let start = prefix(repo::GC_SCOPES, epoch);
        let mut it = self.db.raw_iterator();
        it.seek(&start);
        let mut writes = BTreeMap::new();
        let mut count = 0;
        let mut used = 0usize;
        let mut removed_pending = 0usize;
        while let Some(key) = it.key().filter(|key| key.starts_with(&start)) {
            if count == limits.rows {
                break;
            }
            validate_key(key, epoch)?;
            let raw = it.value().ok_or(Error::Corrupt("GC scope value"))?;
            if key.len() * 2 + raw.len() > MAX_DESCRIPTOR {
                return Err(Error::Corrupt("GC descriptor size"));
            }
            let scope = Scope::decode(raw)?;
            if retired && scope.disposition != Disposition::Done {
                return Err(Error::Corrupt("GC unfinished retiree"));
            }
            let pending = self.db.get_pinned(pending_key(key)).map_err(backend)?;
            if match scope.disposition {
                Disposition::Done => pending.is_some(),
                _ => pending.as_deref() != Some(&[][..]),
            } {
                return Err(Error::Corrupt("GC cleanup pending binding"));
            }
            let inspected = key.len() * 2 + raw.len();
            if used
                .checked_add(inspected)
                .and_then(|n| n.checked_add(1024))
                .is_none_or(|n| n > limits.bytes)
            {
                if count == 0 {
                    return Err(Error::ResourceLimit);
                }
                break;
            }
            used += inspected;
            checked_sub(&mut rows, 1)?;
            checked_sub(&mut bytes, key.len() + raw.len())?;
            if scope.disposition != Disposition::Done {
                removed_pending += 1;
            }
            writes.insert(key.to_vec(), None);
            writes.insert(pending_key(key), None);
            count += 1;
            it.next();
        }
        let empty = it.key().is_none_or(|key| !key.starts_with(&start));
        it.status().map_err(backend)?;
        if empty != (rows == 0) || (rows == 0 && bytes != 0) {
            return Err(Error::Corrupt("GC retirement count"));
        }
        let mut next = prior.clone();
        let current = next
            .scans
            .as_mut()
            .ok_or(Error::Corrupt("GC logical epoch"))?;
        if retired {
            if rows == 0 {
                current.retiring = None;
            } else {
                let r = current
                    .retiring
                    .as_mut()
                    .ok_or(Error::Corrupt("GC retiree"))?;
                r.rows = rows;
                r.bytes = bytes;
            }
        } else {
            current.rows = rows;
            current.bytes = bytes;
            checked_sub(&mut current.pending, removed_pending)?;
        }
        self.write_logical(&prior, &next, view.status(), writes, limits, check)?;
        Ok(Some(next))
    }
    pub(super) fn gc_start_discovery(
        &self,
        owner: &Arc<worker::Shared>,
    ) -> Result<Option<Discovery<'_>>, Error> {
        let guard = self.writer.lock().map_err(|_| backend_lock())?;
        self.ensure_policy_recovered()?;
        // Snapshot and exact-owner policy share one writer-serialized point.
        // It is held only for metadata discovery, never across a raw ask.
        let view = self.view_locked(&guard)?;
        let prior = view.retention()?;
        let mut next = prior.clone();
        let Some(scans) = &mut next.scans else {
            return Ok(None);
        };
        if next.phase == Phase::Cancelled {
            return Ok(None);
        }
        let enabled = self.gc_admission_enabled(Some(owner));
        if enabled {
            scans.discovery = Some(vec![]);
            scans.discovery_abandoned = false;
        } else {
            // A backend snapshot cannot survive owner stop/process reopen.
            // Disabled startup does not reconstruct any new scopes; the exact
            // already persisted pending scopes remain accepted and drain.
            if scans.discovery.is_none() {
                return Ok(None);
            }
            scans.discovery = None;
            scans.discovery_abandoned = true;
        }
        self.write_logical(
            &prior,
            &next,
            view.status(),
            BTreeMap::new(),
            Limits::default(),
            || Ok(()),
        )?;
        Ok(enabled.then_some(Discovery {
            epoch: next.epoch,
            view,
        }))
    }
    pub(super) fn gc_discovery_page(
        &self,
        discovery: &Discovery<'_>,
        limits: Limits,
        check: impl FnOnce() -> Result<(), Error>,
    ) -> Result<Option<State>, Error> {
        if limits.rows == 0 || limits.bytes == 0 {
            return Err(Error::ResourceLimit);
        }
        let guard = self.writer.lock().map_err(|_| backend_lock())?;
        self.ensure_policy_recovered()?;
        let view = self.view_locked(&guard)?;
        let prior = view.retention()?;
        let Some(scans) = &prior.scans else {
            return Ok(None);
        };
        let Some(cursor) = &scans.discovery else {
            return Ok(None);
        };
        if prior.phase == Phase::Cancelled || prior.epoch != discovery.epoch {
            return Ok(None);
        }
        if discovery.view.source().source_id() != self.source_id {
            return Err(Error::Corrupt("GC discovery source"));
        }
        let start = repo::key(repo::HEIGHTS, prior.height.to_be_bytes());
        let from = if cursor.is_empty() {
            start.clone()
        } else {
            let mut c = cursor.clone();
            c.push(0);
            c
        };
        let mut it = discovery.view.source().snapshot.raw_iterator();
        it.seek(&from);
        let mut next = prior.clone();
        let mut writes = BTreeMap::new();
        let mut count = 0;
        // Covers bounded state/control encoding and batch overhead. Each row
        // reserves all selected descriptors, even if some already exist.
        let mut used = 1024usize;
        let descriptors = (0..8).filter(|i| scans.selection.contains(*i)).count() * MAX_DESCRIPTOR;
        while let Some(key) = it.key().filter(|k| k.starts_with(&start)) {
            if count == limits.rows {
                break;
            }
            if key.len() != 41 || it.value() != Some(&[][..]) {
                return Err(Error::Corrupt("GC height index"));
            }
            let hash =
                Hash256::try_from(&key[9..]).map_err(|_| Error::Corrupt("GC height hash"))?;
            let row = (|| {
                let reserve = used
                    .checked_add(key.len())
                    .and_then(|n| n.checked_add(descriptors))
                    .ok_or(Error::ResourceLimit)?;
                let remaining = limits
                    .bytes
                    .checked_sub(reserve)
                    .ok_or(Error::ResourceLimit)?;
                let block = discovery
                    .view
                    .source()
                    .get_bounded(&repo::key(repo::BLOCKS, hash.0), remaining)?
                    .ok_or(Error::Missing(hash))?;
                let remaining = remaining
                    .checked_sub(block.len())
                    .ok_or(Error::ResourceLimit)?;
                let raw = discovery
                    .view
                    .source()
                    .get_bounded(&repo::key(repo::RECORDS, hash.0), remaining)?
                    .ok_or(Error::Missing(hash))?;
                let size = reserve
                    .checked_add(block.len())
                    .and_then(|n| n.checked_add(raw.len()))
                    .filter(|n| *n <= limits.bytes)
                    .ok_or(Error::ResourceLimit)?;
                Ok::<_, Error>((block, raw, size))
            })();
            let (block, raw, size) = match row {
                Ok(row) => row,
                Err(Error::ResourceLimit) if count != 0 => break,
                Err(error) => return Err(error),
            };
            let header = discovery.view.header_from_record(hash, &block)?.header;
            if header.common().height != prior.height {
                return Err(Error::Corrupt("GC indexed height"));
            }
            if matches!(header, ae_codec::headers::Header::Key(_)) {
                let record = repo::Record::decode(&raw)?;
                if header.common().state_hash != record.roots.state.hash().0 {
                    return Err(Error::Corrupt("GC scope state binding"));
                }
                seed(&self.db, &mut next, &mut writes, hash, &record.roots)?;
            }
            used = size;
            count += 1;
            next.scans
                .as_mut()
                .ok_or(Error::Corrupt("GC logical epoch"))?
                .discovery = Some(key.to_vec());
            it.next();
        }
        if it.key().is_none_or(|key| !key.starts_with(&start)) {
            let scans = next
                .scans
                .as_mut()
                .ok_or(Error::Corrupt("GC logical epoch"))?;
            scans.discovery = None;
            scans.complete_wave();
        }
        it.status().map_err(backend)?;
        self.write_logical(&prior, &next, view.status(), writes, limits, check)?;
        Ok(Some(next))
    }
    pub(super) fn validate_logical_gc(&self, state: &State) -> Result<(), Error> {
        for tag in [repo::GC_SCOPES, repo::GC_SCOPES_PENDING] {
            let mut it = self.db.raw_iterator();
            for reverse in [false, true] {
                if reverse {
                    it.seek_for_prev([tag + 1]);
                } else {
                    it.seek([tag]);
                }
                if let Some(key) = it.key().filter(|k| k.first() == Some(&tag)) {
                    if key.len() != KEY_BYTES {
                        return Err(Error::Corrupt("GC logical key"));
                    }
                    let epoch = u64::from_be_bytes(
                        key[1..9]
                            .try_into()
                            .map_err(|_| Error::Corrupt("GC logical epoch"))?,
                    );
                    let Some(scans) = &state.scans else {
                        return Err(Error::Corrupt("GC orphaned logical work"));
                    };
                    if epoch != state.epoch
                        && !scans.retiring.as_ref().is_some_and(|r| r.epoch == epoch)
                    {
                        return Err(Error::Corrupt("GC orphaned epoch"));
                    }
                }
                it.status().map_err(backend)?;
            }
        }
        let current = state.scans.as_ref();
        for (tag, expected) in [
            (repo::GC_SCOPES, current.is_some_and(|s| s.rows != 0)),
            (
                repo::GC_SCOPES_PENDING,
                current.is_some_and(|s| s.pending != 0),
            ),
        ] {
            let start = prefix(tag, state.epoch);
            let mut it = self.db.raw_iterator();
            it.seek(&start);
            if it.key().is_some_and(|k| k.starts_with(&start)) != expected {
                return Err(Error::Corrupt("GC logical presence"));
            }
            it.status().map_err(backend)?;
        }
        if let Some(retiring) = current.and_then(|s| s.retiring.as_ref()) {
            for (tag, expected) in [(repo::GC_SCOPES, true), (repo::GC_SCOPES_PENDING, false)] {
                let start = prefix(tag, retiring.epoch);
                let mut it = self.db.raw_iterator();
                it.seek(&start);
                if it.key().is_some_and(|k| k.starts_with(&start)) != expected {
                    return Err(Error::Corrupt("GC retiring presence"));
                }
                it.status().map_err(backend)?;
            }
        }
        if self
            .db
            .get_pinned(repo::GC_SCAN_CURSOR)
            .map_err(backend)?
            .is_some()
            && (state.phase == Phase::Cancelled || current.is_none_or(|s| s.pending == 0))
        {
            return Err(Error::Corrupt("GC orphaned scan cursor"));
        }
        if state.phase != Phase::Cancelled {
            load_work(&self.db, state)?;
        }
        Ok(())
    }
}
fn sibling(
    state: &State,
    block: ae_chain::publication::BlockInfo,
    change: &repo::Change,
    enabled: bool,
) -> bool {
    state.scans.is_some()
        && state.phase != Phase::Cancelled
        && enabled
        && block.kind == ae_chain::publication::Kind::Key
        && block.height == state.height
        && change.inserted == Some(block.hash)
        && change.old_tip == Some(change.new_tip)
}
// Called only inside the ordinary chain writer transaction. Update's typed
// publication context and records were produced by repository admission; no
// new consensus validation, root substitution or observer snapshot occurs here.
pub(super) fn insertion(
    db: &Database,
    update: &Update,
    state: &mut State,
    writes: &mut repo::Writes,
) -> Result<(), Error> {
    let Some(block) = update.publication().block else {
        return Ok(());
    };
    if !sibling(state, block, update.change(), db.gc_admission_enabled(None)) {
        return Ok(());
    }
    let raw = update
        .writes()
        .get(&repo::key(repo::RECORDS, block.hash.0))
        .and_then(Option::as_ref)
        .ok_or(Error::Corrupt("GC inserted state"))?;
    seed(
        &db.db,
        state,
        writes,
        block.hash,
        &repo::Record::decode(raw)?.roots,
    )
}

#[cfg(test)]
mod tests;
