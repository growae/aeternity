// Durable, node-local encrypted channel state. Separate from canonical roots.
use super::*;
use ae_channels::cache::{self, Id, Persisted, Store};
use ae_types::AccountPublicKey;

const RECORDS: u8 = 26;
const METADATA: &[u8] = b"\0channel-cache";
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub records: usize,
    pub bytes: usize,
    pub cache: cache::Limits,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            records: 8192,
            bytes: 256 << 20,
            cache: Default::default(),
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    AlreadyRunning,
    Storage(Error),
}
impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self::Storage(e)
    }
}
fn key(id: Id) -> Vec<u8> {
    let mut key = prefix(id.channel);
    key.extend_from_slice(id.account.as_ref());
    key
}
fn prefix(channel: [u8; 32]) -> Vec<u8> {
    repo::key(RECORDS, channel)
}
fn account(key: &[u8]) -> Result<AccountPublicKey, Error> {
    if key.len() != 65 || key[0] != RECORDS {
        return Err(Error::Corrupt("channel cache key"));
    }
    Ok(AccountPublicKey(key[33..].try_into().expect("checked key")))
}
fn record_error(error: cache::RecordError) -> Error {
    match error {
        cache::RecordError::Capacity => Error::ResourceLimit,
        cache::RecordError::Malformed => Error::Corrupt("channel cache record"),
    }
}
#[derive(Clone, Copy, Default)]
struct Metadata {
    records: u64,
    bytes: u64,
}
impl Metadata {
    fn encode(self) -> [u8; 17] {
        let mut raw = [0; 17];
        raw[0] = 1;
        raw[1..9].copy_from_slice(&self.records.to_be_bytes());
        raw[9..].copy_from_slice(&self.bytes.to_be_bytes());
        raw
    }
    fn read(db: &Database) -> Result<Self, Error> {
        let Some(raw) = db.db.get_pinned(METADATA).map_err(backend)? else {
            return Ok(Self::default());
        };
        if raw.len() != 17 || raw[0] != 1 {
            return Err(Error::Corrupt("channel cache metadata"));
        }
        Ok(Self {
            records: u64::from_be_bytes(raw[1..9].try_into().unwrap()),
            bytes: u64::from_be_bytes(raw[9..].try_into().unwrap()),
        })
    }
    fn check(self, limits: Limits) -> Result<Self, Error> {
        if self.records > limits.records as u64 || self.bytes > limits.bytes as u64 {
            return Err(Error::ResourceLimit);
        }
        Ok(self)
    }
}
pub struct Writer {
    db: Arc<Database>,
    limits: Limits,
    _lease: Arc<()>,
}
impl Writer {
    pub fn start(db: Arc<Database>, limits: Limits) -> Result<Self, Failure> {
        if limits.records == 0
            || limits.records > 1_000_000
            || limits.bytes == 0
            || limits.bytes > 1 << 30
            || limits.cache.record_bytes().is_none_or(|n| n > 16 << 20)
        {
            return Err(Error::ResourceLimit.into());
        }
        let lease = Arc::new(());
        {
            let mut owner = db.channel_cache_owner.lock().map_err(|_| backend_lock())?;
            if owner.upgrade().is_some() {
                return Err(Failure::AlreadyRunning);
            }
            *owner = Arc::downgrade(&lease);
        }
        Metadata::read(&db)?.check(limits)?;
        Ok(Self {
            db,
            limits,
            _lease: lease,
        })
    }
    fn read(&self, id: Id, mut limits: cache::Limits) -> Result<Option<Persisted>, Error> {
        limits.state.max_input_bytes = limits
            .state
            .max_input_bytes
            .min(self.limits.cache.state.max_input_bytes);
        limits.option_bytes = limits.option_bytes.min(self.limits.cache.option_bytes);
        limits.option_entries = limits.option_entries.min(self.limits.cache.option_entries);
        let Some(raw) = self.db.db.get_pinned(key(id)).map_err(backend)? else {
            return Ok(None);
        };
        if raw.len() > limits.record_bytes().ok_or(Error::ResourceLimit)? {
            return Err(Error::ResourceLimit);
        }
        Persisted::decode(&raw, limits)
            .map(Some)
            .map_err(record_error)
    }
    fn commit(&self, batch: WriteBatch) -> Result<(), Error> {
        self.db
            .db
            .write_opt(batch, &write_options())
            .map_err(backend)
    }
    fn write_with(
        &mut self,
        id: Id,
        value: &Persisted,
        limits: cache::Limits,
        commit: impl FnOnce(&Self, WriteBatch) -> Result<(), Error>,
    ) -> Result<(), Error> {
        value.validate(self.limits.cache).map_err(record_error)?;
        let raw = value.encode(limits).map_err(record_error)?;
        let key = key(id);
        let _guard = self.db.writer.lock().map_err(|_| backend_lock())?;
        self.db.ensure_policy_recovered()?;
        let previous = self.db.db.get_pinned(&key).map_err(backend)?;
        let mut metadata = Metadata::read(&self.db)?;
        metadata.records = metadata
            .records
            .checked_add(u64::from(previous.is_none()))
            .ok_or(Error::ResourceLimit)?;
        metadata.bytes = metadata
            .bytes
            .checked_sub(previous.as_ref().map_or(0, |p| p.len() as u64))
            .and_then(|n| n.checked_add(raw.len() as u64))
            .ok_or(Error::Corrupt("channel cache accounting"))?;
        metadata.check(self.limits)?;
        let mut batch = WriteBatch::default();
        batch.put(key, raw);
        batch.put(METADATA, metadata.encode());
        commit(self, batch)
    }
    fn remove_with(
        &mut self,
        id: Id,
        commit: impl FnOnce(&Self, WriteBatch) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let _guard = self.db.writer.lock().map_err(|_| backend_lock())?;
        self.db.ensure_policy_recovered()?;
        let key = key(id);
        let previous = self.db.db.get_pinned(&key).map_err(backend)?;
        let mut metadata = Metadata::read(&self.db)?;
        if let Some(previous) = previous {
            metadata.records = metadata
                .records
                .checked_sub(1)
                .ok_or(Error::Corrupt("channel cache count"))?;
            metadata.bytes = metadata
                .bytes
                .checked_sub(previous.len() as u64)
                .ok_or(Error::Corrupt("channel cache bytes"))?;
        }
        let mut batch = WriteBatch::default();
        batch.delete(key);
        batch.put(METADATA, metadata.encode());
        commit(self, batch)
    }
}
impl Store for Writer {
    type Error = Error;
    fn load(&self, id: Id, limits: cache::Limits) -> Result<Option<Persisted>, Error> {
        self.read(id, limits)
    }
    fn write(&mut self, id: Id, value: &Persisted, limits: cache::Limits) -> Result<(), Error> {
        self.write_with(id, value, limits, Self::commit)
    }
    fn remove(&mut self, id: Id) -> Result<(), Error> {
        self.remove_with(id, Self::commit)
    }
    fn delete_channel(&mut self, channel: [u8; 32]) -> Result<(), Error> {
        let _guard = self.db.writer.lock().map_err(|_| backend_lock())?;
        self.db.ensure_policy_recovered()?;
        let prefix = prefix(channel);
        let mut iter = self.db.db.raw_iterator();
        iter.seek(&prefix);
        let mut metadata = Metadata::read(&self.db)?;
        let mut batch = WriteBatch::default();
        let mut count = 0usize;
        while let Some(key) = iter.key().filter(|k| k.starts_with(&prefix)) {
            account(key)?;
            count += 1;
            if count > self.limits.records {
                return Err(Error::ResourceLimit);
            }
            let len = iter
                .value()
                .ok_or(Error::Corrupt("channel cache value"))?
                .len();
            metadata.records = metadata
                .records
                .checked_sub(1)
                .ok_or(Error::Corrupt("channel cache count"))?;
            metadata.bytes = metadata
                .bytes
                .checked_sub(len as u64)
                .ok_or(Error::Corrupt("channel cache bytes"))?;
            batch.delete(key);
            iter.next();
        }
        iter.status().map_err(backend)?;
        batch.put(METADATA, metadata.encode());
        self.commit(batch)
    }
    fn accounts(&self, channel: [u8; 32], maximum: usize) -> Result<Vec<AccountPublicKey>, Error> {
        let prefix = prefix(channel);
        let mut iter = self.db.db.raw_iterator();
        iter.seek(&prefix);
        let mut keys = Vec::new();
        while let Some(key) = iter.key().filter(|k| k.starts_with(&prefix)) {
            if keys.len() >= maximum.min(self.limits.records) {
                return Err(Error::ResourceLimit);
            }
            keys.push(account(key)?);
            iter.next();
        }
        iter.status().map_err(backend)?;
        Ok(keys)
    }
}
#[cfg(test)]
mod tests;
