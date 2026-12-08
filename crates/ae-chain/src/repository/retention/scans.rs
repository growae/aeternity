use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retiring {
    pub epoch: u64,
    pub height: u64,
    pub selection: Selection,
    pub rows: u64,
    pub bytes: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scans {
    pub selection: Selection,
    pub pending: u64,
    pub rows: u64,
    pub bytes: u64,
    pub visits: u64,
    pub visited_bytes: u64,
    pub wave: u64,
    pub completed_wave: u64,
    // Some(empty) starts a bounded enabled-startup HEIGHTS reconciliation.
    pub discovery: Option<Vec<u8>>,
    // A lost startup snapshot was not reconstructed under a disabled owner.
    // Persisted scopes can drain, but this is not a completed discovery wave.
    pub discovery_abandoned: bool,
    pub retiring: Option<Retiring>,
}
impl Scans {
    pub fn new(selection: Selection) -> Self {
        Self {
            selection,
            pending: 0,
            rows: 0,
            bytes: 0,
            visits: 0,
            visited_bytes: 0,
            wave: 1,
            completed_wave: 0,
            discovery: None,
            discovery_abandoned: false,
            retiring: None,
        }
    }
    pub fn complete_wave(&mut self) {
        if self.pending == 0 && self.discovery.is_none() && !self.discovery_abandoned {
            self.completed_wave = self.wave;
        }
    }
    pub(super) fn value(&self) -> Value {
        list(vec![
            number(u64::from(self.selection.0)),
            number(self.pending),
            number(self.rows),
            number(self.bytes),
            number(self.visits),
            number(self.visited_bytes),
            number(self.wave),
            number(self.completed_wave),
            list(self.discovery.iter().map(binary).collect()),
            list(
                self.retiring
                    .iter()
                    .map(|r| {
                        list(vec![
                            number(r.epoch),
                            number(r.height),
                            number(u64::from(r.selection.0)),
                            number(r.rows),
                            number(r.bytes),
                        ])
                    })
                    .collect(),
            ),
            number(u64::from(self.discovery_abandoned)),
        ])
    }
    pub(super) fn from_value(value: &Value) -> Result<Self, Error> {
        let f = fields(value, 11)?;
        let discovery = match items(&f[8])? {
            [] => None,
            [v] => Some(blob(v)?.to_vec()),
            _ => return Err(Error::Corrupt("GC discovery")),
        };
        let retiring = match items(&f[9])? {
            [] => None,
            [v] => {
                let r = fields(v, 5)?;
                Some(Retiring {
                    epoch: integer(&r[0])?,
                    height: integer(&r[1])?,
                    selection: selection(&r[2])?,
                    rows: integer(&r[3])?,
                    bytes: integer(&r[4])?,
                })
            }
            _ => return Err(Error::Corrupt("GC retiring epoch")),
        };
        Ok(Self {
            selection: selection(&f[0])?,
            pending: integer(&f[1])?,
            rows: integer(&f[2])?,
            bytes: integer(&f[3])?,
            visits: integer(&f[4])?,
            visited_bytes: integer(&f[5])?,
            wave: integer(&f[6])?,
            completed_wave: integer(&f[7])?,
            discovery,
            discovery_abandoned: match integer(&f[10])? {
                0 => false,
                1 => true,
                _ => return Err(Error::Corrupt("GC discovery disposition")),
            },
            retiring,
        })
    }
    pub(super) fn valid(&self, state: &State) -> bool {
        state.epoch != 0
            && self.pending <= self.rows
            && size(self.rows, self.bytes)
            && self.wave != 0
            && self.completed_wave <= self.wave
            && self.wave - self.completed_wave <= 1
            && (self.pending == 0 || self.wave != self.completed_wave)
            && (self.pending != 0
                || self.discovery.is_some()
                || state.phase == Phase::Cancelled
                || self.discovery_abandoned
                || self.completed_wave == self.wave)
            && (0..8).all(|i| !self.selection.contains(i) || state.floors[i] == state.height)
            && self.discovery.as_ref().is_none_or(|cursor| {
                state.phase != Phase::Cancelled
                    && !self.discovery_abandoned
                    && (cursor.is_empty()
                        || (cursor.len() == 41
                            && cursor[0] == HEIGHTS
                            && cursor[1..9] == state.height.to_be_bytes()))
            })
            && self.retiring.as_ref().is_none_or(|r| {
                r.epoch.checked_add(1) == Some(state.epoch)
                    && r.height <= state.height
                    && r.rows != 0
                    && size(r.rows, r.bytes)
            })
    }
}
fn selection(value: &Value) -> Result<Selection, Error> {
    let mask = u8::try_from(integer(value)?).map_err(|_| Error::Corrupt("GC selection"))?;
    if mask == 0 || (mask & 16 != 0) != (mask & 64 != 0) || (mask & 32 != 0) != (mask & 128 != 0) {
        return Err(Error::Corrupt("GC selection"));
    }
    Ok(Selection(mask))
}
fn size(rows: u64, bytes: u64) -> bool {
    (rows == 0) == (bytes == 0) && rows.checked_mul(160).is_some_and(|max| bytes <= max)
}

#[cfg(test)]
mod tests;
