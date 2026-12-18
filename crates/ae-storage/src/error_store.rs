use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const INTERVAL_MS: u64 = 10_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub table: String,
    pub key: Vec<u8>,
    pub reason: Vec<u8>,
    pub timestamp_ms: u64,
}

#[derive(Clone, Copy, Debug)]
pub enum Selector<'a> {
    Key(&'a str, &'a [u8]),
    Table(&'a str),
}

type Tables = HashMap<String, HashMap<Vec<u8>, Vec<Entry>>>;

// The legacy bag is opt-in. A database open never starts this worker.
pub struct ErrorStore {
    tables: Arc<Mutex<Tables>>,
    stop: mpsc::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl ErrorStore {
    pub fn start() -> io::Result<Self> {
        Self::with_interval(Duration::from_millis(INTERVAL_MS))
    }

    fn with_interval(interval: Duration) -> io::Result<Self> {
        let tables = Arc::new(Mutex::new(Tables::new()));
        let shared = Arc::clone(&tables);
        let (stop, signal) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("ae-db-error-store".into())
            .spawn(move || {
                while let Err(mpsc::RecvTimeoutError::Timeout) = signal.recv_timeout(interval) {
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis();
                    let mut tables = shared.lock().unwrap_or_else(|e| e.into_inner());
                    collect(&mut tables, u64::try_from(now).unwrap_or(u64::MAX));
                }
            })?;
        Ok(Self {
            tables,
            stop,
            worker: Some(worker),
        })
    }

    pub fn record(&self, entry: Entry) {
        let mut tables = self.tables.lock().unwrap_or_else(|e| e.into_inner());
        let rows = tables
            .entry(entry.table.clone())
            .or_default()
            .entry(entry.key.clone())
            .or_default();
        // ETS bag suppresses identical objects, including their timestamp.
        if !rows.contains(&entry) {
            rows.push(entry);
        }
    }

    pub fn check(&self, selectors: &[Selector<'_>]) -> Vec<Entry> {
        let mut tables = self.tables.lock().unwrap_or_else(|e| e.into_inner());
        let mut found = Vec::new();
        for &selector in selectors {
            match selector {
                Selector::Key(table, key) => {
                    if let Some(keys) = tables.get_mut(table) {
                        if let Some(rows) = keys.remove(key) {
                            found.extend(rows);
                        }
                        if keys.is_empty() {
                            tables.remove(table);
                        }
                    }
                }
                Selector::Table(table) => {
                    if let Some(keys) = tables.remove(table) {
                        found.extend(keys.into_values().flatten());
                    }
                }
            }
        }
        found
    }
}

impl Drop for ErrorStore {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn collect(tables: &mut Tables, now_ms: u64) {
    let limit = now_ms.saturating_sub(INTERVAL_MS);
    tables.retain(|_, keys| {
        keys.retain(|_, rows| {
            rows.retain(|row| row.timestamp_ms >= limit);
            !rows.is_empty()
        });
        !keys.is_empty()
    });
}

#[cfg(test)]
mod tests;
