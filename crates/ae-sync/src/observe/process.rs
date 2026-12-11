//! Rust OS-process telemetry. Names explicitly distinguish these observations
//! from aec_monitor_metrics_probe's BEAM statistics. An unavailable group keeps
//! its last actual values and publishes available=0; no missing value becomes 0.
use super::{registry, runtime_probe};
use crate::routing::{Entry, Name, Part};
pub use ae_cpu_host::process::{Cpu, DiskIo, Error as SourceError, Memory, Snapshot};
use std::{
    sync::{Arc, Condvar, Mutex, Weak},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::watch;

const SUFFIXES: [&str; 10] = [
    "memory.resident_bytes",
    "memory.virtual_bytes",
    "threads",
    "cpu.user_us",
    "cpu.system_us",
    "disk_io.read_bytes",
    "disk_io.write_bytes",
    "memory.available",
    "cpu.available",
    "disk_io.available",
];
pub fn name(suffix: &str) -> Name {
    ["ae", "epoch", "rust", "process"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect()
}
pub fn entries() -> Vec<Entry> {
    SUFFIXES
        .iter()
        .map(|suffix| Entry {
            name: name(suffix),
            kind: "gauge".into(),
            enabled: true,
        })
        .collect()
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Registry(registry::Error),
    Spawn,
    Panicked,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Info {
    pub running: bool,
    pub ready: bool,
    pub closing: bool,
    pub joined: bool,
    pub samples: u64,
    pub failed_groups: u64,
    pub publication_errors: u64,
    pub last: Option<Snapshot>,
    pub sampled_at: Option<Instant>,
    pub last_error: Option<Error>,
}
struct Shared {
    stopped: Mutex<bool>,
    wake: Condvar,
    state: watch::Sender<Info>,
}
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    state: watch::Receiver<Info>,
}
impl Client {
    pub fn info(&self) -> Info {
        self.state.borrow().clone()
    }
    pub async fn changed(&mut self) {
        let _ = self.state.changed().await;
    }
    pub fn shutdown(&self) {
        *self
            .shared
            .stopped
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = true;
        self.shared.state.send_modify(|s| {
            s.closing = true;
            s.ready = false;
        });
        self.shared.wake.notify_all();
    }
}
pub struct Owner {
    client: Client,
    thread: Option<JoinHandle<()>>,
}
type Source = Arc<dyn Fn() -> Snapshot + Send + Sync>;
impl Owner {
    pub fn spawn(store: &Arc<registry::Store>) -> Result<Self, Error> {
        Self::start(
            store,
            Arc::new(ae_cpu_host::process::read),
            runtime_probe::FIRST_UPDATE,
            runtime_probe::UPDATE_INTERVAL,
        )
    }
    fn start(
        store: &Arc<registry::Store>,
        source: Source,
        first: Duration,
        repeat: Duration,
    ) -> Result<Self, Error> {
        let mut created = vec![];
        let mut generations = [None; 10];
        for (index, suffix) in SUFFIXES.iter().enumerate().skip(7) {
            let n = name(suffix);
            match store.create_measured_gauge(&n, 0) {
                Ok(generation) => generations[index] = Some(generation),
                Err(error) => {
                    for n in created {
                        let _ = store.remove(&n);
                    }
                    return Err(Error::Registry(error));
                }
            }
            created.push(n);
        }
        let (state, view) = watch::channel(Info {
            running: true,
            ..Default::default()
        });
        let shared = Arc::new(Shared {
            stopped: Mutex::new(false),
            wake: Condvar::new(),
            state,
        });
        let client = Client {
            shared: shared.clone(),
            state: view,
        };
        let weak = Arc::downgrade(store);
        let spawned = thread::Builder::new()
            .name("ae-process-metrics".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run(&shared, weak, source, first, repeat, generations)
                }));
                shared.state.send_modify(|s| {
                    s.running = false;
                    s.ready = false;
                    if result.is_err() {
                        s.last_error = Some(Error::Panicked);
                    }
                });
            });
        match spawned {
            Ok(thread) => Ok(Self {
                client,
                thread: Some(thread),
            }),
            Err(_) => {
                for n in created {
                    let _ = store.remove(&n);
                }
                Err(Error::Spawn)
            }
        }
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }
    pub fn finish(&mut self) {
        self.client.shutdown();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        self.client.shared.state.send_modify(|s| s.joined = true);
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.finish();
    }
}

fn values(s: Snapshot) -> [Option<u64>; 10] {
    [
        s.memory.ok().map(|v| v.resident_bytes),
        s.memory.ok().map(|v| v.virtual_bytes),
        s.memory.ok().map(|v| v.threads),
        s.cpu.ok().map(|v| v.user_us),
        s.cpu.ok().map(|v| v.system_us),
        s.disk_io.ok().map(|v| v.read_bytes),
        s.disk_io.ok().map(|v| v.write_bytes),
        Some(u64::from(s.memory.is_ok())),
        Some(u64::from(s.cpu.is_ok())),
        Some(u64::from(s.disk_io.is_ok())),
    ]
}
fn run(
    shared: &Shared,
    weak: Weak<registry::Store>,
    source: Source,
    first: Duration,
    repeat: Duration,
    mut generations: [Option<u64>; 10],
) {
    let mut collisions = [false; 10];
    let mut delay = first;
    loop {
        if *shared.stopped.lock().unwrap_or_else(|e| e.into_inner()) {
            break;
        }
        let snapshot = source();
        let sampled_at = Instant::now();
        if *shared.stopped.lock().unwrap_or_else(|e| e.into_inner()) {
            break;
        }
        let Some(store) = weak.upgrade() else {
            shared
                .state
                .send_modify(|s| s.last_error = Some(Error::Registry(registry::Error::Closed)));
            break;
        };
        let mut errors = 0_u64;
        let mut last_error = None;
        for (i, value) in values(snapshot).into_iter().enumerate() {
            let Some(value) = value else {
                continue;
            };
            let n = name(SUFFIXES[i]);
            let result = match generations[i] {
                Some(generation) => store.update_measured_gauge(&n, generation, value),
                None if collisions[i] => Err(registry::Error::Exists),
                None => {
                    let result = store.create_measured_gauge(&n, value);
                    match &result {
                        Ok(generation) => generations[i] = Some(*generation),
                        Err(registry::Error::Exists) => collisions[i] = true,
                        _ => (),
                    }
                    result.map(|_| ())
                }
            };
            if let Err(error) = result {
                errors += 1;
                last_error = Some(Error::Registry(error));
            }
        }
        drop(store);
        shared.state.send_modify(|s| {
            s.samples = s.samples.saturating_add(1);
            s.failed_groups = s.failed_groups.saturating_add(
                u64::from(snapshot.memory.is_err())
                    + u64::from(snapshot.cpu.is_err())
                    + u64::from(snapshot.disk_io.is_err()),
            );
            s.publication_errors = s.publication_errors.saturating_add(errors);
            s.last = Some(snapshot);
            s.sampled_at = Some(sampled_at);
            s.last_error = last_error;
            s.ready = !s.closing;
        });
        let deadline = Instant::now() + delay;
        delay = repeat;
        let mut stopped = shared.stopped.lock().unwrap_or_else(|e| e.into_inner());
        while !*stopped && Instant::now() < deadline {
            let wait = deadline.saturating_duration_since(Instant::now());
            stopped = shared
                .wake
                .wait_timeout(stopped, wait)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        if *stopped {
            break;
        }
    }
}
#[cfg(test)]
mod tests;
