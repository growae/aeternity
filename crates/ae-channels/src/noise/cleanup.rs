use std::{
    collections::VecDeque,
    io,
    net::TcpStream,
    sync::{Arc, Condvar, Mutex},
    thread::JoinHandle,
    time::Duration,
};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    pub capacity: usize,
    pub active: usize,
    pub retiring: usize,
    pub workers: usize,
    pub closed: bool,
    pub joined: bool,
    pub failed: bool,
}

struct Job {
    socket: TcpStream,
    retained: Option<Box<dyn Send>>,
    complete: watch::Sender<bool>,
}
enum Slot {
    Vacant,
    Live(Job),
    Ready(Job),
    Closing,
}
struct State {
    closed: bool,
    failed: bool,
    slots: Vec<Slot>,
    ready_slots: VecDeque<usize>,
}
struct Shared {
    state: Mutex<State>,
    ready: Condvar,
    // Workers retain Shared until all admitted descriptors have closed. Even
    // owner cancellation leaves their join handles with that same custody.
    workers: Mutex<Vec<JoinHandle<()>>>,
}

/// Bounded ownership of sockets whose last close may wait in the operating
/// system. Reserve custody before setting linger; finish joins every worker.
pub struct Owner(Handle);
#[derive(Clone)]
pub struct Handle(Arc<Shared>);
impl std::fmt::Debug for Handle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.status().fmt(f)
    }
}
impl Owner {
    pub fn new(capacity: usize, workers: usize) -> io::Result<Self> {
        if !(1..=65_536).contains(&capacity) || !(1..=32).contains(&workers) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket cleanup limits",
            ));
        }
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(capacity)
            .map_err(io::Error::other)?;
        slots.resize_with(capacity, || Slot::Vacant);
        let mut ready_slots = VecDeque::new();
        ready_slots
            .try_reserve_exact(capacity)
            .map_err(io::Error::other)?;
        let handle = Handle(Arc::new(Shared {
            state: Mutex::new(State {
                closed: false,
                failed: false,
                slots,
                ready_slots,
            }),
            ready: Condvar::new(),
            workers: Mutex::new(Vec::with_capacity(workers)),
        }));
        for index in 0..workers {
            let shared = handle.0.clone();
            match std::thread::Builder::new()
                .name(format!("ae-channel-close-{index}"))
                .spawn(move || run(shared))
            {
                Ok(worker) => handle
                    .0
                    .workers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(worker),
                Err(error) => {
                    handle.close();
                    // Nothing can have been admitted before new returns.
                    for worker in handle
                        .0
                        .workers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .drain(..)
                    {
                        let _ = worker.join();
                    }
                    return Err(error);
                }
            }
        }
        Ok(Self(handle))
    }
    pub fn handle(&self) -> Handle {
        self.0.clone()
    }
    pub fn close(&self) {
        self.0.close();
    }
    pub async fn finish(&self) {
        self.0.finish().await;
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.close();
    }
}
impl Handle {
    pub fn close(&self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed = true;
        self.0.ready.notify_all();
    }
    pub fn status(&self) -> Status {
        self.reap();
        let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        let active = state
            .slots
            .iter()
            .filter(|slot| !matches!(slot, Slot::Vacant))
            .count();
        let retiring = state
            .slots
            .iter()
            .filter(|slot| matches!(slot, Slot::Ready(_) | Slot::Closing))
            .count();
        let workers = self
            .0
            .workers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        Status {
            capacity: state.slots.len(),
            active,
            retiring,
            workers,
            closed: state.closed,
            joined: state.closed && active == 0 && workers == 0,
            failed: state.failed,
        }
    }
    /// A cancelled wait keeps the actual workers and their join handles owned.
    pub async fn finish(&self) {
        self.close();
        loop {
            if self.status().joined {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    fn reap(&self) {
        let failed = {
            let mut workers = self.0.workers.lock().unwrap_or_else(|e| e.into_inner());
            let mut failed = false;
            let mut index = 0;
            while index < workers.len() {
                if workers[index].is_finished() {
                    failed |= workers.swap_remove(index).join().is_err();
                } else {
                    index += 1;
                }
            }
            failed
        };
        if failed {
            self.0
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .failed = true;
        }
    }
    pub(crate) fn register(&self, socket: &tokio::net::TcpSocket) -> io::Result<Lease> {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed || state.failed {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "socket cleanup closed",
            ));
        }
        let index = state
            .slots
            .iter()
            .position(|slot| matches!(slot, Slot::Vacant))
            .ok_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "socket cleanup capacity"))?;
        let socket = duplicate(socket)?;
        let (complete, receiver) = watch::channel(false);
        state.slots[index] = Slot::Live(Job {
            socket,
            retained: None,
            complete,
        });
        Ok(Lease {
            shared: self.0.clone(),
            index,
            complete: receiver,
        })
    }
}

pub(crate) struct Lease {
    shared: Arc<Shared>,
    index: usize,
    complete: watch::Receiver<bool>,
}
impl Lease {
    pub fn completion(&self) -> watch::Receiver<bool> {
        self.complete.clone()
    }
    pub fn retain(&self, retained: Box<dyn Send>) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let Slot::Live(job) = &mut state.slots[self.index] else {
            unreachable!("owned live socket");
        };
        assert!(job.retained.is_none());
        job.retained = Some(retained);
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let Slot::Live(job) = std::mem::replace(&mut state.slots[self.index], Slot::Closing) else {
            unreachable!("owned socket cleanup lease");
        };
        state.slots[self.index] = Slot::Ready(job);
        // Each occupied slot can enter this preallocated FIFO only once. New
        // connections reusing low indices cannot overtake older close jobs.
        state.ready_slots.push_back(self.index);
        drop(state);
        self.shared.ready.notify_one();
    }
}

fn run(shared: Arc<Shared>) {
    loop {
        let (index, job) = {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(index) = state.ready_slots.pop_front() {
                    let Slot::Ready(job) =
                        std::mem::replace(&mut state.slots[index], Slot::Closing)
                    else {
                        unreachable!()
                    };
                    break (index, job);
                }
                if state.closed && state.slots.iter().all(|slot| matches!(slot, Slot::Vacant)) {
                    return;
                }
                state = shared.ready.wait(state).unwrap_or_else(|e| e.into_inner());
            }
        };
        let Job {
            socket,
            retained,
            complete,
        } = job;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // This is the final descriptor. Nothing awaits or acquires the
            // pool mutex while the operating system closes it.
            drop(socket);
            drop(retained);
        }));
        {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.failed |= result.is_err();
            state.slots[index] = Slot::Vacant;
        }
        complete.send_replace(true);
        shared.ready.notify_all();
    }
}

#[cfg(unix)]
pub(crate) fn duplicate(socket: &tokio::net::TcpSocket) -> io::Result<TcpStream> {
    use std::os::fd::AsFd;
    Ok(socket.as_fd().try_clone_to_owned()?.into())
}
#[cfg(windows)]
pub(crate) fn duplicate(socket: &tokio::net::TcpSocket) -> io::Result<TcpStream> {
    use std::os::windows::io::AsSocket;
    Ok(socket.as_socket().try_clone_to_owned()?.into())
}

#[cfg(test)]
mod tests;
