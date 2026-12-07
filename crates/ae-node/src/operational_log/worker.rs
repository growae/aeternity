use super::*;
use ae_sync::observe::RotatingFile;
use std::{collections::BTreeMap, io::Write, path::Path, time::Duration};

pub(super) struct Outputs {
    files: BTreeMap<Sink, RotatingFile>,
    console: Box<dyn Write + Send>,
    rate: rate::Rate,
}
impl Outputs {
    pub fn open(
        root: &Path,
        limits: Limits,
        console: Box<dyn Write + Send>,
    ) -> Result<Self, Error> {
        std::fs::create_dir_all(root)?;
        let mut files = BTreeMap::new();
        for sink in Sink::ALL {
            files.insert(
                sink,
                RotatingFile::open(
                    root.join(sink.filename()),
                    limits.file_bytes,
                    if sink == Sink::General { 10 } else { 3 },
                )?,
            );
        }
        Ok(Self {
            files,
            console,
            rate: Default::default(),
        })
    }
    fn expire(&mut self, force: bool) -> Result<(), Error> {
        self.expire_at(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
            force,
        )
    }
    pub(super) fn expire_at(&mut self, now: Duration, force: bool) -> Result<(), Error> {
        let dropped = self.rate.expire(now.as_secs(), force);
        if dropped != 0 {
            let mut bytes = serde_json::to_vec(&serde_json::json!({"time_ms":now.as_millis(),"level":"warning","sink":Sink::General.filename(),"message":"operational log rate limit","dropped":dropped})).map_err(|_| Error::Encoding)?;
            bytes.push(b'\n');
            self.files
                .get_mut(&Sink::General)
                .expect("owned sink")
                .write_all(&bytes)?;
        }
        Ok(())
    }
    fn write(&mut self, r: &Record) -> Result<(bool, bool), Error> {
        self.write_at(
            r,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
    pub(super) fn write_at(&mut self, r: &Record, now: Duration) -> Result<(bool, bool), Error> {
        self.expire_at(now, false)?;
        let limited = r.file && r.sink == Sink::General && !self.rate.admit(r.hwm);
        if r.file && !limited {
            self.files
                .get_mut(&r.sink)
                .expect("owned sink")
                .write_all(&r.bytes)?;
        }
        if r.console {
            self.console.write_all(&r.bytes)?;
        }
        Ok(((r.file && !limited) || r.console, limited))
    }
    pub(super) fn flush(&mut self) -> Result<(), Error> {
        for file in self.files.values_mut() {
            file.flush()?;
        }
        self.console.flush()?;
        Ok(())
    }
}
pub(super) fn run(shared: Arc<Shared>, mut outputs: Outputs) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        process(&shared, &mut outputs)
    }))
    .unwrap_or(Err(Error::Worker));
    let mut state = lock(&shared.state);
    state.status.running = false;
    state.status.accepting = false;
    if let Err(error) = result {
        state.status.failure = Some(error.clone());
        while let Some(item) = state.queue.pop_front() {
            match item {
                Queued::Record(_) => {
                    state.status.failed_records = state.status.failed_records.saturating_add(1)
                }
                Queued::Flush(send) => {
                    let _ = send.send(Err(error.clone()));
                }
            }
        }
        state.status.queued_bytes = 0;
        state.status.queued = 0;
    }
    shared.wake.notify_all();
}
fn process(shared: &Shared, outputs: &mut Outputs) -> Result<(), Error> {
    loop {
        let next = {
            let mut state = lock(&shared.state);
            if state.queue.is_empty() && state.status.accepting {
                let (next, _) = shared
                    .wake
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap_or_else(|e| e.into_inner());
                state = next;
            }
            let item = state.queue.pop_front();
            if let Some(Queued::Record(r)) = &item {
                state.status.queued_bytes -= r.bytes.len();
            }
            state.status.queued = state.queue.len();
            let done = item.is_none() && !state.status.accepting;
            (item, done)
        };
        match next {
            (None, true) => {
                outputs.expire(true)?;
                return outputs.flush();
            }
            (None, false) => outputs.expire(false)?,
            (Some(Queued::Flush(send)), _) => {
                let result = outputs.flush();
                let _ = send.send(result.clone());
                result?;
            }
            (Some(Queued::Record(record)), _) => match outputs.write(&record) {
                Ok((written, limited)) => {
                    let mut state = lock(&shared.state);
                    state.status.written = state.status.written.saturating_add(u64::from(written));
                    state.status.rate_dropped =
                        state.status.rate_dropped.saturating_add(u64::from(limited));
                }
                Err(error) => {
                    let mut state = lock(&shared.state);
                    state.status.failed_records = state.status.failed_records.saturating_add(1);
                    return Err(error);
                }
            },
        }
    }
}
