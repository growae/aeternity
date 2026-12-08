use super::*;
use ae_sync::observe::RotatingFile;
use std::{collections::BTreeMap, io::Write, path::Path, time::Duration};

pub(super) struct Outputs {
    files: BTreeMap<Sink, RotatingFile>,
    console: Box<dyn Write + Send>,
    rate: rate::Rate,
    calendar: calendar::Daily,
    #[cfg(test)]
    pub(super) rotator: Option<Rotator>,
    #[cfg(test)]
    pub(super) synchronizer: Option<Synchronizer>,
}
impl Outputs {
    pub fn open(
        root: &Path,
        limits: Limits,
        console: Box<dyn Write + Send>,
        history_layout: Option<HistoryLayout>,
    ) -> Result<Self, Error> {
        Self::open_with_clock(
            root,
            limits,
            console,
            Box::new(calendar::SystemClock),
            history_layout,
        )
    }
    pub(super) fn open_with_clock(
        root: &Path,
        limits: Limits,
        console: Box<dyn Write + Send>,
        clock: Box<dyn calendar::Clock>,
        history_layout: Option<HistoryLayout>,
    ) -> Result<Self, Error> {
        // Fail visibly before opening output files if local time is unavailable.
        let calendar = calendar::Daily::new(clock)?;
        std::fs::create_dir_all(root)?;
        let layouts = history::select(root, history_layout)?;
        let mut files = BTreeMap::new();
        for sink in Sink::ALL {
            let path = root.join(sink.filename());
            let backups = if sink == Sink::General { 10 } else { 3 };
            let file = match layouts[&sink] {
                HistoryLayout::Native => {
                    RotatingFile::open_native(&path, limits.file_bytes, backups)
                }
                HistoryLayout::Legacy => RotatingFile::open(&path, limits.file_bytes, backups),
            }?;
            files.insert(sink, file.with_sync_on_rotation());
        }
        Ok(Self {
            files,
            console,
            rate: Default::default(),
            calendar,
            #[cfg(test)]
            rotator: None,
            #[cfg(test)]
            synchronizer: None,
        })
    }
    fn rotate_file(&mut self, sink: Sink) -> Result<(), Error> {
        let file = self.files.get_mut(&sink).expect("owned sink");
        #[cfg(test)]
        if let Some(rotate) = &mut self.rotator {
            return rotate(sink, file).map_err(Error::from);
        }
        file.rotate_now().map_err(Error::from)
    }
    fn rotate_due(&mut self) -> Result<(), Error> {
        if !self.calendar.due() {
            return Ok(());
        }
        // The single output owner serializes the seven files with writes. Keep
        // the first returned I/O error while attempting the other files once.
        let mut result = Ok(());
        for sink in Sink::ALL {
            let rotated = self.rotate_file(sink);
            result = result.and(rotated);
        }
        result?;
        // Native samples local time again after the handled rotation. A late
        // event rotates once, with no loop backfilling missed calendar days.
        self.calendar.rearm()?;
        Ok(())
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
            self.write_file(Sink::General, &bytes)?;
        }
        Ok(())
    }
    fn write_file(&mut self, sink: Sink, bytes: &[u8]) -> Result<(), Error> {
        let file = self.files.get_mut(&sink).expect("owned sink");
        // One bounded metadata/reopen check per actual file record, on this
        // owner thread. Rate-filtered records and console-only output do not
        // touch the file. A failed refresh never falls back to the old inode.
        file.refresh()?;
        file.write_all(bytes)?;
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
            self.write_file(r.sink, &r.bytes)?;
            // Native default sync_on=error is independent of the configured
            // display threshold. Metrics and rate warnings stay Info/Warning.
            if matches!(
                r.level,
                Level::Error | Level::Critical | Level::Alert | Level::Emergency
            ) {
                self.sync_file(r.sink)?;
            }
        }
        if r.console {
            self.console.write_all(&r.bytes)?;
        }
        Ok(((r.file && !limited) || r.console, limited))
    }
    fn sync_file(&mut self, sink: Sink) -> Result<(), Error> {
        let file = self.files.get_mut(&sink).expect("owned sink");
        #[cfg(test)]
        if let Some(sync) = &mut self.synchronizer {
            return sync(sink, file).map_err(Error::from);
        }
        file.sync_data().map_err(Error::from)
    }
    // Closing is stronger than an ordinary queued Flush acknowledgement. Try
    // every owned file even if one reports an I/O error, then retain the first
    // failure. Never refresh/reopen paths or replay records during close.
    fn finish(&mut self) -> Result<(), Error> {
        let mut result = Ok(());
        for sink in Sink::ALL {
            let flushed = self
                .files
                .get_mut(&sink)
                .expect("owned sink")
                .flush()
                .map_err(Error::from);
            result = result.and(flushed);
            let synced = self.sync_file(sink);
            result = result.and(synced);
        }
        let console = self.console.flush().map_err(Error::from);
        result.and(console)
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
    // Processing has ended. Close admission before potentially slow final I/O,
    // keeping a terminal error visible while this worker still owns cleanup.
    {
        let mut state = lock(&shared.state);
        state.status.accepting = false;
        if let Err(error) = &result {
            state.status.failure = Some(error.clone());
        }
    }
    // The same worker retains final synchronization even after a write error
    // or panic. A previous error stays primary; close cannot replay the bytes.
    let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| outputs.finish()))
        .unwrap_or(Err(Error::Worker));
    let result = result.and(finished);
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
                    send.send(Err(error.clone()));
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
        // Due calendar work wins before the next queued item, but does not
        // interrupt an in-progress write. Eligibility is captured here: work
        // already claimed before a concurrent close remains owned through join.
        // Once closing is observed, drain the accepted prefix without another
        // calendar event. No timer calculation or I/O owns this lock.
        let accepting = { lock(&shared.state).status.accepting };
        if accepting {
            outputs.rotate_due()?;
        }
        let wait = outputs.calendar.remaining().min(Duration::from_millis(100));
        let next = {
            let mut state = lock(&shared.state);
            if state.queue.is_empty() && state.status.accepting {
                let (next, _) = shared
                    .wake
                    .wait_timeout(state, wait)
                    .unwrap_or_else(|e| e.into_inner());
                drop(next);
                None
            } else {
                let item = state.queue.pop_front();
                if let Some(Queued::Record(r)) = &item {
                    state.status.queued_bytes -= r.bytes.len();
                }
                state.status.queued = state.queue.len();
                Some(item)
            }
        };
        match next {
            None => outputs.expire(false)?,
            Some(None) => {
                outputs.expire(true)?;
                return Ok(());
            }
            Some(Some(Queued::Flush(send))) => {
                let result = outputs.flush();
                send.send(result.clone());
                result?;
            }
            Some(Some(Queued::Record(record))) => match outputs.write(&record) {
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

#[cfg(test)]
type Synchronizer = Box<dyn FnMut(Sink, &mut RotatingFile) -> io::Result<()> + Send>;

#[cfg(test)]
type Rotator = Box<dyn FnMut(Sink, &mut RotatingFile) -> io::Result<()> + Send>;
