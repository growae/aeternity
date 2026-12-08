use crate::{Error, Limit, Ticks};

// Private five-operation custody seam. System alone implements Mach calls.
pub(super) trait Backend {
    type Buffer;
    fn host(&mut self) -> u32;
    fn query(&mut self, host: u32) -> Result<Self::Buffer, Error>;
    fn copy(&mut self, buffer: &Self::Buffer, limit: Limit) -> Result<Vec<Ticks>, Error>;
    fn release_buffer(&mut self, buffer: Self::Buffer) -> Result<(), Error>;
    fn release_host(&mut self, host: u32) -> Result<(), Error>;
}

struct Capture<'a, B: Backend> {
    backend: &'a mut B,
    host: Option<u32>,
    buffer: Option<B::Buffer>,
}
impl<B: Backend> Capture<'_, B> {
    fn release(&mut self) -> Result<(), Error> {
        let buffer = self
            .buffer
            .take()
            .map(|buffer| self.backend.release_buffer(buffer));
        // Attempt host release even when buffer release returned an error.
        let host = self.host.take().map(|host| self.backend.release_host(host));
        buffer.unwrap_or(Ok(()))?;
        host.unwrap_or(Ok(()))?;
        Ok(())
    }
}
impl<B: Backend> Drop for Capture<'_, B> {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

pub(super) fn read<B: Backend>(backend: &mut B, limit: Limit) -> Result<Vec<Ticks>, Error> {
    let host = backend.host();
    // SDK MACH_PORT_NULL means no right; MACH_PORT_DEAD is not a valid right.
    // Do not issue query/deallocation for either or invent a kernel error code.
    if host == 0 || host == u32::MAX {
        return Err(Error::HostUnavailable);
    }
    let mut capture = Capture {
        backend,
        host: Some(host),
        buffer: None,
    };
    let copied = match capture.backend.query(host) {
        Ok(buffer) => {
            capture.buffer = Some(buffer);
            capture
                .backend
                .copy(capture.buffer.as_ref().unwrap(), limit)
        }
        Err(error) => Err(error),
    };
    capture.release()?;
    copied
}

pub(super) fn layout(cpus: u32, words: u32, present: bool, limit: Limit) -> Result<usize, Error> {
    let cpus = cpus as usize;
    if cpus > limit.get() {
        return Err(Error::Limit);
    }
    if cpus == 0 || !present || words as usize != cpus * 4 {
        return Err(Error::Shape);
    }
    Ok(cpus)
}

pub(super) fn copy_words(words: &[i32], cpus: u32, limit: Limit) -> Result<Vec<Ticks>, Error> {
    let len = u32::try_from(words.len()).map_err(|_| Error::Limit)?;
    let cpus = layout(cpus, len, true, limit)?;
    let mut result = Vec::with_capacity(cpus);
    for (cpu, row) in words.chunks_exact(4).enumerate() {
        // SDK USER=0, SYSTEM=1, IDLE=2, NICE=3. Signed transport words retain
        // the original unsigned 32-bit tick pattern.
        result.push(Ticks {
            cpu: cpu as u32,
            user: row[0] as u32,
            system: row[1] as u32,
            idle: row[2] as u32,
            nice: row[3] as u32,
            ..Ticks::default()
        });
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
