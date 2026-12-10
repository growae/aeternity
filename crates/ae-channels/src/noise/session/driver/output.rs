use super::*;
use crate::noise::watermarks::Watermarks;
use std::{
    collections::{BTreeMap, VecDeque},
    io::IoSlice,
};

struct Writing {
    header: [u8; 2],
    bytes: Vec<u8>,
    used: usize,
    deadline: Instant,
    reply: Option<oneshot::Sender<Result<(), Error>>>,
    credits: OwnedSemaphorePermit,
}
impl Writing {
    fn remaining(&self) -> usize {
        self.bytes.len() + 2 - self.used
    }
    fn write(&mut self, socket: &TcpStream) -> Result<usize, Error> {
        if self.reply.as_ref().is_some_and(oneshot::Sender::is_closed) {
            return Err(Error::Cancelled);
        }
        let written = if self.used < 2 {
            socket.try_write_vectored(&[
                IoSlice::new(&self.header[self.used..]),
                IoSlice::new(&self.bytes),
            ])
        } else {
            socket.try_write(&self.bytes[self.used - 2..])
        };
        let n = match written {
            Ok(0) => return Err(Error::PeerClosed),
            Ok(n) => n,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                0
            }
            Err(e) => return Err(Error::Io(e.kind())),
        };
        self.used += n;
        if Instant::now() >= self.deadline {
            return Err(Error::Timeout);
        }
        Ok(n)
    }
    fn complete(self) {
        let Self {
            reply,
            bytes,
            credits,
            ..
        } = self;
        drop(bytes);
        drop(credits);
        if let Some(reply) = reply {
            let _ = reply.send(Ok(()));
        }
    }
}

pub(super) struct Output {
    frames: VecDeque<Writing>,
    deadlines: BTreeMap<Instant, usize>,
    vacant_credits: Option<OwnedSemaphorePermit>,
    pending: usize,
    busy: bool,
    watermarks: Watermarks,
}
impl Output {
    pub fn new(watermarks: Watermarks) -> Self {
        Self {
            frames: VecDeque::new(),
            deadlines: BTreeMap::new(),
            vacant_credits: None,
            pending: 0,
            busy: false,
            watermarks,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }
    pub fn pending(&self) -> usize {
        self.pending
    }
    pub fn can_accept(&self) -> bool {
        !self.busy
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadlines
            .first_key_value()
            .map(|(deadline, _)| *deadline)
    }
    pub fn cancelled(&self) -> bool {
        self.frames
            .iter()
            .any(|f| f.reply.as_ref().is_some_and(oneshot::Sender::is_closed))
    }
    pub fn push(
        &mut self,
        socket: &TcpStream,
        bytes: Vec<u8>,
        deadline: Instant,
        reply: Option<oneshot::Sender<Result<(), Error>>>,
        credits: OwnedSemaphorePermit,
    ) -> Result<(), Error> {
        self.frames.try_reserve(1).map_err(|_| Error::Capacity)?;
        let mut frame = Writing {
            header: (bytes.len() as u16).to_be_bytes(),
            bytes,
            used: 0,
            deadline,
            reply,
            credits,
        };
        if self.frames.is_empty() {
            // inet_drv accepts the remainder of a first partial send without
            // making the caller busy, even if it exceeds the high watermark.
            frame.write(socket)?;
            if frame.remaining() == 0 {
                self.release_storage();
                frame.complete();
                return Ok(());
            }
        } else {
            // A later enqueue can make that synchronous native send wait for
            // the low watermark. Admission to our application queue is separate.
            self.busy = self.pending + frame.remaining() >= self.watermarks.high;
        }
        self.pending += frame.remaining();
        *self.deadlines.entry(frame.deadline).or_default() += 1;
        self.frames.push_back(frame);
        if let Some(credits) = &mut self.vacant_credits
            && credits.num_permits() >= OUTGOING_METADATA
        {
            drop(credits.split(OUTGOING_METADATA));
        }
        Ok(())
    }
    pub fn write(&mut self, socket: &TcpStream) -> Result<(), Error> {
        let frame = self.frames.front_mut().expect("pending output");
        let written = frame.write(socket)?;
        self.pending -= written;
        if written > 0 && self.pending <= self.watermarks.low {
            self.busy = false;
        }
        if frame.remaining() == 0 {
            let mut frame = self.frames.pop_front().expect("finished output");
            let count = self
                .deadlines
                .get_mut(&frame.deadline)
                .expect("frame deadline");
            *count -= 1;
            if *count == 0 {
                self.deadlines.remove(&frame.deadline);
            }
            if self.frames.is_empty() {
                self.release_storage();
            } else {
                // VecDeque retains its slots when frames leave. Their metadata
                // allowance must remain owned until slots are reused or freed.
                let metadata = frame
                    .credits
                    .split(OUTGOING_METADATA)
                    .expect("frame credits");
                if let Some(credits) = &mut self.vacant_credits {
                    credits.merge(metadata);
                } else {
                    self.vacant_credits = Some(metadata);
                }
            }
            frame.complete();
        }
        Ok(())
    }
    fn release_storage(&mut self) {
        debug_assert!(self.frames.is_empty());
        debug_assert!(self.deadlines.is_empty());
        self.frames = VecDeque::new();
        self.deadlines = BTreeMap::new();
        self.vacant_credits = None;
    }
}

#[cfg(test)]
mod tests;
