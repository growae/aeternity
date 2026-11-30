use super::{Failure, REQUEST_BYTES, Result, Settings};
use ae_sync::child_process::Child;
use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use serde_json::json;
use std::{
    io::{self, PipeReader, PipeWriter, Read, Write},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

pub(in crate::configuration::custom) struct Session {
    child: Option<Child>,
    input: Option<PipeWriter>,
    output: PipeReader,
    deadline: Instant,
    next: u32,
    failed: bool,
}
impl Session {
    pub(in crate::configuration::custom) fn new(settings: &Settings) -> Result<Self> {
        settings.validate()?;
        let deadline = Instant::now() + settings.timeout;
        let (output, output_child) = io::pipe().map_err(transport)?;
        let (input_child, input) = io::pipe().map_err(transport)?;
        for result in [
            fcntl_setfl(
                &output,
                fcntl_getfl(&output).map_err(transport)? | OFlags::NONBLOCK,
            ),
            fcntl_setfl(
                &input,
                fcntl_getfl(&input).map_err(transport)? | OFlags::NONBLOCK,
            ),
        ] {
            result.map_err(transport)?;
        }
        check(deadline)?;
        let mut command = Command::new(&settings.worker);
        command
            .arg("--stdio-v3")
            .env_clear()
            .stdin(Stdio::from(input_child))
            .stdout(Stdio::from(output_child))
            .stderr(Stdio::null());
        let child =
            Child::spawn(command).map_err(|_| Failure::Unsupported("schema worker unavailable"))?;
        let mut session = Self {
            child: Some(child),
            input: Some(input),
            output,
            deadline,
            next: 0,
            failed: false,
        };
        let bootstrap = json!({"version":3,"build":crate::release::BUILD,"roots":settings.additional_roots.iter().map(|r|STANDARD.encode(r)).collect::<Vec<_>>(),"trust_paths":settings.trust_paths});
        session.send(&bootstrap.to_string().into_bytes())?;
        let mut identity = [0; 68];
        session.read(&mut identity)?;
        if &identity[..4] != b"AES3" || &identity[4..] != crate::release::BUILD.as_bytes() {
            return Err(Failure::Unsupported("schema worker build mismatch"));
        }
        Ok(session)
    }
    pub(in crate::configuration::custom) fn fetch(
        &mut self,
        url: &str,
        maximum: usize,
    ) -> Result<Vec<u8>> {
        let result = self.exchange(url, maximum);
        if !matches!(result, Ok(_) | Err(Failure::Invalid)) {
            self.failed = true;
        }
        result
    }
    fn exchange(&mut self, url: &str, maximum: usize) -> Result<Vec<u8>> {
        if self.failed {
            return Err(Failure::Unsupported("schema worker failed session"));
        }
        if self.next >= 64 || maximum > crate::configuration::MAX_BYTES {
            return Err(Failure::Limit("schema worker requests"));
        }
        self.send(
            &json!({"id":self.next,"url":url,"maximum":maximum})
                .to_string()
                .into_bytes(),
        )?;
        let mut header = [0; 9];
        self.read(&mut header)?;
        let id = u32::from_be_bytes(header[..4].try_into().unwrap());
        let length = u32::from_be_bytes(header[5..].try_into().unwrap()) as usize;
        if id != self.next {
            return Err(Failure::Unsupported("schema worker response ID"));
        }
        if length > maximum {
            return Err(Failure::Limit("schema worker response"));
        }
        if header[4] > 3 || (header[4] != 0 && length != 0) {
            return Err(Failure::Unsupported("schema worker protocol"));
        }
        let mut body = vec![0; length];
        self.read(&mut body)?;
        self.next += 1;
        match header[4] {
            0 => Ok(body),
            1 => Err(Failure::Invalid),
            2 => Err(Failure::Limit("schema HTTP resources")),
            _ => Err(Failure::Unsupported("schema native transport")),
        }
    }
    fn send(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() > REQUEST_BYTES {
            return Err(Failure::Limit("schema worker request"));
        }
        self.write(&(bytes.len() as u32).to_be_bytes())?;
        self.write(bytes)
    }
    fn write(&mut self, mut bytes: &[u8]) -> Result<()> {
        while !bytes.is_empty() {
            check(self.deadline)?;
            match self
                .input
                .as_mut()
                .ok_or(Failure::Unsupported("schema worker input"))?
                .write(bytes)
            {
                Ok(0) => return Err(Failure::Unsupported("schema worker input")),
                Ok(n) => bytes = &bytes[n..],
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => pause(self.deadline)?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                Err(e) if e.kind() == io::ErrorKind::BrokenPipe => return Err(self.ended()?),
                Err(e) => return Err(transport(e)),
            }
        }
        Ok(())
    }
    fn read(&mut self, mut bytes: &mut [u8]) -> Result<()> {
        while !bytes.is_empty() {
            check(self.deadline)?;
            match self.output.read(bytes) {
                Ok(0) => return Err(self.ended()?),
                Ok(n) => bytes = &mut bytes[n..],
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => pause(self.deadline)?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                Err(e) => return Err(transport(e)),
            }
        }
        Ok(())
    }
    fn ended(&mut self) -> Result<Failure> {
        while !self
            .child
            .as_mut()
            .ok_or(Failure::Unsupported("schema worker already stopped"))?
            .exited()
            .map_err(|_| Failure::Unsupported("schema worker ownership"))?
        {
            pause(self.deadline)?;
        }
        let status = self
            .child
            .take()
            .unwrap()
            .finish()
            .map_err(|_| Failure::Unsupported("schema worker shutdown"))?;
        Ok(
            if status
                .code()
                .and_then(ae_worker_heap::Exit::from_code)
                .is_some()
            {
                Failure::Limit("schema worker heap")
            } else {
                Failure::Unsupported("schema worker protocol")
            },
        )
    }
    pub(in crate::configuration::custom) fn finish(mut self) -> Result<()> {
        self.input.take();
        if self.child.is_none() {
            return Ok(());
        }
        if self.failed {
            self.child
                .take()
                .unwrap()
                .finish()
                .map_err(|_| Failure::Unsupported("schema worker shutdown"))?;
            return Ok(());
        }
        // Evaluation between fetches is not network work. Give EOF/exit a
        // separate bounded drain; ordinary completion must not hide extra data.
        let deadline = Instant::now() + Duration::from_millis(250);
        loop {
            check(deadline)?;
            let mut byte = [0];
            match self.output.read(&mut byte) {
                Ok(0) => break,
                Ok(_) => return Err(Failure::Unsupported("schema worker trailing response")),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => pause(deadline)?,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                Err(e) => return Err(transport(e)),
            }
        }
        while !self
            .child
            .as_mut()
            .unwrap()
            .exited()
            .map_err(|_| Failure::Unsupported("schema worker ownership"))?
        {
            pause(deadline)?;
        }
        let status = self
            .child
            .take()
            .unwrap()
            .finish()
            .map_err(|_| Failure::Unsupported("schema worker shutdown"))?;
        if status
            .code()
            .and_then(ae_worker_heap::Exit::from_code)
            .is_some()
        {
            return Err(Failure::Limit("schema worker heap"));
        }
        if !status.success() {
            return Err(Failure::Unsupported("schema worker exit"));
        }
        Ok(())
    }
}
fn transport(_: impl std::fmt::Debug) -> Failure {
    Failure::Unsupported("schema worker transport")
}
fn check(deadline: Instant) -> Result<()> {
    if Instant::now() >= deadline {
        Err(Failure::Limit("schema network deadline"))
    } else {
        Ok(())
    }
}
fn pause(deadline: Instant) -> Result<()> {
    check(deadline)?;
    std::thread::sleep(
        Duration::from_millis(2).min(deadline.saturating_duration_since(Instant::now())),
    );
    Ok(())
}
