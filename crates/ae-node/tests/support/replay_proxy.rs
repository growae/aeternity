#![forbid(unsafe_code)]
// Compiled into a temporary executable by the configured HTTP tests. Relay
// AEW1 frames unchanged to the real worker, pausing a chosen broker request.
// This file is also included as a module so ordinary fmt/Clippy check it.
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

struct Owned(Option<Child>);
impl Drop for Owned {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn main() -> io::Result<()> {
    let worker = fs::read_to_string("worker")?;
    let mut child = Owned(Some(
        Command::new(worker)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?,
    ));
    let process = child.0.as_mut().unwrap();
    let pids = format!("{} {}", std::process::id(), process.id());
    let mut ordinal = 1;
    loop {
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(format!("child-{ordinal}"))
        {
            Ok(mut file) => {
                file.write_all(pids.as_bytes())?;
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => ordinal += 1,
            Err(e) => return Err(e),
        }
    }
    let gate = fs::read_to_string("gate")?;
    let (stage, selected) = gate.split_once(' ').unwrap();
    let selected: usize = selected.parse().unwrap();
    let mut input = process.stdin.take().unwrap();
    let mut output = process.stdout.take().unwrap();
    let _forward = thread::spawn(move || io::copy(&mut io::stdin().lock(), &mut input));
    let mut destination = io::stdout().lock();
    let mut paused = false;
    loop {
        // ae-sync dry_run::process::wire: kind, u64 request id, u32 size.
        let mut header = [0_u8; 13];
        if output.read(&mut header[..1])? == 0 {
            break;
        }
        output.read_exact(&mut header[1..])?;
        let length = u32::from_be_bytes(header[9..].try_into().unwrap()) as usize;
        if length > 8 << 20 || !matches!(header[0], 2 | 4) {
            return Err(io::Error::other("invalid worker frame"));
        }
        let mut body = vec![0; length];
        output.read_exact(&mut body)?;
        let point = match stage {
            "state" => body.len() == 33 && body[0] <= 7,
            "complete" => body == [129, 1],
            _ => return Err(io::Error::other("invalid gate stage")),
        };
        if !paused && ordinal == selected && header[0] == 2 && point {
            fs::write("entered.tmp", format!("{pids} {ordinal} {}", body[0]))?;
            fs::rename("entered.tmp", "entered")?;
            let deadline = Instant::now() + Duration::from_secs(12);
            while !fs::exists("continue")? {
                if Instant::now() >= deadline {
                    fs::write("expired", [])?;
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "test gate expired"));
                }
                thread::sleep(Duration::from_millis(2));
            }
            paused = true;
        }
        destination.write_all(&header)?;
        destination.write_all(&body)?;
        destination.flush()?;
    }
    let status = child.0.as_mut().unwrap().wait()?;
    child.0.take();
    if !status.success() {
        return Err(io::Error::other(format!("worker failed: {status}")));
    }
    Ok(())
}
