use super::*;
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    pty::{self, OpenptFlags},
    termios::{self, Termios, Winsize},
};
use std::{fs::File, os::unix::ffi::OsStrExt};

struct Tty {
    master: File,
    slave: File,
    original: Termios,
    flags: OFlags,
    child: Client,
}
impl Tty {
    fn new(path: &std::path::Path) -> Self {
        let master = pty::openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
        rustix::io::fcntl_setfd(&master, rustix::io::FdFlags::CLOEXEC).unwrap();
        pty::grantpt(&master).unwrap();
        pty::unlockpt(&master).unwrap();
        let name = pty::ptsname(&master, Vec::new()).unwrap();
        let slave = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(std::ffi::OsStr::from_bytes(name.to_bytes()))
            .unwrap();
        let original = termios::tcgetattr(&slave).unwrap();
        let flags = fcntl_getfl(&slave).unwrap();
        termios::tcsetwinsize(
            &slave,
            Winsize {
                ws_row: 24,
                ws_col: 80,
                ws_xpixel: 0,
                ws_ypixel: 0,
            },
        )
        .unwrap();
        fcntl_setfl(&master, fcntl_getfl(&master).unwrap() | OFlags::NONBLOCK).unwrap();
        let child = Client(
            command(path)
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        Self {
            master: master.into(),
            slave,
            original,
            flags,
            child,
        }
    }
    fn until(&mut self, marker: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut result = Vec::new();
        let mut buf = [0; 4096];
        loop {
            match self.master.read(&mut buf) {
                Ok(0) => panic!("PTY closed: {}", String::from_utf8_lossy(&result)),
                Ok(n) => {
                    result.extend_from_slice(&buf[..n]);
                    assert!(result.len() <= 1 << 20);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => (),
                Err(e) => panic!("{e}: {}", String::from_utf8_lossy(&result)),
            }
            if String::from_utf8_lossy(&result).contains(marker) {
                return String::from_utf8(result).unwrap();
            }
            assert!(
                Instant::now() < deadline,
                "PTY did not show {marker:?}: {}",
                String::from_utf8_lossy(&result)
            );
            thread::sleep(Duration::from_millis(5));
        }
    }
    fn send(&mut self, bytes: &[u8]) {
        self.master.write_all(bytes).unwrap();
    }
    fn signal(&self, signal: rustix::process::Signal) {
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(self.child.0.id() as i32).unwrap(),
            signal,
        )
        .unwrap();
    }
    fn exited(&mut self, code: i32) {
        self.child.wait(code);
        let now = termios::tcgetattr(&self.slave).unwrap();
        assert_eq!(now.input_modes, self.original.input_modes);
        assert_eq!(now.output_modes, self.original.output_modes);
        assert_eq!(now.control_modes, self.original.control_modes);
        // XNU tty.c sets PENDIN on the raw -> canonical transition, even when
        // the saved termios does not contain it. It is transient kernel state.
        // Compare every configurable local-mode bit, without flushing input.
        #[cfg(target_os = "macos")]
        let mask = termios::LocalModes::PENDIN;
        #[cfg(not(target_os = "macos"))]
        let mask = termios::LocalModes::empty();
        assert_eq!(now.local_modes & !mask, self.original.local_modes & !mask);
        assert_eq!(
            format!("{:?}", now.special_codes),
            format!("{:?}", self.original.special_codes)
        );
        assert_eq!(now.input_speed(), self.original.input_speed());
        assert_eq!(now.output_speed(), self.original.output_speed());
        // XNU also exposes the read-only FWASWRITTEN bit after the first write
        // (bsd/sys/fcntl.h). Nonblocking, access and all other bits must match.
        #[cfg(target_os = "macos")]
        let state = OFlags::from_bits_retain(0x0001_0000);
        #[cfg(not(target_os = "macos"))]
        let state = OFlags::empty();
        assert_eq!(
            fcntl_getfl(&self.slave).unwrap() & !state,
            self.flags & !state
        );
    }
}

#[test]
fn real_terminal_completion_editing_unicode_history_cancel_resize_and_exit() {
    let (_lab, directory, process) = start();
    let mut tty = Tty::new(&directory.path());
    let banner = tty.until("\x1b[");
    let native: Value = serde_json::from_str(include_str!(
        "../../fixtures/erlang_interactive_banner.json"
    ))
    .unwrap();
    assert!(
        banner.starts_with(native["banner"].as_str().unwrap()),
        "{banner:?}"
    );
    assert!(
        !termios::tcgetattr(&tty.slave)
            .unwrap()
            .local_modes
            .contains(termios::LocalModes::ICANON)
    );
    tty.send(b"\t");
    let menu = tty.until("admin");
    assert!(menu.contains("show"));
    tty.send(b"sh\t");
    tty.until("show ");
    tty.send(b"tx_pool size\r");
    tty.until("All : 0\r\n\r\n[ok]");
    // A split arrow sequence must remain one key; remove an erroneous suffix.
    tty.send(b"show tx_pool sizeZ\x1b");
    tty.until("sizeZ");
    tty.send(b"[");
    thread::sleep(Duration::from_millis(30));
    tty.send(b"D\x1b[3~\r");
    tty.until("All : 0\r\n\r\n[ok]");
    tty.send(b"\x1b[A\r");
    tty.until("All : 0\r\n\r\n[ok]");
    let unicode = "show tx_pool size👩‍💻";
    for b in unicode.bytes() {
        tty.send(&[b]);
    }
    tty.send(b"\x7f\r");
    tty.until("All : 0\r\n\r\n[ok]");
    tty.send(b"admin tx_pool set minimum_gas_price 2000000\x03ignored");
    tty.until("[cancelled]");
    tty.send(b"show tx_pool miner_gas_price\r");
    tty.until("1000000000\r\n\r\n[ok]");
    tty.send(b"show tx_pool size");
    tty.until("show tx_pool size");
    termios::tcsetwinsize(
        &tty.slave,
        Winsize {
            ws_row: 8,
            ws_col: 12,
            ws_xpixel: 0,
            ws_ypixel: 0,
        },
    )
    .unwrap();
    tty.signal(rustix::process::Signal::WINCH);
    tty.until("\x1b[2K");
    tty.send(b"\r");
    tty.until("All : 0\r\n\r\n[ok]");
    tty.send(b"exit\r");
    tty.exited(0);
    stop(process);
}

#[test]
fn real_terminal_restores_flags_on_eof_errors_and_termination_signals() {
    let directory = socket::Directory::new();
    for (bytes, signal, code) in [
        (b"\x04".as_slice(), None, 0),
        (b"exit\r".as_slice(), None, 0),
        (b"show\r".as_slice(), None, 1),
        (b"\xff".as_slice(), None, 1),
        (b"draft".as_slice(), Some(rustix::process::Signal::INT), 130),
        (
            b"draft".as_slice(),
            Some(rustix::process::Signal::TERM),
            143,
        ),
        (b"draft".as_slice(), Some(rustix::process::Signal::HUP), 129),
        (
            b"draft".as_slice(),
            Some(rustix::process::Signal::QUIT),
            131,
        ),
    ] {
        let mut tty = Tty::new(&directory.path());
        tty.until("\x1b[");
        tty.send(bytes);
        if let Some(signal) = signal {
            tty.until("draft");
            tty.signal(signal);
        }
        tty.exited(code);
    }
}

#[test]
fn terminal_interrupts_pending_requests_and_backpressured_output_without_replay() {
    use std::os::unix::net::UnixListener;
    for response in [false, true] {
        let directory = socket::Directory::new();
        let listener = UnixListener::bind(directory.path()).unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut tty = Tty::new(&directory.path());
        tty.until("\x1b[");
        tty.send(b"admin tx_pool set minimum_gas_price 2000000\r");
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut accepted = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline);
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("{e}"),
            }
        };
        accepted.set_nonblocking(false).unwrap();
        accepted
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut length = [0; 4];
        accepted.read_exact(&mut length).unwrap();
        let length = u32::from_be_bytes(length) as usize;
        assert!(length < 1024);
        let mut frame = vec![0; length];
        accepted.read_exact(&mut frame).unwrap();
        let request: Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(request[1], "admin tx_pool set minimum_gas_price 2000000");
        if response {
            accepted
                .set_write_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            accepted.write_all(&[0]).unwrap();
            accepted.write_all(&(256u32 << 10).to_be_bytes()).unwrap();
            accepted.write_all(&vec![b'x'; 256 << 10]).unwrap();
            // Leave the PTY master unread: the bounded output writer must yield
            // to termination even when the kernel output queue is full.
            thread::sleep(Duration::from_millis(100));
        }
        tty.signal(rustix::process::Signal::TERM);
        tty.exited(143);
        let mut error = String::new();
        tty.child
            .0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut error)
            .unwrap();
        assert!(error.contains("may still complete"));
        assert!(matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock));
    }
}
