use super::{Arguments, input::Decoder, invalid, io, render};
use crate::cli::{
    self,
    editor::{Editor, Event, History},
};
use rustix::{
    fd::OwnedFd,
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    io::{Errno, fcntl_dupfd_cloexec},
    termios::{self, OptionalActions, Termios},
};
use std::{io::IsTerminal, time::Duration};

// Aeternity aecli:banner/1, fa2a6d7. Copyright Aeternity developers.
// ISC: repository LICENSE. Newlines preserve the original banner bytes.
const BANNER: &str = concat!(
    "\r\n\n",
    "     _            _                           _   _\r\n",
    "    / \\     ___  | |_    ___   _ __   _ __   (_) | |_   _   _ \r\n",
    "   / _ \\   / _ \\ | __|  / _ \\ | '__| | '_ \\  | | | __| | | | |\r\n",
    "  / ___ \\ |  __/ | |_  |  __/ | |    | | | | | | | |_  | |_| |\r\n",
    " /_/   \\_\\ \\___|  \\__|  \\___| |_|    |_| |_| |_|  \\__|  \\__, |\r\n",
    "                                                        |___/ \r\n",
    "\r\nWelcome to the Aeternity system CLI\r\n\n",
    "Hit TAB at any time to see available options\r\n\r\n",
);

struct Terminal {
    input: OwnedFd,
    output: OwnedFd,
    input_flags: OFlags,
    output_flags: OFlags,
    original: Option<Termios>,
    active: bool,
    restored: bool,
}
impl Terminal {
    fn open() -> io::Result<Self> {
        let stdin = io::stdin();
        let stdout = io::stdout();
        let active = stdin.is_terminal() && stdout.is_terminal();
        let input = fcntl_dupfd_cloexec(&stdin, 3)?;
        let output = fcntl_dupfd_cloexec(&stdout, 3)?;
        // Capture both before changing either: stdin/stdout may share an
        // open file description. Restore those flags as well as termios.
        let input_flags = fcntl_getfl(&input)?;
        let output_flags = fcntl_getfl(&output)?;
        let original = active.then(|| termios::tcgetattr(&input)).transpose()?;
        let terminal = Self {
            input,
            output,
            input_flags,
            output_flags,
            original,
            active,
            restored: false,
        };
        if let Some(original) = &terminal.original {
            let mut raw = original.clone();
            raw.make_raw();
            termios::tcsetattr(&terminal.input, OptionalActions::Now, &raw)?;
        }
        fcntl_setfl(&terminal.input, input_flags | OFlags::NONBLOCK)?;
        fcntl_setfl(&terminal.output, output_flags | OFlags::NONBLOCK)?;
        Ok(terminal)
    }
    fn columns(&self) -> u16 {
        termios::tcgetwinsize(&self.output)
            .map_or(80, |w| if w.ws_col == 0 { 80 } else { w.ws_col })
    }
    fn restore(&mut self) -> io::Result<()> {
        if self.restored {
            return Ok(());
        }
        // Attempt every restoration even if one fails. Drop retries a failure.
        let a = self.original.as_ref().map_or(Ok(()), |t| {
            termios::tcsetattr(&self.input, OptionalActions::Now, t)
        });
        let b = fcntl_setfl(&self.output, self.output_flags);
        let c = fcntl_setfl(&self.input, self.input_flags);
        let result = a.and(b).and(c).map_err(Into::into);
        self.restored = result.is_ok();
        result
    }
    async fn read(&self, bytes: &mut [u8]) -> io::Result<usize> {
        loop {
            match rustix::io::read(&self.input, &mut *bytes) {
                Ok(n) => return Ok(n),
                Err(Errno::AGAIN | Errno::INTR) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    async fn write(&self, mut bytes: &[u8]) -> io::Result<()> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !bytes.is_empty() {
            if tokio::time::Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "CLI output stalled",
                ));
            }
            match rustix::io::write(&self.output, &bytes[..bytes.len().min(16 << 10)]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "CLI output closed",
                    ));
                }
                Ok(n) => {
                    bytes = &bytes[n..];
                    tokio::task::yield_now().await;
                }
                Err(Errno::AGAIN | Errno::INTR) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    async fn redraw(&self, prompt: &str, editor: &Editor) -> io::Result<()> {
        if self.active {
            self.write(
                render::line(prompt, editor.line(), editor.cursor(), self.columns()).as_bytes(),
            )
            .await?;
        }
        Ok(())
    }
    async fn text(&self, text: &str) -> io::Result<()> {
        if !self.active {
            return self.write(text.as_bytes()).await;
        }
        // Keep remote values from injecting terminal control sequences. Stream
        // bounded UTF-8 chunks instead of allocating an escaped 2 MiB response.
        let mut buffer = String::with_capacity(4096);
        let mut cr = false;
        for c in text.chars() {
            match c {
                '\n' => {
                    if !cr {
                        buffer.push('\r');
                    }
                    buffer.push('\n');
                }
                '\r' | '\t' => buffer.push(c),
                c if c.is_control() => buffer.extend(c.escape_default()),
                c => buffer.push(c),
            }
            cr = c == '\r';
            if buffer.len() >= 4000 {
                self.write(buffer.as_bytes()).await?;
                buffer.clear();
            }
        }
        self.write(buffer.as_bytes()).await
    }
}
impl Drop for Terminal {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

pub async fn run(arguments: Arguments) -> io::Result<u8> {
    use tokio::signal::unix::{SignalKind, signal};
    // Install all cooperative termination handlers before changing the tty.
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    let mut quit = signal(SignalKind::quit())?;
    let mut resize = signal(SignalKind::window_change())?;
    let mut terminal = Terminal::open()?;
    let result = tokio::select! {
        biased;
        _ = interrupt.recv() => Ok(130),
        _ = terminate.recv() => Ok(143),
        _ = hangup.recv() => Ok(129),
        _ = quit.recv() => Ok(131),
        result = session(&arguments, &terminal, &mut resize) => result,
    };
    if let Err(restoration) = terminal.restore() {
        return Err(io::Error::other(match result {
            Err(error) => format!("{error}; terminal restoration failed: {restoration}"),
            Ok(_) => format!("terminal restoration failed: {restoration}"),
        }));
    }
    if matches!(result, Ok(129 | 130 | 131 | 143)) {
        eprintln!(
            "CLI interrupted; a submitted command may still complete. Do not automatically repeat it."
        );
    }
    result
}

async fn session(
    arguments: &Arguments,
    terminal: &Terminal,
    resize: &mut tokio::signal::unix::Signal,
) -> io::Result<u8> {
    let host = gethostname::gethostname().to_string_lossy().into_owned();
    let hostname: String = host.chars().filter(|c| !c.is_control()).take(255).collect();
    let prompt = format!("{hostname}> ");
    let mut editor = Editor::default();
    let mut history = History::default();
    let mut decoder = Decoder::default();
    let mut last_cr = false;
    let mut bytes = [0; 256];
    if terminal.active {
        terminal.write(BANNER.as_bytes()).await?;
    }
    terminal.redraw(&prompt, &editor).await?;
    loop {
        let count = tokio::select! {
            count = terminal.read(&mut bytes) => count?,
            _ = resize.recv(), if terminal.active => { terminal.redraw(&prompt, &editor).await?; continue; }
        };
        if count == 0 {
            decoder.finish()?;
            if terminal.active {
                terminal
                    .write(
                        render::line(
                            &prompt,
                            editor.line(),
                            editor.line().len(),
                            terminal.columns(),
                        )
                        .as_bytes(),
                    )
                    .await?;
            }
            return match editor.finish() {
                Event::Line(line) if line.is_empty() => Ok(0),
                Event::Line(line) => execute(arguments, terminal, &line)
                    .await
                    .map(|result| result.code()),
                _ => Err(invalid(
                    "CLI line exceeds the 8192-byte limit; command was not executed",
                )),
            };
        }
        for byte in &bytes[..count] {
            let Some(c) = decoder.byte(*byte)? else {
                continue;
            };
            // Treat CRLF as one submission, including across read boundaries.
            if c == '\n' && last_cr {
                last_cr = false;
                continue;
            }
            last_cr = c == '\r';
            let event = if terminal.active {
                // Echo the completed line before finish takes its allocation.
                if matches!(c, '\n' | '\r') {
                    terminal
                        .write(
                            render::line(
                                &prompt,
                                editor.line(),
                                editor.line().len(),
                                terminal.columns(),
                            )
                            .as_bytes(),
                        )
                        .await?;
                }
                editor.input(c)
            } else if matches!(c, '\n' | '\r') {
                editor.finish()
            } else if c.is_control() && c != '\t' {
                return Err(invalid(
                    "control character in piped CLI input; command was not executed",
                ));
            } else {
                editor.insert(c.encode_utf8(&mut [0; 4]))
            };
            match event {
                Event::More => (),
                Event::Beep => {
                    if terminal.active {
                        terminal.write(b"\x07").await?;
                    }
                }
                Event::Redraw => terminal.redraw(&prompt, &editor).await?,
                Event::Complete => {
                    let completion = cli::complete(editor.text_before());
                    match completion {
                        Ok(completion) => {
                            if !completion.found && !editor.text_before().trim().is_empty() {
                                terminal.write(b"\x07").await?;
                            }
                            terminal.redraw(&prompt, &editor).await?;
                            terminal.text(&completion.menu).await?;
                            if editor.insert(&completion.extra) == Event::Beep {
                                terminal.write(b"\x07").await?;
                            }
                        }
                        Err(_) => terminal.write(b"\x07").await?,
                    }
                    terminal.redraw(&prompt, &editor).await?;
                }
                Event::Cancel => {
                    terminal.write(b"\r\n\r\n[cancelled]\r\n").await?;
                    editor.reset(&history);
                    // Native cancellation discards the rest of this input chunk.
                    decoder = Decoder::default();
                    last_cr = false;
                    break;
                }
                Event::Stop => {
                    terminal.write(b"\r\n").await?;
                    return Ok(0);
                }
                Event::Rejected => {
                    if !terminal.active {
                        return Err(invalid(
                            "CLI line exceeds the 8192-byte limit; command was not executed",
                        ));
                    }
                    terminal.write(b"\r\nCLI line exceeds the 8192-byte limit; command was not executed\r\n[error]\r\n").await?;
                    editor.reset(&history);
                }
                Event::Line(line) => {
                    match execute(arguments, terminal, &line).await? {
                        Executed::Exit => return Ok(0),
                        Executed::Failure if !terminal.active => return Ok(1),
                        _ => (),
                    }
                    history.push(line);
                    editor.reset(&history);
                }
            }
        }
        terminal.redraw(&prompt, &editor).await?;
        // A continuous pipe/paste cannot starve signals and the socket reactor.
        tokio::task::yield_now().await;
    }
}
enum Executed {
    Success,
    Failure,
    Exit,
}
impl Executed {
    fn code(self) -> u8 {
        u8::from(matches!(self, Self::Failure))
    }
}
async fn execute(arguments: &Arguments, terminal: &Terminal, line: &str) -> io::Result<Executed> {
    if terminal.active {
        terminal.write(b"\r\n").await?;
    }
    if matches!(cli::plan(line), Ok(cli::Plan::Exit)) {
        return Ok(Executed::Exit);
    }
    if !terminal.active && line.is_empty() {
        return Ok(Executed::Success);
    }
    // One request, one attempt. The transport reports unknown outcomes after
    // possible submission; an I/O error terminates this session with that error.
    let response = crate::admin::execute(arguments.command(line)?).await?;
    terminal.text(&response.text).await?;
    if terminal.active {
        terminal
            .write(if response.success {
                b"\r\n[ok]\r\n"
            } else {
                b"\r\n[error]\r\n"
            })
            .await?;
    } else if !response.text.ends_with('\n') {
        terminal.write(b"\n").await?;
    }
    Ok(if response.success {
        Executed::Success
    } else {
        Executed::Failure
    })
}
