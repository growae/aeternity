use super::{Failure, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
#[cfg(unix)]
use serde_json::json;
use std::{
    io::{Read, Write},
    path::PathBuf,
    process::ExitCode,
    time::{Duration, Instant},
};
mod client;
mod trust;

const REQUEST_BYTES: usize = 256 << 10;

#[derive(Clone, Debug)]
pub struct Settings {
    pub worker: PathBuf,
    pub timeout: Duration,
    pub additional_roots: Vec<Vec<u8>>,
    /// Replace the native default certificate source with these ordered paths.
    /// Additional DER roots are still appended to the first usable source.
    pub trust_paths: Option<Vec<PathBuf>>,
}
impl Settings {
    pub fn new(worker: PathBuf) -> Self {
        Self {
            worker,
            timeout: Duration::from_secs(10),
            additional_roots: Vec::new(),
            trust_paths: None,
        }
    }
    pub(super) fn installed() -> Result<Self> {
        let path =
            std::env::current_exe().map_err(|_| Failure::Unsupported("schema worker location"))?;
        Ok(Self::new(path.with_file_name(if cfg!(windows) {
            "ae-schema-fetch.exe"
        } else {
            "ae-schema-fetch"
        })))
    }
    pub(super) fn validate(&self) -> Result {
        if let Some(paths) = &self.trust_paths {
            if paths.len() > 16 || paths.iter().any(|p| p.as_os_str().len() > 4096) {
                return Err(Failure::Limit("schema TLS paths"));
            }
            if paths.iter().any(|p| p.to_str().is_none()) {
                return Err(Failure::Unsupported("schema TLS path encoding"));
            }
        }
        if self.timeout.is_zero()
            || self.timeout > Duration::from_secs(60)
            || self.additional_roots.len() > 32
            || self.additional_roots.iter().map(Vec::len).sum::<usize>() > 64 << 10
        {
            return Err(Failure::Limit("schema network settings"));
        }
        let mut roots = rustls::RootCertStore::empty();
        for root in &self.additional_roots {
            roots
                .add(rustls::pki_types::CertificateDer::from(root.clone()))
                .map_err(|_| Failure::Unsupported("schema TLS roots"))?;
        }
        Ok(())
    }
}

#[cfg(unix)]
pub(super) fn fetch(
    url: &str,
    maximum: usize,
    settings: &Settings,
    deadline: Instant,
) -> Result<Vec<u8>> {
    use ae_sync::child_process::Child;
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
    use std::{
        io,
        process::{Command, Stdio},
    };
    let request = json!({"version":1,"url":url,"maximum":maximum,"roots":settings.additional_roots.iter().map(|r| STANDARD.encode(r)).collect::<Vec<_>>(),"trust_paths":settings.trust_paths}).to_string().into_bytes();
    if request.len() > REQUEST_BYTES {
        return Err(Failure::Limit("schema worker request"));
    }
    let (mut output, output_child) = io::pipe().map_err(transport)?;
    let (input_child, mut input) = io::pipe().map_err(transport)?;
    for result in [
        fcntl_setfl(
            &output,
            fcntl_getfl(&output).map_err(|_| Failure::Limit("schema worker pipes"))?
                | OFlags::NONBLOCK,
        ),
        fcntl_setfl(
            &input,
            fcntl_getfl(&input).map_err(|_| Failure::Limit("schema worker pipes"))?
                | OFlags::NONBLOCK,
        ),
    ] {
        result.map_err(|_| Failure::Limit("schema worker pipes"))?;
    }
    check_deadline(deadline)?;
    let mut command = Command::new(&settings.worker);
    command
        .arg("--stdio-v1")
        .env_clear()
        .stdin(Stdio::from(input_child))
        .stdout(Stdio::from(output_child))
        .stderr(Stdio::null());
    let mut child =
        Child::spawn(command).map_err(|_| Failure::Unsupported("schema worker unavailable"))?;
    let mut written = 0;
    let mut input_error = None;
    while written < request.len() {
        check_deadline(deadline)?;
        match input.write(&request[written..]) {
            Ok(0) => return Err(Failure::Unsupported("schema worker input")),
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => pause(deadline)?,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(e) => {
                input_error = Some(transport(e));
                break;
            }
        }
    }
    drop(input);
    let mut bytes = Vec::new();
    loop {
        check_deadline(deadline)?;
        let mut buffer = [0; 8192];
        match output.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                if n > (maximum + 5).saturating_sub(bytes.len()) {
                    return Err(Failure::Limit("schema worker response"));
                }
                bytes.extend_from_slice(&buffer[..n]);
                if bytes.len() >= 5
                    && u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize > maximum
                {
                    return Err(Failure::Limit("schema worker response"));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => pause(deadline)?,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(e) => return Err(transport(e)),
        }
    }
    while !child
        .exited()
        .map_err(|_| Failure::Unsupported("schema worker ownership"))?
    {
        pause(deadline)?;
    }
    let status = child
        .finish()
        .map_err(|_| Failure::Unsupported("schema worker shutdown"))?;
    if status
        .code()
        .and_then(ae_worker_heap::Exit::from_code)
        .is_some()
    {
        return Err(Failure::Limit("schema worker heap"));
    }
    if let Some(error) = input_error {
        return Err(error);
    }
    if !status.success()
        || bytes.len() < 5
        || u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize != bytes.len() - 5
    {
        return Err(Failure::Unsupported("schema worker protocol"));
    }
    match bytes[0] {
        0 => Ok(bytes.split_off(5)),
        1 if bytes.len() == 5 => Err(Failure::Invalid),
        2 if bytes.len() == 5 => Err(Failure::Limit("schema HTTP resources")),
        3 if bytes.len() == 5 => Err(Failure::Unsupported("schema native TLS trust")),
        _ => Err(Failure::Unsupported("schema worker protocol")),
    }
}
#[cfg(not(unix))]
pub(super) fn fetch(_: &str, _: usize, _: &Settings, _: Instant) -> Result<Vec<u8>> {
    Err(Failure::Unsupported("schema worker pipes on this platform"))
}
#[cfg(unix)]
fn transport(_: std::io::Error) -> Failure {
    Failure::Unsupported("schema worker transport")
}
#[cfg(unix)]
fn check_deadline(deadline: Instant) -> Result {
    if Instant::now() >= deadline {
        Err(Failure::Limit("schema network deadline"))
    } else {
        Ok(())
    }
}
#[cfg(unix)]
fn pause(deadline: Instant) -> Result {
    check_deadline(deadline)?;
    std::thread::sleep(
        Duration::from_millis(2).min(deadline.saturating_duration_since(Instant::now())),
    );
    Ok(())
}

pub(super) fn serve() -> ExitCode {
    if std::env::args_os().skip(1).collect::<Vec<_>>() != [std::ffi::OsString::from("--stdio-v1")] {
        return ExitCode::from(2);
    }
    let request = (|| {
        let mut bytes = Vec::new();
        std::io::stdin()
            .take((REQUEST_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .ok()?;
        if bytes.len() > REQUEST_BYTES {
            return None;
        }
        let value: Value = serde_json::from_slice(&bytes).ok()?;
        if value["version"] != 1 {
            return None;
        }
        let url = value["url"].as_str()?.to_owned();
        if url.len() > super::uri::MAX_URI {
            return None;
        }
        let maximum = usize::try_from(value["maximum"].as_u64()?).ok()?;
        if maximum > crate::configuration::MAX_BYTES {
            return None;
        }
        let roots: Vec<_> = value["roots"]
            .as_array()?
            .iter()
            .map(|v| STANDARD.decode(v.as_str().ok_or(())?).map_err(|_| ()))
            .collect::<std::result::Result<_, _>>()
            .ok()?;
        if roots.len() > 32 || roots.iter().map(Vec::len).sum::<usize>() > 64 << 10 {
            return None;
        }
        let paths = if value["trust_paths"].is_null() {
            None
        } else {
            let paths = value["trust_paths"].as_array()?;
            if paths.len() > 16 {
                return None;
            }
            Some(
                paths
                    .iter()
                    .map(|v| {
                        let path = v.as_str()?;
                        (path.len() <= 4096).then(|| PathBuf::from(path))
                    })
                    .collect::<Option<Vec<_>>>()?,
            )
        };
        Some((url, maximum, roots, paths))
    })();
    let Some((url, maximum, roots, paths)) = request else {
        return ExitCode::from(2);
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return ExitCode::from(3);
    };
    let (tag, body) = match runtime.block_on(client::fetch(&url, maximum, roots, paths)) {
        Ok(bytes) => (0, bytes),
        Err(client::Error::Invalid) => (1, Vec::new()),
        Err(client::Error::Limit) => (2, Vec::new()),
        Err(client::Error::Unsupported) => (3, Vec::new()),
    };
    let mut output = std::io::stdout().lock();
    if output
        .write_all(&[tag])
        .and_then(|_| output.write_all(&(body.len() as u32).to_be_bytes()))
        .and_then(|_| output.write_all(&body))
        .is_err()
    {
        ExitCode::from(3)
    } else {
        ExitCode::SUCCESS
    }
}
