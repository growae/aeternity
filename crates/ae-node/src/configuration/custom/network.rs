use super::{Failure, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::{
    io::{Read, Write},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};
mod client;
mod response;
mod target;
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
mod session;
#[cfg(unix)]
pub(super) use session::Session;
#[cfg(not(unix))]
pub(super) struct Session;
#[cfg(not(unix))]
impl Session {
    pub(super) fn new(_: &Settings) -> Result<Self> {
        Err(Failure::Unsupported("schema worker pipes on this platform"))
    }
    pub(super) fn fetch(&mut self, _: &str, _: usize) -> Result<Vec<u8>> {
        Err(Failure::Unsupported("schema worker pipes on this platform"))
    }
    pub(super) fn finish(self) -> Result<()> {
        Ok(())
    }
}

fn frame(input: &mut impl Read) -> std::result::Result<Option<Vec<u8>>, ()> {
    let mut header = [0; 4];
    loop {
        match input.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => (),
            Err(_) => return Err(()),
        }
    }
    input.read_exact(&mut header[1..]).map_err(|_| ())?;
    let length = u32::from_be_bytes(header) as usize;
    if length > REQUEST_BYTES {
        return Err(());
    }
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes).map_err(|_| ())?;
    Ok(Some(bytes))
}
fn bootstrap(bytes: &[u8]) -> Option<client::Client> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    if value["version"] != 3 || value["build"] != crate::release::BUILD {
        return None;
    }
    let roots: Vec<_> = value["roots"]
        .as_array()?
        .iter()
        .map(|v| STANDARD.decode(v.as_str().ok_or(())?).map_err(|_| ()))
        .collect::<std::result::Result<_, _>>()
        .ok()?;
    let paths = if value["trust_paths"].is_null() {
        None
    } else {
        Some(
            value["trust_paths"]
                .as_array()?
                .iter()
                .map(|v| v.as_str().map(PathBuf::from))
                .collect::<Option<Vec<_>>>()?,
        )
    };
    let mut settings = Settings::new(PathBuf::new());
    settings.additional_roots = roots;
    settings.trust_paths = paths;
    settings.validate().ok()?;
    Some(client::Client::new(
        settings.additional_roots,
        settings.trust_paths,
    ))
}
pub(super) fn serve() -> ExitCode {
    if std::env::args_os().skip(1).collect::<Vec<_>>() != [std::ffi::OsString::from("--stdio-v3")] {
        return ExitCode::from(2);
    }
    let mut input = std::io::stdin().lock();
    let Ok(Some(bytes)) = frame(&mut input) else {
        return ExitCode::from(2);
    };
    let Some(mut client) = bootstrap(&bytes) else {
        return ExitCode::from(2);
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return ExitCode::from(3);
    };
    let mut output = std::io::stdout().lock();
    if output
        .write_all(b"AES3")
        .and_then(|_| output.write_all(crate::release::BUILD.as_bytes()))
        .and_then(|_| output.flush())
        .is_err()
    {
        return ExitCode::from(3);
    }
    let mut next = 0u32;
    loop {
        let bytes = match frame(&mut input) {
            Ok(None) => return ExitCode::SUCCESS,
            Ok(Some(bytes)) => bytes,
            Err(()) => return ExitCode::from(2),
        };
        let request = (|| {
            let value: Value = serde_json::from_slice(&bytes).ok()?;
            if next >= 64 || value["id"].as_u64()? != u64::from(next) {
                return None;
            }
            let url = value["url"].as_str()?;
            let maximum = usize::try_from(value["maximum"].as_u64()?).ok()?;
            if url.len() > super::uri::MAX_URI || maximum > crate::configuration::MAX_BYTES {
                return None;
            }
            Some((url.to_owned(), maximum))
        })();
        let Some((url, maximum)) = request else {
            return ExitCode::from(2);
        };
        let (tag, body) = match runtime.block_on(client.fetch(&url, maximum)) {
            Ok(body) => (0, body),
            Err(client::Error::Invalid) => (1, Vec::new()),
            Err(client::Error::Limit) => (2, Vec::new()),
            Err(client::Error::Unsupported) => (3, Vec::new()),
        };
        if output
            .write_all(&next.to_be_bytes())
            .and_then(|_| output.write_all(&[tag]))
            .and_then(|_| output.write_all(&(body.len() as u32).to_be_bytes()))
            .and_then(|_| output.write_all(&body))
            .and_then(|_| output.flush())
            .is_err()
        {
            return ExitCode::from(3);
        }
        next += 1;
    }
}
