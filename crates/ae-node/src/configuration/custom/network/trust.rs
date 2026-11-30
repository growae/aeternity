// OTP26 pubkey_os_cacerts/pubkey_pem/base64 behavior, Copyright Ericsson AB
// 2007-2023. Apache-2.0: LICENSE-APACHE-2.0. Modified: bounded reads/decoding,
// Rustls trust anchors, and export subprocess within the fetch worker's group.
use super::client::{Error, Result, io_error};
use rustls::{RootCertStore, pki_types::CertificateDer};
use std::{fs, io::Read, path::PathBuf};
mod encrypted;

const BYTES: usize = 16 << 20;
const ENTRIES: usize = 4096;
#[derive(Default)]
struct Budget {
    bytes: usize,
    files: usize,
    entries: usize,
}
impl Budget {
    fn read(&mut self, reader: impl Read) -> Result<Vec<u8>> {
        self.files += 1;
        if self.files > ENTRIES {
            return Err(Error::Limit);
        }
        let mut bytes = Vec::new();
        let result = reader
            .take((BYTES - self.bytes + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(io_error);
        self.bytes += bytes.len();
        if self.bytes > BYTES {
            return Err(Error::Limit);
        }
        result?;
        Ok(bytes)
    }
}

pub(super) fn load(paths: Option<&[PathBuf]>) -> Result<Vec<CertificateDer<'static>>> {
    if let Some(paths) = paths {
        return from_paths(paths);
    }
    #[cfg(target_os = "macos")]
    {
        let mut command = std::process::Command::new("/usr/bin/security");
        command.args([
            "export",
            "-t",
            "certs",
            "-f",
            "pemseq",
            "-k",
            "/System/Library/Keychains/SystemRootCertificates.keychain",
        ]);
        export(command)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let paths: &[&str] = match std::env::consts::OS {
            "linux" => &[
                "/etc/ssl/certs/ca-certificates.crt",
                "/etc/pki/tls/certs/ca-bundle.crt",
                "/etc/ssl/ca-bundle.pem",
                "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
                "/etc/ssl/cert.pem",
            ],
            "openbsd" | "freebsd" | "netbsd" => &[
                "/etc/ssl/cert.pem",
                "/etc/openssl/certs/cacert.pem",
                "/etc/openssl/certs/ca-certificates.crt",
                "/usr/local/share/certs/ca-root-nss.crt",
            ],
            "solaris" | "illumos" => &["/etc/certs/CA/", "/etc/ssl/cacert.pem"],
            _ => return Err(Error::Unsupported),
        };
        from_paths(&paths.iter().map(PathBuf::from).collect::<Vec<_>>())
    }
}

fn from_paths(paths: &[PathBuf]) -> Result<Vec<CertificateDer<'static>>> {
    let mut budget = Budget::default();
    for path in paths {
        let result = (|| {
            let metadata = fs::metadata(path).map_err(io_error)?;
            if metadata.is_dir() {
                let mut roots = Vec::new();
                for (index, entry) in fs::read_dir(path).map_err(io_error)?.enumerate() {
                    if index >= ENTRIES {
                        return Err(Error::Limit);
                    }
                    let entry = entry.map_err(io_error)?;
                    // OTP's .*\.pem pattern is not anchored at the end.
                    if !entry
                        .file_name()
                        .as_encoded_bytes()
                        .windows(4)
                        .any(|s| s == b".pem")
                    {
                        continue;
                    }
                    match fs::metadata(entry.path()).map_err(io_error) {
                        Ok(metadata) if metadata.is_file() => (),
                        Ok(_) | Err(Error::Invalid) => continue,
                        Err(error) => return Err(error),
                    }
                    let result = (|| {
                        let bytes = budget.read(fs::File::open(entry.path()).map_err(io_error)?)?;
                        decode(&bytes, true, &mut budget)
                    })();
                    match result {
                        Ok(certs) => roots.extend(certs),
                        Err(Error::Invalid) => (),
                        Err(error) => return Err(error),
                    }
                }
                nonempty(roots)
            } else {
                let bytes = budget.read(fs::File::open(path).map_err(io_error)?)?;
                nonempty(decode(&bytes, false, &mut budget)?)
            }
        })();
        match result {
            Err(Error::Invalid) => (),
            result => return result,
        }
    }
    Err(Error::Invalid)
}
fn nonempty(roots: Vec<CertificateDer<'static>>) -> Result<Vec<CertificateDer<'static>>> {
    if roots.is_empty() {
        Err(Error::Invalid)
    } else {
        Ok(roots)
    }
}

#[cfg(any(target_os = "macos", test))]
fn export(mut command: std::process::Command) -> Result<Vec<CertificateDer<'static>>> {
    use std::process::{Child, Stdio};
    // Do not start another process group: the fetch owner must be able to stop
    // the helper and this export together. Reap the export on normal/error exit.
    struct Export(Child);
    impl Drop for Export {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut child = Export(
        command
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(io_error)?,
    );
    let mut budget = Budget::default();
    let bytes = budget.read(child.0.stdout.take().ok_or(Error::Invalid)?)?;
    if !child.0.wait().map_err(io_error)?.success() {
        return Err(Error::Invalid);
    }
    nonempty(decode(&bytes, false, &mut budget)?)
}

fn decode(
    bytes: &[u8],
    directory: bool,
    budget: &mut Budget,
) -> Result<Vec<CertificateDer<'static>>> {
    let mut rest = bytes;
    let mut lines = std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let end = rest
            .iter()
            .position(|b| matches!(b, b'\r' | b'\n'))
            .unwrap_or(rest.len());
        let line = &rest[..end];
        let skip = if rest[end..].starts_with(b"\r\n") {
            2
        } else {
            usize::from(end < rest.len())
        };
        rest = &rest[end + skip..];
        Some(line)
    })
    .peekable();
    let mut roots = Vec::new();
    while let Some(line) = lines.next() {
        let mut line = line;
        while line
            .last()
            .is_some_and(|b| matches!(b, b' ' | b'\t' | 0x0b | 0x0c | b'\r' | b'\n'))
        {
            line = &line[..line.len() - 1];
        }
        let Some(label) = line
            .strip_prefix(b"-----BEGIN ")
            .and_then(|s| s.strip_suffix(b"-----"))
        else {
            continue;
        };
        if !matches!(
            label,
            b"CERTIFICATE"
                | b"RSA PRIVATE KEY"
                | b"RSA PUBLIC KEY"
                | b"PUBLIC KEY"
                | b"DSA PRIVATE KEY"
                | b"DH PARAMETERS"
                | b"PRIVATE KEY"
                | b"ENCRYPTED PRIVATE KEY"
                | b"CERTIFICATE REQUEST"
                | b"PKCS7"
                | b"X509 CRL"
                | b"EC PARAMETERS"
                | b"EC PRIVATE KEY"
                | b"OPENSSH PRIVATE KEY"
        ) {
            continue;
        }
        budget.entries += 1;
        if budget.entries > ENTRIES {
            return Err(Error::Limit);
        }
        let encrypted = lines
            .peek()
            .is_some_and(|l| l.starts_with(b"Proc-Type: 4,ENCRYPTED"));
        if encrypted {
            lines.next();
            let header = lines.next().ok_or(Error::Invalid)?;
            let parts: Vec<_> = header
                .split(|b| matches!(b, b':' | b' '))
                .filter(|s| !s.is_empty())
                .collect();
            if parts.len() != 2 {
                return Err(Error::Invalid);
            }
            let parts: Vec<_> = parts[1]
                .split(|b| *b == b',')
                .filter(|s| !s.is_empty())
                .collect();
            if parts.len() != 2 || !legacy_salt(parts[1]) {
                return Err(Error::Invalid);
            }
        }
        let mut body = Vec::new();
        let mut ended = false;
        for line in lines.by_ref() {
            if line.starts_with(b"-----END ") {
                ended = true;
                break;
            }
            body.extend_from_slice(line);
        }
        if !ended {
            return Err(Error::Invalid);
        }
        // A single-file loader rejects other/encrypted entries. Directory
        // loading filters those entries, but rejects a file with invalid DER.
        if label != b"CERTIFICATE" || encrypted {
            if !directory {
                return Err(Error::Invalid);
            }
            let decoded = mime(&body)?;
            if label == b"ENCRYPTED PRIVATE KEY" && !encrypted {
                encrypted::validate(&decoded)?;
            }
            continue;
        }
        let cert = CertificateDer::from(mime(&body)?);
        if add(&mut RootCertStore::empty(), &cert).is_ok() {
            roots.push(cert);
        } else if directory {
            return Err(Error::Invalid);
        }
    }
    if !directory {
        roots.reverse();
    }
    Ok(roots)
}

fn legacy_salt(bytes: &[u8]) -> bool {
    bytes.len().is_multiple_of(2)
        && bytes.chunks_exact(2).all(|pair| match pair {
            [b'+', value] => value.is_ascii_hexdigit(),
            [b'-', b'0'] => true,
            [a, b] => a.is_ascii_hexdigit() && b.is_ascii_hexdigit(),
            _ => false,
        })
}

pub(super) fn add(store: &mut RootCertStore, cert: &[u8]) -> Result<()> {
    // OTP's ASN.1 decoder accepts data after the outer certificate sequence.
    let length = (|| {
        if cert.first() != Some(&0x30) {
            return None;
        }
        let first = *cert.get(1)?;
        let (header, size) = if first < 128 {
            (2, usize::from(first))
        } else {
            let count = usize::from(first & 127);
            if count == 0 || count > std::mem::size_of::<usize>() {
                return None;
            }
            let mut size = 0usize;
            for &byte in cert.get(2..2 + count)? {
                size = size.checked_mul(256)?.checked_add(byte.into())?;
            }
            (2 + count, size)
        };
        header.checked_add(size)
    })()
    .filter(|&n| n <= cert.len())
    .unwrap_or(cert.len());
    store
        .add(CertificateDer::from(&cert[..length]))
        .map_err(|_| Error::Invalid)
}

fn mime(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut group = [0u8; 4];
    let mut count = 0;
    let mut padded = false;
    for &byte in bytes {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' if count >= 2 => {
                padded = true;
                continue;
            }
            _ => continue,
        };
        padded = false;
        group[count] = value;
        count += 1;
        if count == 4 {
            output.extend_from_slice(&[
                group[0] << 2 | group[1] >> 4,
                group[1] << 4 | group[2] >> 2,
                group[2] << 6 | group[3],
            ]);
            count = 0;
        }
    }
    match (count, padded) {
        (0, _) => (),
        (2 | 3, true) => {
            output.push(group[0] << 2 | group[1] >> 4);
            if count == 3 {
                output.push(group[1] << 4 | group[2] >> 2);
            }
        }
        _ => return Err(Error::Invalid),
    }
    Ok(output)
}

#[cfg(test)]
mod tests;
