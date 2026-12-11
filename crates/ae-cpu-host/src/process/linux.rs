use super::{DiskIo, Error, Memory};
use std::io::Read;

const MAX_FILE_BYTES: usize = 16 * 1024;

fn bounded(mut reader: impl Read) -> Result<Vec<u8>, Error> {
    let mut bytes = vec![0; MAX_FILE_BYTES + 1];
    let mut len = 0;
    while len < bytes.len() {
        match reader.read(&mut bytes[len..]) {
            Ok(0) => break,
            Ok(n) => len += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Error::Io(e.kind())),
        }
    }
    if len > MAX_FILE_BYTES {
        return Err(Error::Limit);
    }
    bytes.truncate(len);
    Ok(bytes)
}
fn field(bytes: &[u8], key: &str, unit: Option<&str>) -> Result<u64, Error> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::Shape)?;
    let mut found = None;
    for line in text.lines() {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name != key {
            continue;
        }
        if found.is_some() {
            return Err(Error::Shape);
        }
        let mut parts = value.split_ascii_whitespace();
        let digits = parts.next().ok_or(Error::Shape)?;
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::Shape);
        }
        let n: u64 = digits.parse().map_err(|_| Error::Limit)?;
        if parts.next() != unit || parts.next().is_some() {
            return Err(Error::Shape);
        }
        found = Some(n);
    }
    found.ok_or(Error::Shape)
}
fn parse_memory(bytes: &[u8]) -> Result<Memory, Error> {
    let kib = |key| {
        field(bytes, key, Some("kB"))?
            .checked_mul(1024)
            .ok_or(Error::Limit)
    };
    let threads = field(bytes, "Threads", None)?;
    if threads == 0 {
        return Err(Error::Shape);
    }
    Ok(Memory {
        resident_bytes: kib("VmRSS")?,
        virtual_bytes: kib("VmSize")?,
        threads,
    })
}
fn parse_io(bytes: &[u8]) -> Result<DiskIo, Error> {
    Ok(DiskIo {
        read_bytes: field(bytes, "read_bytes", None)?,
        write_bytes: field(bytes, "write_bytes", None)?,
    })
}
#[cfg(target_os = "linux")]
fn file(path: &str) -> Result<Vec<u8>, Error> {
    bounded(std::fs::File::open(path).map_err(|e| Error::Io(e.kind()))?)
}
#[cfg(target_os = "linux")]
pub(super) fn memory() -> Result<Memory, Error> {
    parse_memory(&file("/proc/self/status")?)
}
#[cfg(target_os = "linux")]
pub(super) fn disk_io() -> Result<DiskIo, Error> {
    parse_io(&file("/proc/self/io")?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn proc_fields_preserve_units_and_distinguish_storage_from_logical_io() {
        assert_eq!(
            parse_memory(b"Name:\tnode\nVmSize:\t123456 kB\nVmRSS:\t3456 kB\nThreads:\t17\n"),
            Ok(Memory {
                resident_bytes: 3456 * 1024,
                virtual_bytes: 123456 * 1024,
                threads: 17
            })
        );
        assert_eq!(parse_io(b"rchar: 9999\nwchar: 8888\nread_bytes: 12\nwrite_bytes: 34\ncancelled_write_bytes: 5\n"),
            Ok(DiskIo { read_bytes: 12, write_bytes: 34 }));
    }
    #[test]
    fn missing_malformed_and_oversized_proc_observations_do_not_become_zero() {
        for text in [
            b"".as_slice(),
            b"read_bytes: -1\nwrite_bytes: 0",
            b"read_bytes: 1\nread_bytes: 2\nwrite_bytes: 0",
            b"read_bytes: 1 kB\nwrite_bytes: 0",
        ] {
            assert_eq!(parse_io(text), Err(Error::Shape));
        }
        assert_eq!(
            parse_io(b"read_bytes: 18446744073709551616\nwrite_bytes: 0"),
            Err(Error::Limit)
        );
        assert_eq!(
            parse_memory(b"VmSize: 18446744073709551615 kB\nVmRSS: 1 kB\nThreads: 1"),
            Err(Error::Limit)
        );
        assert_eq!(bounded(std::io::repeat(b'a')), Err(Error::Limit));
        assert_eq!(
            bounded(std::io::Cursor::new(vec![0; MAX_FILE_BYTES]))
                .unwrap()
                .len(),
            MAX_FILE_BYTES
        );
        struct Failed;
        impl Read for Failed {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::PermissionDenied.into())
            }
        }
        assert_eq!(
            bounded(Failed),
            Err(Error::Io(std::io::ErrorKind::PermissionDenied))
        );
    }
}
