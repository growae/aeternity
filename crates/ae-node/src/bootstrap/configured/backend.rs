use super::{Persistence, Resolved};
use crate::configuration::{resolution::Error, schema_default};

/// Effective operator selection, independent of the physical Rust database.
/// Both disk selections use the Rust RocksDB layout. The Mnesia selection
/// preserves the configured persistence policy and cannot read OTP files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalBackend {
    Memory,
    RocksDb,
    Mnesia,
}

impl LogicalBackend {
    pub(crate) fn disk_profile(self) -> Option<ae_storage::DiskBackend> {
        match self {
            Self::Memory => None,
            Self::RocksDb => Some(ae_storage::DiskBackend::RocksDb),
            Self::Mnesia => Some(ae_storage::DiskBackend::MnesiaCompat),
        }
    }
    pub(crate) fn from_database(db: &ae_storage::Database) -> Self {
        match db.disk_backend() {
            None => Self::Memory,
            Some(ae_storage::DiskBackend::RocksDb) => Self::RocksDb,
            Some(ae_storage::DiskBackend::MnesiaCompat) => Self::Mnesia,
        }
    }
    pub(super) fn persistence(self) -> Persistence {
        match self {
            Self::Memory => Persistence::Memory,
            Self::RocksDb | Self::Mnesia => Persistence::Disk,
        }
    }

    pub(super) fn disk(resolved: &Resolved<'_>) -> Result<Self, Error> {
        const PATH: &[&str] = &["chain", "db_backend"];
        let expression = match resolved.get(PATH)?.or_else(|| schema_default(PATH)) {
            Some(value) => value.as_str().ok_or(Error::Field("chain.db_backend"))?,
            None => "mnesia",
        };
        let (family, name) = match std::env::consts::OS {
            "windows" => ("win32", "nt"),
            "macos" => ("unix", "darwin"),
            os => (std::env::consts::FAMILY, os),
        };
        match select(expression.as_bytes(), family.as_bytes(), name.as_bytes()) {
            Some(b"rocksdb") => Ok(Self::RocksDb),
            Some(b"mnesia") => Ok(Self::Mnesia),
            Some(_) => Err(Error::Field("chain.db_backend unknown backend")),
            None => Err(Error::Field("chain.db_backend no matching platform")),
        }
    }
}

// aec_db:select_backend/1 splits byte strings with PCRE \h* around each
// separator. Outer whitespace survives. In particular a UTF-8 nonbreaking
// space immediately before a separator loses only its trailing A0 byte.
fn fields(input: &[u8], separator: u8) -> impl Iterator<Item = &[u8]> {
    let mut rest = Some(input);
    std::iter::from_fn(move || {
        let mut part = rest.take()?;
        if let Some(index) = part.iter().position(|&byte| byte == separator) {
            let mut tail = &part[index + 1..];
            part = &part[..index];
            while matches!(tail.first().copied(), Some(b' ' | b'\t' | 0xa0)) {
                tail = &tail[1..];
            }
            while matches!(part.last().copied(), Some(b' ' | b'\t' | 0xa0)) {
                part = &part[..part.len() - 1];
            }
            rest = Some(tail);
        }
        Some(part)
    })
}

fn select<'a>(expression: &'a [u8], family: &[u8], name: &[u8]) -> Option<&'a [u8]> {
    fields(expression, b'|').find_map(|alternative| {
        let mut parts = fields(alternative, b':');
        let first = parts.next()?;
        match (parts.next(), parts.next()) {
            (None, _) => Some(first),
            (Some(backend), None) if first == family || first == name || first == b"*" => {
                Some(backend)
            }
            _ => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_darwin_backend_selection_preserves_bytes_and_first_match() {
        const ROCKS: Option<&[u8]> = Some(b"rocksdb");
        const MNESIA: Option<&[u8]> = Some(b"mnesia");
        // Original aec_db:select_backend/1, including direct calls outside
        // the narrower set of expressions accepted by the file schema.
        let cases: &[(&str, Option<&[u8]>)] = &[
            ("unix:rocksdb|*:mnesia", ROCKS),
            ("mnesia", MNESIA),
            ("rocksdb", ROCKS),
            ("*:rocksdb|unix:mnesia", ROCKS),
            ("win32:mnesia|unix:rocksdb", ROCKS),
            ("linux:mnesia|darwin:rocksdb", ROCKS),
            ("unix:bad|*:mnesia", Some(b"bad")),
            ("linux:mnesia", None),
            ("", Some(b"")),
            ("unix:rocksdb\u{a0}|*:mnesia", Some(b"rocksdb\xc2")),
            ("unix:rocksdb\n", Some(b"rocksdb\n")),
            ("unix:rocksdb\t|\t*:mnesia", ROCKS),
            ("win32:mnesia\t|\tunix:rocksdb", ROCKS),
            ("unix: rocksdb ", Some(b"rocksdb ")),
            (" unix:rocksdb|*:mnesia", MNESIA),
            ("unix:foo:bar|*:mnesia", MNESIA),
            ("no_match|*:mnesia", Some(b"no_match")),
            ("unix:rocksdb\r\n", Some(b"rocksdb\r\n")),
            (
                "unix:rocksdb\u{2000}|*:mnesia",
                Some(b"rocksdb\xe2\x80\x80"),
            ),
            ("nonmatch:\u{a0}mnesia|unix:rocksdb", ROCKS),
            ("unix : rocksdb |*:mnesia", ROCKS),
            ("win32:mnesia|\u{a0}unix:rocksdb", None),
            ("unix:rocksdb|", ROCKS),
            ("unix:|*:rocksdb", Some(b"")),
            ("|unix:rocksdb", Some(b"")),
            ("unix:ROCKSDB", Some(b"ROCKSDB")),
            ("darwin:mnesia|unix:rocksdb", MNESIA),
        ];
        for &(expression, expected) in cases {
            assert_eq!(
                select(expression.as_bytes(), b"unix", b"darwin"),
                expected,
                "{expression:?}"
            );
        }
    }

    #[test]
    fn platform_family_name_and_wildcard_follow_schema_order() {
        let default = schema_default(&["chain", "db_backend"])
            .unwrap()
            .as_str()
            .unwrap();
        for (family, name, backend) in [
            ("unix", "darwin", "rocksdb"),
            ("unix", "linux", "rocksdb"),
            ("win32", "nt", "mnesia"),
        ] {
            assert_eq!(
                select(default.as_bytes(), family.as_bytes(), name.as_bytes()),
                Some(backend.as_bytes())
            );
        }
        assert_eq!(
            select(b"linux:mnesia|unix:rocksdb", b"unix", b"linux"),
            Some(b"mnesia".as_slice())
        );
        assert_eq!(
            select(b"nt:rocksdb|win32:mnesia", b"win32", b"nt"),
            Some(b"rocksdb".as_slice())
        );
    }
}
