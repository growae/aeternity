use super::{LogicalBackend, Resolved};
use crate::configuration::{resolution::Error, schema_default};

/// Database options from this configuration generation. The logical backend
/// selects persistence. The Rust store always reads RocksDB directly and
/// verifies stored tree nodes, including in the memory and Mnesia profiles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DatabaseAccess {
    pub backend: LogicalBackend,
    pub direct_access: bool,
    pub commit_bypass: bool,
    pub safe_access: bool,
}

/// Requested path for a new database. Native standalone-table migration
/// does not apply to stores created in the Rust layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestedAccess {
    Memory,
    Mnesia,
    Direct,
    CommitBypass,
    Transactional,
}

impl DatabaseAccess {
    pub(super) fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        let setting = |name: &'static str, field: &'static str| {
            let path = ["chain", name];
            resolved
                .get(&path)?
                .or_else(|| schema_default(&path))
                .and_then(serde_json::Value::as_bool)
                .ok_or(Error::Field(field))
        };
        Ok(Self {
            backend: super::logical_backend(resolved)?,
            direct_access: setting("db_direct_access", "chain.db_direct_access")?,
            commit_bypass: setting("db_commit_bypass", "chain.db_commit_bypass")?,
            safe_access: setting("db_safe_access", "chain.db_safe_access")?,
        })
    }

    pub fn requested_path(self) -> RequestedAccess {
        match self.backend {
            LogicalBackend::Memory => RequestedAccess::Memory,
            LogicalBackend::Mnesia => RequestedAccess::Mnesia,
            LogicalBackend::RocksDb if self.direct_access => RequestedAccess::Direct,
            LogicalBackend::RocksDb if self.commit_bypass => RequestedAccess::CommitBypass,
            LogicalBackend::RocksDb => RequestedAccess::Transactional,
        }
    }
}
