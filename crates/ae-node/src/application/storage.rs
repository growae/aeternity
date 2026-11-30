use super::*;
use std::path::Path;

// Retain the actual database, not a filename to reopen. This keeps in-memory
// blocks, pending transactions and database-lifetime operational overrides.
// Holding it does not retain running services or their policy parent owners.
#[derive(Clone)]
pub struct Storage(Arc<Inner>);
struct Inner {
    chain: bootstrap::Opened,
    path: PathBuf,
}
impl Storage {
    pub(super) fn new(chain: &bootstrap::Opened, path: PathBuf) -> Self {
        Self(Arc::new(Inner {
            chain: chain.clone(),
            path,
        }))
    }
    pub(super) fn opened(&self) -> &bootstrap::Opened {
        &self.0.chain
    }
    pub fn path(&self) -> &Path {
        &self.0.path
    }
    pub fn database(&self) -> &Arc<ae_storage::Database> {
        self.0.chain.database()
    }
    pub fn identity(&self) -> &ae_chain::repository::Identity {
        self.0.chain.identity()
    }
}
