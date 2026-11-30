use super::*;
use std::path::Path;

// Retain the actual database, not a filename to reopen. This keeps in-memory
// blocks, pending transactions and database-lifetime operational overrides.
// Its policy parent outlives replaceable services, retaining the actual sync
// state and configuration source through joined runtime transitions.
#[derive(Clone)]
pub struct Storage(Arc<Inner>);
struct Inner {
    chain: bootstrap::Opened,
    path: PathBuf,
    resilience: ae_sync::resilience::Parent,
}
impl Storage {
    pub(super) fn new(
        chain: &bootstrap::Opened,
        path: PathBuf,
        initial: ae_chain::resilience::Config,
    ) -> Result<Self, Error> {
        let resilience = ae_sync::resilience::Parent::new(
            chain.database().clone(),
            ae_sync::resilience::Config {
                initial,
                ..Default::default()
            },
        )
        .map_err(|e| Error::at("policy parent", e))?;
        Ok(Self(Arc::new(Inner {
            chain: chain.clone(),
            path,
            resilience,
        })))
    }
    pub(super) fn parent(&self) -> &ae_sync::resilience::Parent {
        &self.0.resilience
    }
    pub fn resilience(&self) -> ae_sync::resilience::Source {
        self.0.resilience.source()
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
