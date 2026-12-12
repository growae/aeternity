use super::eoe;
use ae_chain::repository as repo;
use ae_hyperchain::{
    chain,
    parent_cache::runtime::{TargetError, Targets},
};
use ae_types::Unsigned;
use ae_vm_fate::maps::MapOrder;
use num_bigint::BigInt;
use std::sync::{Arc, Weak};

pub(crate) fn cache_top<S: repo::Read>(
    view: &repo::View<S>,
    tip: ae_types::Hash256,
) -> Result<ae_hyperchain::parent_cache::ChildTop, repo::Error> {
    use ae_codec::headers::Header;
    let (hash, key) = match view.require_header(tip)? {
        Header::Key(key) => (tip, key),
        Header::Micro(micro) => {
            let hash = ae_types::Hash256(micro.common.previous_key_hash);
            let Header::Key(key) = view.require_header(hash)? else {
                return Err(repo::Error::Corrupt("parent cache generation type"));
            };
            (hash, key)
        }
    };
    if view.canonical_key(key.common.height)? != Some(hash) {
        return Err(repo::Error::Corrupt("parent cache generation index"));
    }
    // Live delivery advances this cache on key blocks only. Reconstruct the
    // same anchor on restart: an HC micro can precede the key at its height.
    Ok(ae_hyperchain::parent_cache::ChildTop {
        hash,
        height: key.common.height.into(),
    })
}

// A callback captures the then-current canonical chain. Retaining this provider
// never pins the startup tip or keeps a retired selected-state owner alive.
#[derive(Clone)]
pub struct Live<O> {
    source: Weak<eoe::Source>,
    execution: repo::HyperchainConfig<O>,
}
impl<O: Clone> Live<O> {
    pub fn new(
        source: &Arc<eoe::Source>,
        execution: &repo::HyperchainConfig<O>,
    ) -> Result<Self, eoe::Error> {
        if !source.matches(&execution.identity, &execution.profile.network) {
            return Err(eoe::Error::Identity);
        }
        Ok(Self {
            source: Arc::downgrade(source),
            execution: execution.clone(),
        })
    }
}
impl<O: MapOrder + Clone + Send + Sync + 'static> Targets for Live<O> {
    fn targets(&mut self, height: &Unsigned) -> Result<Vec<BigInt>, TargetError> {
        let source = self.source.upgrade().ok_or(TargetError::Unavailable)?;
        let captured = source
            .snapshots()
            .view()
            .map_err(|_| TargetError::Unavailable)?;
        let view = captured.value;
        let height_u64 = height.to_u64().map_err(|_| TargetError::Native)?;
        // Missing heights are native query failures. Resolve any signalled
        // protocol only after establishing that the requested key exists.
        if view
            .canonical_key(height_u64)
            .map_err(|_| TargetError::Unavailable)?
            .is_none()
        {
            return Err(TargetError::Native);
        }
        let mut profile = self.execution.profile.as_ref().clone();
        profile.network = view
            .protocol_profile(&profile.network, height_u64, self.execution.limits.history)
            .map_err(|_| TargetError::Unavailable)?;
        let reader = self
            .execution
            .reader(view, Arc::new(profile))
            .map_err(|_| TargetError::Unavailable)?;
        chain::ParentTargets {
            reader,
            epoch_length: self.execution.rules.consensus.parent_epoch_length.clone(),
            start_height: self.execution.rules.consensus.parent_start.clone(),
        }
        .targets(height)
    }
}
