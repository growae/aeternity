// Native hard-fork and consensus selectors, aeternity fa2a6d7. ISC: LICENSE.
use super::*;
use ae_consensus::cuckoo::EdgeBits;
use ae_protocol::ConsensusAlgorithm;

pub struct KeyBlockRules {
    pub protocol: u32,
    pub edge_bits: EdgeBits,
    pub checkpoints: BTreeMap<u64, Hash256>,
}
impl<O: MapOrder + Send + Sync + 'static> Importer<O> {
    // These calls belong on a bounded service worker. They read only this
    // captured importer and its database; no replacement owner or default chain.
    pub fn key_block_consensus(
        &self,
        height: u128,
    ) -> Result<(ae_codec::headers::HeaderMode, ConsensusAlgorithm), Error> {
        self.check_open()?;
        Ok((
            self.context.strategy.mode(),
            self.algorithm_at(height.min(u128::from(u64::MAX)) as u64),
        ))
    }
    pub fn key_block_rules(&self, height: u128) -> Result<KeyBlockRules, Error> {
        self.check_open()?;
        let network = self.context.strategy.network();
        let view = self.context.db.view()?;
        let protocol = if let Ok(height) = u64::try_from(height) {
            view.protocol_profile(network, height, self.context.config.ledger.history)?
                .version_at(height)
                .map_err(repository::Error::Protocol)?
        } else if let Some(fork) = network.community_fork() {
            // The native selector uses the untruncated preceding height after
            // the signaling interval. Only MAX+1 has a representable parent.
            let prior = u64::try_from(height - 1)
                .ok()
                .map(|height| view.canonical_key(height))
                .transpose()?
                .flatten();
            match prior {
                Some(hash) => {
                    let header = view.require_header(hash)?;
                    if u128::from(header.common().height) != height - 1 {
                        return Err(repository::Error::Corrupt("selected signaling height").into());
                    }
                    header.common().version
                }
                None => fork.version,
            }
        } else {
            network.scheduled_protocol_at(u64::MAX) as u32
        };
        let edge_bits = match &self.context.strategy {
            strategy::Strategy::Pow(pow) => pow.rules.admission.edge_bits,
            strategy::Strategy::Hyperchain(_) => EdgeBits::default(),
        };
        let checkpoints = u64::try_from(height)
            .ok()
            .and_then(|height| {
                self.context
                    .strategy
                    .checkpoints()
                    .get(&height)
                    .map(|hash| (height, *hash))
            })
            .into_iter()
            .collect();
        self.check_open()?;
        Ok(KeyBlockRules {
            protocol,
            edge_bits,
            checkpoints,
        })
    }
}
