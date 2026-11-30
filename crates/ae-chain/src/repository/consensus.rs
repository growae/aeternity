// aec_consensus.erl: only Cuckoo can be disabled; family comes from genesis.
use super::{ConsensusAlgorithm, Error, Identity, Unsigned, Value, integer};

pub(super) const MAX_ACTIVATIONS: usize = 1024;
// Preserve configured heights beyond the wire header's u64 domain. The Rust
// configuration parser accepts up to 4096 decimal digits (1701 binary bytes).
pub(super) const MAX_HEIGHT_BYTES: usize = 1701;

impl Identity {
    pub fn with_consensus_schedule(
        mut self,
        schedule: Vec<(Unsigned, ConsensusAlgorithm)>,
    ) -> Result<Self, Error> {
        if schedule.is_empty()
            || schedule.len() > MAX_ACTIVATIONS
            || schedule
                .iter()
                .any(|(h, _)| h.as_bytes().len() > MAX_HEIGHT_BYTES)
        {
            return Err(Error::ResourceLimit);
        }
        if schedule[0] != (0.into(), self.algorithm)
            || self.consensus != self.algorithm.family()
            || schedule
                .windows(2)
                .any(|pair| pair[0].0 >= pair[1].0 || pair[0].1 != ConsensusAlgorithm::Cuckoo)
            || (matches!(self.network.as_slice(), b"ae_mainnet" | b"ae_uat")
                && (schedule.len() != 1 || self.algorithm != ConsensusAlgorithm::Cuckoo))
        {
            return Err(Error::Identity);
        }
        self.consensus_schedule = schedule;
        Ok(self)
    }
    pub fn consensus_schedule(&self) -> &[(Unsigned, ConsensusAlgorithm)] {
        &self.consensus_schedule
    }
    pub fn algorithm_at(&self, height: u64) -> ConsensusAlgorithm {
        let height = Unsigned::from(height);
        let index = self
            .consensus_schedule
            .partition_point(|(h, _)| h <= &height);
        self.consensus_schedule[index - 1].1
    }
}

pub(super) fn tag(algorithm: ConsensusAlgorithm) -> u64 {
    match algorithm {
        ConsensusAlgorithm::Cuckoo => 0,
        ConsensusAlgorithm::OnDemand => 1,
        ConsensusAlgorithm::Hyperchain => 2,
    }
}
pub(super) fn algorithm(value: &Value) -> Result<ConsensusAlgorithm, Error> {
    match integer(value)? {
        0 => Ok(ConsensusAlgorithm::Cuckoo),
        1 => Ok(ConsensusAlgorithm::OnDemand),
        2 => Ok(ConsensusAlgorithm::Hyperchain),
        _ => Err(Error::Corrupt("identity schedule algorithm")),
    }
}
