// Fixed startup choices, assembled before a database or worker is opened.
use super::{
    consensus::{self, Checked, Kind},
    presets, protocols,
    resolution::Resolved,
};
use ae_chain::repository::Identity;
use ae_codec::headers::{CommonHeader, Header, KeyHeader};
use ae_hyperchain::consensus_contract::Contracts;
use ae_protocol::{ConsensusAlgorithm, NetworkProfile};
use ae_types::Hash256;
use std::{fmt, sync::Arc};

mod beneficiaries;
mod child_timing;
mod hyperchain_rewards;
pub mod mine_rate;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Resolution(super::resolution::Error),
    Consensus(consensus::Error),
    Protocols(protocols::Error),
    GenesisTime,
    MicroCycle,
    RewardDelay,
    Beneficiaries(ae_chain::rewards::AllocationError),
    CuckooGraph,
    Genesis,
    ConsensusBinding,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "chain startup configuration error: {self:?}")
    }
}
impl std::error::Error for Error {}
#[derive(Debug, Clone)]
pub struct Settings {
    profile: NetworkProfile,
    consensus: Checked,
    genesis_time: u64,
    child_timing: child_timing::Input,
    hyperchain_inputs: Option<Arc<consensus::HyperchainInputs>>,
    hyperchain_rewards: Option<Arc<Result<hyperchain_rewards::Rewards, presets::Error>>>,
    hyperchain_contracts: Option<Arc<Result<Contracts, presets::Error>>>,
    expected_mine_rate: mine_rate::Input,
    retarget_rate: ae_consensus::target::MineRate,
    micro_cycle_ms: u64,
    reward_delay: u64,
    reward_policy: Option<ae_chain::rewards::Policy>,
    cuckoo_edge_bits: ae_consensus::cuckoo::EdgeBits,
}
impl PartialEq for Settings {
    fn eq(&self, other: &Self) -> bool {
        // Rebinding compares captured inputs, not the private capability
        // allocated while resolving an equivalent configured generation.
        self.profile == other.profile
            && self.consensus == other.consensus
            && self.genesis_time == other.genesis_time
            && self.child_timing == other.child_timing
            && self.hyperchain_inputs == other.hyperchain_inputs
            && self.hyperchain_rewards == other.hyperchain_rewards
            && self.hyperchain_contracts == other.hyperchain_contracts
            && self.expected_mine_rate == other.expected_mine_rate
            && self.micro_cycle_ms == other.micro_cycle_ms
            && self.reward_delay == other.reward_delay
            && self.reward_policy == other.reward_policy
            && self.cuckoo_edge_bits == other.cuckoo_edge_bits
    }
}
impl Settings {
    pub fn resolve(
        resolved: &Resolved<'_>,
        command_line_network: Option<&[u8]>,
    ) -> Result<Self, Error> {
        let network = resolved
            .network_id(command_line_network)
            .map_err(Error::Resolution)?;
        let consensus = resolved
            .consensus(&network)
            .map_err(Error::Consensus)?
            .check()
            .map_err(Error::Consensus)?;
        let fork = resolved
            .get(&["fork_management", "fork"])
            .map_err(Error::Resolution)?;
        let profile = resolved
            .protocols(&network)
            .map_err(Error::Protocols)?
            .build(consensus.genesis().kind(), fork)
            .map_err(Error::Protocols)?;
        let genesis_time = if consensus.genesis().kind() == Kind::Hyperchain {
            // Native HC accessors read user chain.consensus."0" even when
            // the selected schedule came from application configuration.
            resolved
                .get(&["chain", "consensus", "0", "config", "genesis_start_time"])
                .map_err(Error::Resolution)?
                .map_or(Ok(0), |v| {
                    protocols::integer(v)
                        .and_then(|n| u64::try_from(n).ok())
                        .ok_or(Error::GenesisTime)
                })?
        } else {
            0
        };
        let cuckoo_edge_bits = if consensus.genesis().kind() == Kind::PowCuckoo {
            let bits = resolved
                .mining_edge_bits(&29.into())
                .map_err(Error::Resolution)?;
            u8::try_from(bits)
                .ok()
                .and_then(ae_consensus::cuckoo::EdgeBits::new)
                .ok_or(Error::CuckooGraph)?
        } else {
            Default::default()
        };
        let (child_timing, hyperchain_inputs) = if consensus.genesis().kind() == Kind::Hyperchain {
            (
                child_timing::Input::resolve(resolved)?,
                Some(Arc::new(
                    consensus::HyperchainInputs::resolve(resolved).map_err(Error::Resolution)?,
                )),
            )
        } else {
            Default::default()
        };
        // Keep user IDs with the selected chain for execution and rebind.
        // Defer errors to the contract consumer so preset error ordering stays intact.
        let hyperchain_contracts = (consensus.genesis().kind() == Kind::Hyperchain)
            .then(|| Arc::new(presets::hyperchain::configured_contracts(resolved)));
        let hyperchain_rewards = (consensus.genesis().kind() == Kind::Hyperchain)
            .then(|| Arc::new(hyperchain_rewards::Rewards::resolve(resolved)));
        let expected_mine_rate = mine_rate::Input::select(resolved);
        let retarget_rate = expected_mine_rate.retarget();
        Ok(Self {
            cuckoo_edge_bits,
            reward_policy: beneficiaries::resolve(resolved, &profile)?,
            profile,
            consensus,
            genesis_time,
            child_timing,
            hyperchain_inputs,
            hyperchain_rewards,
            hyperchain_contracts,
            reward_delay: beneficiary_reward_delay(resolved)?,
            micro_cycle_ms: micro_block_cycle(resolved)
                .map_err(Error::Resolution)?
                .as_u64()
                .filter(|v| *v <= 86_400_000)
                .ok_or(Error::MicroCycle)?,
            // Keep one lazy input and retarget identity per configured generation.
            // Neither is part of the canonical chain identity.
            expected_mine_rate,
            retarget_rate,
        })
    }
    pub fn profile(&self) -> &NetworkProfile {
        &self.profile
    }
    pub fn consensus(&self) -> &Checked {
        &self.consensus
    }
    pub(crate) fn configured_hyperchain(
        &self,
        election: [u8; 32],
    ) -> Result<ae_sync::chain::hyperchain::configuration::Configuration, consensus::Error> {
        self.consensus.genesis().configured_hyperchain(
            election,
            self.hyperchain_inputs
                .as_deref()
                .ok_or(consensus::Error::Kind)?,
        )
    }
    pub(crate) fn hyperchain_contracts(&self) -> Result<Option<Contracts>, presets::Error> {
        self.hyperchain_contracts.as_deref().cloned().transpose()
    }
    pub(crate) fn hyperchain_rewards(
        &self,
    ) -> Result<Option<hyperchain_rewards::Rewards>, presets::Error> {
        self.hyperchain_rewards.as_deref().cloned().transpose()
    }
    pub fn expected_mine_rate(&self) -> Result<mine_rate::Value, super::resolution::Error> {
        self.expected_mine_rate.read()
    }
    pub(crate) fn mine_rate_input(&self) -> &mine_rate::Input {
        &self.expected_mine_rate
    }
    pub fn reward_policy(&self) -> Option<&ae_chain::rewards::Policy> {
        self.reward_policy.as_ref()
    }
    pub fn reward_delay(&self) -> u64 {
        self.reward_delay
    }
    pub(crate) fn child_block_time(&self) -> Result<u64, &'static str> {
        self.child_timing.interval.ok_or("child_block_time")
    }
    pub(crate) fn production_window(&self) -> Option<u64> {
        self.child_timing.production
    }
    pub fn micro_cycle_ms(&self) -> u64 {
        self.micro_cycle_ms
    }
    pub fn cuckoo_edge_bits(&self) -> ae_consensus::cuckoo::EdgeBits {
        self.cuckoo_edge_bits
    }
    pub fn retarget_rate(&self) -> ae_consensus::target::MineRate {
        self.retarget_rate.clone()
    }
    pub fn genesis_header(&self, state_hash: Hash256) -> KeyHeader {
        let target = match self.consensus.genesis().kind() {
            Kind::PowCuckoo if self.profile.network_id() == b"ae_mainnet" => 0x1f1f1f1f,
            Kind::PowCuckoo => 0x2100ffff,
            Kind::OnDemand => 1338,
            Kind::Hyperchain => 0,
            Kind::Unknown => unreachable!("checked consensus"),
        };
        KeyHeader {
            common: CommonHeader {
                version: self.profile.scheduled_protocol_at(0) as u32,
                height: 0,
                previous_hash: ae_state::genesis::CONTRIBUTORS_MESSAGES_HASH,
                previous_key_hash: [0; 32],
                state_hash: state_hash.0,
            },
            miner: [0; 32],
            beneficiary: [0; 32],
            target,
            seal: [0; 42],
            nonce: 0,
            time: self.genesis_time,
            info: None,
            hole: false,
            end_of_epoch: false,
        }
    }
    // Execution choices remain an explicit caller-owned binding. This
    // method does not invent a VM profile or read host architecture defaults.
    pub fn identity(
        &self,
        state_hash: Hash256,
        execution_profile: Hash256,
    ) -> Result<Identity, Error> {
        let header = Header::Key(self.genesis_header(state_hash));
        let hash = header.hash().map_err(|_| Error::Genesis)?;
        let public = match self.profile.network_id() {
            b"ae_mainnet" => Some(ae_state::genesis::Network::Mainnet),
            b"ae_uat" => Some(ae_state::genesis::Network::Uat),
            _ => None,
        };
        if let Some(network) = public
            && ae_state::genesis::header(network).map_err(|_| Error::Genesis)? != header
        {
            return Err(Error::Genesis);
        }
        let algorithm = match self.consensus.genesis().kind() {
            Kind::PowCuckoo => ConsensusAlgorithm::Cuckoo,
            Kind::OnDemand => ConsensusAlgorithm::OnDemand,
            Kind::Hyperchain => ConsensusAlgorithm::Hyperchain,
            Kind::Unknown => unreachable!("checked consensus"),
        };
        let schedule = self
            .consensus
            .entries()
            .iter()
            .map(|(height, specification)| {
                let (_, bytes) = height.to_bytes_be();
                let height = ae_types::Unsigned::from_field_bytes(&bytes)
                    .map_err(|_| Error::ConsensusBinding)?;
                let algorithm = match specification.kind() {
                    Kind::PowCuckoo => ConsensusAlgorithm::Cuckoo,
                    Kind::OnDemand => ConsensusAlgorithm::OnDemand,
                    Kind::Hyperchain => ConsensusAlgorithm::Hyperchain,
                    Kind::Unknown => unreachable!("checked consensus"),
                };
                Ok((height, algorithm))
            })
            .collect::<Result<_, Error>>()?;
        Identity::for_algorithm(&self.profile, hash, execution_profile, algorithm)
            .with_consensus_schedule(schedule)
            .map_err(|_| Error::ConsensusBinding)
    }
}

// aec_governance:micro_block_cycle reads user configuration, application
// environment, then the governance default (not the schema default).
pub fn micro_block_cycle(
    resolved: &Resolved<'_>,
) -> Result<serde_json::Value, super::resolution::Error> {
    resolved.user_or_application(
        &["mining", "micro_block_cycle"],
        "aecore",
        "micro_block_cycle",
        &serde_json::json!(3000),
    )
}

// aec_governance:beneficiary_reward_delay: user, application, then 180.
// Native rejects a delay below the two-generation fraud reporting window.
// Prepared Rust execution uses bounded integral heights, captured at startup.
pub fn beneficiary_reward_delay(resolved: &Resolved<'_>) -> Result<u64, Error> {
    resolved
        .user_or_application(
            &["mining", "beneficiary_reward_delay"],
            "aecore",
            "beneficiary_reward_delay",
            &serde_json::json!(ae_protocol::coinbase::REWARD_DELAY),
        )
        .map_err(Error::Resolution)?
        .as_u64()
        .filter(|delay| *delay >= ae_protocol::coinbase::FRAUD_REPORT_DELAY)
        .ok_or(Error::RewardDelay)
}

#[cfg(test)]
mod operator_reward_delay;
#[cfg(test)]
mod operator_tests;

#[cfg(test)]
mod operator_mine_rate;

#[cfg(test)]
mod height_tests;
