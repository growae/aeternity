use super::*;
use ae_codec::headers::Header;
use ae_protocol::NetworkProfile;

pub(super) enum Admission<'a> {
    Block(Option<&'a Header>),
    GenerationKey,
}

pub(super) struct Pow<O> {
    pub identity: repository::Identity,
    pub execution: Owned<O>,
    pub rules: Rules,
}
pub(super) enum Strategy<O> {
    Pow(Box<Pow<O>>),
    Hyperchain(Box<hyperchain::Strategy>),
}
impl<O: MapOrder> Strategy<O> {
    pub fn mode(&self) -> ae_codec::headers::HeaderMode {
        match self {
            Self::Pow(_) => ae_codec::headers::HeaderMode::ProofOfWork,
            Self::Hyperchain(_) => ae_codec::headers::HeaderMode::Hyperchain,
        }
    }
    pub fn network(&self) -> &NetworkProfile {
        match self {
            Self::Pow(pow) => pow.execution.network(),
            Self::Hyperchain(hc) => &hc.network,
        }
    }
    pub fn genesis(&self) -> Hash256 {
        match self {
            Self::Pow(pow) => pow.rules.genesis_hash,
            Self::Hyperchain(hc) => hc.rules.genesis_hash,
        }
    }
    pub fn checkpoints(&self) -> &BTreeMap<u64, Hash256> {
        match self {
            Self::Pow(pow) => &pow.rules.checkpoints,
            Self::Hyperchain(hc) => &hc.checkpoints,
        }
    }
    pub fn micro_cycle_ms(&self) -> u64 {
        match self {
            Self::Pow(pow) => pow.rules.admission.micro_cycle_ms,
            Self::Hyperchain(hc) => hc.rules.micro_cycle_ms,
        }
    }
    pub fn validate(
        &self,
        block: &Block,
        admission: Admission<'_>,
        network: &NetworkProfile,
        now_ms: u64,
    ) -> Result<(), Error> {
        let previous = match admission {
            Admission::Block(previous) => previous,
            Admission::GenerationKey => None,
        };
        match self {
            Self::Pow(pow) => {
                let mut rules = pow.rules.admission.clone();
                rules.now_ms = now_ms;
                if let Block::Key(key) = block
                    && key.common.height == 0
                    && pow.identity.algorithm_at(0) == ae_protocol::ConsensusAlgorithm::OnDemand
                {
                    return ae_consensus::on_demand::validate_standalone_with_genesis(
                        &block.header(),
                        network,
                        now_ms,
                        pow.rules.genesis_hash,
                    )
                    .map_err(|e| Error::Validation {
                        operational: false,
                        reason: format!("{e:?}"),
                    });
                }
                let validate = if pow.identity.algorithm_at(block.header().common().height)
                    == ae_protocol::ConsensusAlgorithm::OnDemand
                {
                    ae_chain::admission::validate_on_demand
                } else {
                    ae_chain::admission::validate_pow
                };
                validate(block, network, previous, &rules).map_err(|e| {
                    // aec_headers decodes an all-zero wire seal as no_value.
                    // peer_get_generation catches the resulting exception.
                    // An explicit list of zeroes still gives incorrect_pow.
                    let absent = matches!(admission, Admission::GenerationKey)
                        && matches!(block, Block::Key(key) if key.seal == [0; 42])
                        && matches!(
                            e,
                            ae_chain::admission::PowError::Header(
                                ae_consensus::headers::Error::IncorrectProofOfWork
                            )
                        );
                    Error::Validation {
                        operational: e.is_operational(),
                        reason: if absent {
                            "validation_exception".into()
                        } else {
                            format!("{e:?}")
                        },
                    }
                })
            }
            Self::Hyperchain(hc) => {
                let mut rules = hc.rules.clone();
                rules.now_ms = now_ms;
                ae_chain::hyperchain::standalone(block, previous, network, &rules).map_err(|e| {
                    Error::Validation {
                        operational: e.is_operational(),
                        reason: format!("{e:?}"),
                    }
                })
            }
        }
    }
}
