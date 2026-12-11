use super::*;
use crate::hyperchain as hc;
use ae_hyperchain::{block as consensus, chain};
use std::sync::Arc;

#[derive(Clone)]
pub struct HyperchainConfig<O> {
    pub identity: Identity,
    pub profile: Arc<chain::Profile<O>>,
    pub rules: hc::Rules,
    pub aevm: Option<ae_execution::contracts::aevm::Config>,
    // Configured nodes retain the complete transaction execution owner.
    // None preserves the explicit legacy standalone profile constructor.
    pub owned: Option<Arc<ae_execution::transactions::owned::Owned<O>>>,
    pub limits: Limits,
}
impl<O: MapOrder> HyperchainConfig<O> {
    pub fn validate_execution(&self) -> Result<(), Error> {
        if self.owned.as_ref().is_some_and(|owned| {
            owned.consensus() != ConsensusType::Pos || !self.identity.matches(owned.network())
        }) {
            return Err(Error::Identity);
        }
        Ok(())
    }
    pub fn reader<S: Read>(
        &self,
        view: View<S>,
        profile: Arc<chain::Profile<O>>,
    ) -> Result<super::super::hyperchain::Reader<S, O>, Error> {
        self.validate_execution()?;
        let aevm = match &self.owned {
            Some(owned) => owned.with_config(|base| base.aevm.cloned()),
            None => self.aevm.clone(),
        };
        let reader = super::super::hyperchain::reader(
            view,
            &self.identity,
            profile,
            super::super::hyperchain::Config {
                overlays: self.limits.overlay,
                maximum_history_headers: self.limits.history,
                configured_block_gas_limit: self.rules.configured_gas_limit.clone(),
                aevm,
            },
        )?;
        Ok(match &self.owned {
            Some(owned) => reader.with_owned_execution(owned.clone()),
            None => reader,
        })
    }
}
#[derive(Debug)]
pub enum HyperchainError<E, S = MemoryStore> {
    Repository(Error),
    Common(InsertError<S>),
    Query(chain::Error<Overlay<S>, Overlay<S>>),
    Execution(Box<hc::Error<E, Overlay<S>, Overlay<S>>>),
}
impl<E, S> From<Error> for HyperchainError<E, S> {
    fn from(e: Error) -> Self {
        Self::Repository(e)
    }
}
impl<E, S> HyperchainError<E, S> {
    pub fn host_error(&self) -> Option<&E> {
        match self {
            Self::Execution(e) => e.host_error(),
            _ => None,
        }
    }
    pub fn is_operational<H: consensus::Host<Error = E>>(&self) -> bool {
        match self {
            Self::Repository(_) => true,
            Self::Common(e) => e.is_operational(),
            Self::Query(e) => e.is_operational(),
            Self::Execution(e) => e.is_operational::<H>(),
        }
    }
}
// The caller owns a staged cache/host pair. Only the storage owner may install
// the pair after this sealed update receives a successful durable commit.
// No public input supplies precomputed output trees, scores or state roots.
pub fn prepare_hyperchain<S: Read, O: MapOrder + Clone, H: consensus::Host>(
    view: &View<S>,
    block: &Block,
    config: &HyperchainConfig<O>,
    now_ms: u64,
    state: &mut consensus::State,
    host: &mut H,
) -> Result<Update, HyperchainError<H::Error, S>> {
    prepare_hyperchain_observed(view, block, config, now_ms, state, host, None)
}
pub fn prepare_hyperchain_observed<S: Read, O: MapOrder + Clone, H: consensus::Host>(
    view: &View<S>,
    block: &Block,
    config: &HyperchainConfig<O>,
    now_ms: u64,
    state: &mut consensus::State,
    host: &mut H,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<Update, HyperchainError<H::Error, S>> {
    prepare_hyperchain_observed_with_height(
        view,
        block,
        config,
        now_ms,
        state,
        host,
        observation,
        None,
    )
}
#[allow(clippy::too_many_arguments)]
pub fn prepare_hyperchain_observed_with_height<S: Read, O: MapOrder + Clone, H: consensus::Host>(
    view: &View<S>,
    block: &Block,
    config: &HyperchainConfig<O>,
    now_ms: u64,
    state: &mut consensus::State,
    host: &mut H,
    observation: Option<&crate::instrumentation::Insertion>,
    source: Option<&crate::gossip::height::Binding>,
) -> Result<Update, HyperchainError<H::Error, S>> {
    let limits = config.limits;
    if view.identity != config.identity
        || view.identity.consensus != ConsensusType::Pos
        || !view.identity.matches(&config.profile.network)
        || view.identity.genesis != config.rules.genesis_hash
    {
        return Err(Error::Identity.into());
    }
    let current = block
        .hash()
        .map_err(|_| HyperchainError::Common(InsertError::Encoding))?;
    if view.block(current)?.is_some() {
        return Err(Error::AlreadyPresent.into());
    }
    let top = view.status.tip.ok_or(Error::Uninitialized)?;
    let header = block.header();
    if header.common().height == 0 {
        return Err(HyperchainError::Common(
            if matches!(block, Block::Micro(_)) {
                InsertError::GenesisMicro
            } else {
                InsertError::WrongGenesis
            },
        ));
    }
    let top_height = view.require_header(top)?.common().height;
    view.require_retained(header.common().height)?;
    let captured = source.filter(|_| !matches!(limits.policy.origin, Origin::Sync));
    if captured.is_none() {
        check_policy_with_height(
            header.common().height,
            top_height,
            limits.policy,
            view.resilience().state,
            view.finalized_height()?,
            None,
        )
        .map_err(HyperchainError::Common)?;
    }
    let (network, mut writes) = view.resolve_protocol(
        &config.profile.network,
        header.common().height,
        limits.history,
    )?;
    if let (Block::Key(k), Some(fork)) = (block, network.community_fork()) {
        view.insert_signal(k, fork, limits.history, &mut writes)?;
    }
    let mut profile = config.profile.as_ref().clone();
    profile.network = network;
    let reader = config.reader(view.clone(), Arc::new(profile))?;
    let parent_hash = Hash256(header.common().previous_hash);
    let context = insertion_context(view, &header, limits.history, observation).map_err(|e| {
        use ae_consensus::{headers::Error as HeaderError, insertion::Error as ContextError};
        match e {
            ContextError::Read(e) => HyperchainError::Repository(e),
            ContextError::ResourceLimit => HyperchainError::Repository(Error::ResourceLimit),
            ContextError::InvalidStoredKey(_) => {
                HyperchainError::Repository(Error::Corrupt("insertion key header"))
            }
            ContextError::Linkage(e) => HyperchainError::Execution(Box::new(match e {
                HeaderError::PreviousKeyHash => hc::Error::PreviousKeyHash,
                HeaderError::Height => hc::Error::Height,
                _ => hc::Error::Configuration,
            })),
        }
    })?;
    let previous = context.previous;
    let previous_key = context.previous_key;
    let key_hash = Hash256(header.common().previous_key_hash);
    let mut rules = config.rules.clone();
    rules.now_ms = now_ms;
    let checked_headers = hc::prepare_context::<H::Error, Overlay<S>, Overlay<S>, O>(
        block,
        &previous,
        &previous_key,
        &reader.profile,
        &rules,
    )
    .map_err(|e| HyperchainError::Execution(Box::new(e)))?;
    // Only EOE finalization needs an incoming frame during context validation.
    // Ordinary keys and a cached micro leader must not read accounting/trees.
    let branch = match block {
        Block::Key(k) => k,
        Block::Micro(_) => &previous_key,
    };
    let mut parent_view = None;
    let mut execution_history = None;
    let finalize = if checked_headers.needs_finalization() {
        let selected = reader
            .selected
            .eoe_view(parent_hash)
            .map_err(|error| HyperchainError::Query(error.into()))?
            .ok_or_else(|| {
                // aec_consensus_hc:check_eoe rejects a missing predecessor
                // state row; raised state/lookup failures remain operational.
                HyperchainError::Execution(Box::new(hc::Error::InvalidEndOfEpoch))
            })?;
        let history = Arc::new(super::super::vm_history(view, branch, limits.history)?);
        let frame =
            hc::context_frame::<H::Error, _, _>(&checked_headers, &selected, history.clone())
                .map_err(|e| HyperchainError::Execution(Box::new(e)))?;
        parent_view = Some(selected);
        execution_history = Some(history);
        Some(frame)
    } else {
        None
    };
    let (mut next, mut staged) = (state.clone(), host.clone());
    let checked = match hc::validate_context(
        checked_headers,
        finalize,
        &reader,
        &mut next,
        &mut staged,
        &rules,
    ) {
        Ok(checked) => checked,
        Err(error) => {
            if !error.is_operational::<H>() {
                *state = next;
                *host = staged;
            }
            return Err(HyperchainError::Execution(Box::new(error)));
        }
    };
    if let Some(source) = captured {
        check_policy_with_height(
            header.common().height,
            top_height,
            limits.policy,
            view.resilience().state,
            None,
            Some(source),
        )
        .map_err(HyperchainError::Common)?;
    }
    let input = view.require_record(parent_hash)?;
    let parent_view = match parent_view {
        Some(view) => view,
        None => reader
            .view(&chain::RunEnv::Hash(parent_hash.0.to_vec()))
            .map_err(HyperchainError::Query)?,
    };
    let execution_history = match execution_history {
        Some(history) => history,
        None => Arc::new(super::super::vm_history(view, branch, limits.history)?),
    };
    let history = if let Block::Key(k) = block {
        super::super::hyperchain::candidate::reward_history(
            view,
            key_hash,
            k.common.height,
            &config.rules,
            limits.history,
        )?
    } else {
        rewards::History::new()
    };
    let result = hc::execute_validated(
        checked,
        hc::ExecutionInput {
            view: &parent_view,
            fees: &input.fees,
            execution_history,
        },
        &history,
        &mut next,
        &mut staged,
        &rules,
        observation,
    );
    let out = match result {
        Ok(out) => out,
        Err(error) => {
            if !error.is_operational::<H>() {
                *state = next;
                *host = staged;
            }
            return Err(HyperchainError::Execution(Box::new(error)));
        }
    };
    let fork = if parent_hash != top && !view.children(parent_hash, limits.siblings)?.is_empty() {
        current
    } else {
        input.fork
    };
    let record = Record {
        roots: Roots::of(&out.trees),
        difficulty: out.score,
        fees: out.fees,
        fraud: false,
        fork,
    };
    let update = finish(
        view,
        block,
        Applied {
            state: out.trees,
            record,
            writes,
            events: out.transactions,
            consensus_events: out.consensus,
            consensus_state: Some(next.clone()),
            key_fraud: None,
            proof: None,
        },
        limits,
    )
    .map_err(HyperchainError::Common)?;
    *state = next;
    *host = staged;
    Ok(update)
}

#[derive(Debug)]
pub enum PinRequestError<S> {
    Repository(Error),
    Query(chain::Error<Overlay<S>, Overlay<S>>),
    Transform(crate::key::Error<Overlay<S>, Overlay<S>>),
}
impl<S> PinRequestError<S> {
    pub fn is_operational(&self) -> bool {
        match self {
            Self::Repository(_) => true,
            Self::Query(e) => e.is_operational(),
            Self::Transform(e) => e.is_operational(),
        }
    }
}
// Resolve from the incoming predecessor hash, not the currently selected tip.
// The shared key transform includes expiry and protocol migrations before the
// election contract is queried with native pre-transform context semantics.
pub fn hyperchain_pin_request<S: Read, O: MapOrder + Clone>(
    view: &View<S>,
    block: &Block,
    config: &HyperchainConfig<O>,
) -> Result<Option<Vec<u8>>, PinRequestError<S>> {
    use PinRequestError as E;
    let Block::Key(k) = block else {
        return Ok(None);
    };
    if k.common.height == 0 {
        return Ok(None);
    }
    if view.identity != config.identity
        || view.identity.consensus != ConsensusType::Pos
        || !view.identity.matches(&config.profile.network)
        || view.identity.genesis != config.rules.genesis_hash
    {
        return Err(E::Repository(Error::Identity));
    }
    let network = view
        .resolve_protocol(
            &config.profile.network,
            k.common.height,
            config.limits.history,
        )
        .map_err(E::Repository)?
        .0;
    let mut profile = config.profile.as_ref().clone();
    profile.network = network;
    let reader = config
        .reader(view.clone(), Arc::new(profile))
        .map_err(E::Repository)?;
    let parent_hash = Hash256(k.common.previous_hash);
    let previous = view
        .require_block(parent_hash)
        .map_err(E::Repository)?
        .header();
    let key_hash = match &previous {
        Header::Key(_) => parent_hash,
        Header::Micro(m) => Hash256(m.common.previous_key_hash),
    };
    let previous_key = require_key(view, key_hash).map_err(E::Repository)?;
    let input = view.require_record(parent_hash).map_err(E::Repository)?;
    let parent_view = reader
        .view(&chain::RunEnv::Hash(parent_hash.0.to_vec()))
        .map_err(E::Query)?;
    let parent = hc::Parent {
        header: &previous,
        key: &previous_key,
        view: &parent_view,
        fees: &input.fees,
        execution_history: Arc::new(
            super::super::vm_history(view, k, config.limits.history).map_err(E::Repository)?,
        ),
    };
    let prepared = hc::input_trees(&reader, &parent, k, &config.rules).map_err(E::Transform)?;
    let result = consensus::pin_request(&reader, &parent_view, &prepared.trees, k.common.height)
        .map_err(E::Query)?;
    // Other native pin_info values are rejected by execution before Host::pin.
    Ok(match result {
        Some(ae_vm_fate::value::Value::Bytes(hash)) => Some(hash),
        _ => None,
    })
}
