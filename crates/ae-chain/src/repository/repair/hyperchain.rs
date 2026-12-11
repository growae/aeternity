use super::{Failure as CommonFailure, Limits, Plan, capture, finish};
use crate::{hyperchain as execution, repository::*};
use ae_hyperchain::chain;
use ae_vm_fate::maps::MapOrder;
use std::sync::Arc;

#[derive(Debug)]
pub enum Failure<S> {
    Common(CommonFailure<S>),
    Repository(Error),
    Parent(crate::dry_run::Error<chain::LookupError>),
    Execution(Box<execution::Error<hyperchain::inputs::InputError, Overlay<S>, Overlay<S>>>),
}
impl<S> From<Error> for Failure<S> {
    fn from(error: Error) -> Self {
        Self::Repository(error)
    }
}

// Historical HC callbacks need parent-chain facts. Requiring Captured rather
// than an arbitrary Host prevents maintenance from making service requests or
// publishing parent effects. A fresh disposable cache reconstructs the stored
// transition; missing historical inputs fail without changing live state.
pub fn prepare<S: Read, O: MapOrder + Clone>(
    view: &View<S>,
    target: Hash256,
    config: &HyperchainConfig<O>,
    host: &hyperchain::inputs::Captured<S>,
    limits: Limits,
) -> Result<Plan, Failure<S>> {
    if view.identity() != &config.identity
        || view.identity().consensus != ConsensusType::Pos
        || !view.identity().matches(&config.profile.network)
        || view.identity().genesis != config.rules.genesis_hash
        || !host.matches(view)
    {
        return Err(Error::Identity.into());
    }
    let input = capture(view, target, limits.commit_bytes).map_err(Failure::Common)?;
    let header = input.block.header();
    if view.identity().algorithm_at(header.common().height) != ConsensusAlgorithm::Hyperchain {
        return Err(Failure::Common(CommonFailure::UnsupportedConsensus));
    }
    let parent_hash = Hash256(header.common().previous_hash);
    let previous = view.require_header(parent_hash)?;
    let previous_key = ledger::require_key(view, Hash256(header.common().previous_key_hash))?;
    let record = view.require_record(parent_hash)?;
    let mut profile = config.profile.as_ref().clone();
    profile.network =
        view.protocol_profile(&profile.network, header.common().height, limits.history)?;
    let mut config = config.clone();
    config.limits.history = limits.history;
    config.limits.overlay = limits.overlay;
    let reader = config.reader(view.clone(), Arc::new(profile))?;
    let parent_view = reader
        .selected
        .repair_view(parent_hash, matches!(input.block, Block::Key(_)))
        .map_err(Failure::Parent)?;
    let branch = match &input.block {
        Block::Key(key) => key,
        Block::Micro(_) => &previous_key,
    };
    let history = if let Block::Key(key) = &input.block {
        hyperchain::candidate::reward_history(
            view,
            Hash256(key.common.previous_key_hash),
            key.common.height,
            &config.rules,
            limits.history,
        )?
    } else {
        crate::rewards::History::new()
    };
    let parent = execution::Parent {
        header: &previous,
        key: &previous_key,
        view: &parent_view,
        fees: &record.fees,
        execution_history: Arc::new(vm_history(view, branch, limits.history)?),
    };
    let out = execution::repair_state(
        &input.block,
        &parent,
        &history,
        &reader,
        host,
        &config.rules,
    )
    .map_err(|error| Failure::Execution(Box::new(error)))?;
    finish(view, target, input, out.trees, limits).map_err(Failure::Common)
}
