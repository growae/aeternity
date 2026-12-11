// aec_chain_state:apply_node_transactions and aec_trees pre-transform, fa2a6d7.
// Copyright (c) 2017, Aeternity Anstalt. ISC notice in repository LICENSE.
use crate::{
    admission,
    block::Block,
    execution::{Parent, with_block_environment},
    forks, rewards,
};
use ae_codec::headers::{Header, HeaderError, KeyHeader};
use ae_consensus::{headers, target::TargetError};
use ae_execution::{Context, transactions};
use ae_protocol::{ConsensusType, Protocol, coinbase};
use ae_state::{
    Trees,
    calls::{Call, Calls},
    contracts,
};
use ae_trie::{MemoryStore, NodeReader, NodeWriter};
use ae_types::{Hash256, Unsigned};
use ae_vm_fate::maps::MapOrder;
use num_bigint::Sign;

pub mod candidate;

#[derive(Debug, Clone)]
pub struct Rules {
    pub admission: admission::PowRules,
    pub expected_mine_rate: ae_consensus::target::MineRate,
    pub reward_delay: u64,
    pub genesis_hash: Hash256,
    pub reward_policy: Option<rewards::Policy>,
    pub custom_forks: forks::CustomForks,
    pub preset_forks: forks::PresetForks,
    pub fork_limits: forks::Limits,
    pub max_calls: usize,
    pub max_reward_history: usize,
    pub checkpoints: headers::Checkpoints,
}
impl Rules {
    pub fn new(admission: admission::PowRules, genesis_hash: Hash256) -> Self {
        Self {
            admission,
            expected_mine_rate: Default::default(),
            genesis_hash,
            reward_delay: coinbase::REWARD_DELAY,
            reward_policy: None,
            custom_forks: Default::default(),
            preset_forks: Default::default(),
            fork_limits: Default::default(),
            max_calls: 100_000,
            max_reward_history: 100_000,
            checkpoints: Default::default(),
        }
    }
}
#[derive(Debug)]
pub enum Error<A = MemoryStore, C = MemoryStore> {
    Admission(admission::PowError),
    Header(headers::Error),
    Encoding(HeaderError),
    WrongConsensus,
    ParentState,
    InvalidFees,
    InvalidGas,
    VersionRegression,
    GasFees(GasFeesError),
    Expiry(ae_execution::Error),
    ForkAsset,
    Migration(forks::Error<A, C>),
    Rewards(rewards::Error),
    Difficulty(TargetError),
    StateHash { actual: Hash256, expected: Hash256 },
}
impl<A, C> Error<A, C> {
    pub fn is_operational(&self) -> bool {
        match self {
            Self::Header(headers::Error::Target(
                TargetError::InvalidRate | TargetError::RateRead,
            )) => true,
            Self::Admission(admission::PowError::Header(headers::Error::Protocol(e)))
            | Self::Header(headers::Error::Protocol(e))
                if e.is_operational() =>
            {
                true
            }
            Self::Admission(admission::PowError::Body(e)) => e.is_operational(),
            Self::Header(
                headers::Error::InvalidHistory | headers::Error::MissingHistory { .. },
            ) => true,
            Self::Admission(_)
            | Self::Header(_)
            | Self::StateHash { .. }
            | Self::VersionRegression => false,
            _ => true,
        }
    }
}
#[derive(Debug)]
pub enum GasFeesError {
    Tree(ae_trie::Error),
    Call(contracts::Error),
    ResourceLimit,
}
pub fn gas_fees<S: NodeReader>(
    calls: &Calls<S>,
    max_calls: usize,
) -> Result<Unsigned, GasFeesError> {
    let mut total = Unsigned::from(0u64);
    for (i, item) in calls.tree().iter().enumerate() {
        if i >= max_calls {
            return Err(GasFeesError::ResourceLimit);
        }
        let (_, v) = item.map_err(GasFeesError::Tree)?;
        let ae_trie::Value::Bytes(bytes) = v else {
            return Err(GasFeesError::Call(contracts::Error::InvalidValue));
        };
        let call = Call::deserialize([0; 32], &bytes).map_err(GasFeesError::Call)?;
        total = total.add(&rewards::unsigned(
            rewards::number(&call.gas_used) * rewards::number(&call.gas_price),
        ));
    }
    Ok(total)
}
#[derive(Debug)]
pub struct Prepared<A = MemoryStore, C = MemoryStore> {
    trees: Trees<A, C>,
    fees: Unsigned,
    reward: Option<rewards::Award>,
}
impl<A: NodeReader, C: NodeReader> Prepared<A, C> {
    pub fn trees(&self) -> &Trees<A, C> {
        &self.trees
    }
    pub fn fees(&self) -> &Unsigned {
        &self.fees
    }
    pub fn reward(&self) -> Option<&rewards::Award> {
        self.reward.as_ref()
    }
    pub fn into_trees(self) -> Trees<A, C> {
        self.trees
    }
}
// Candidate state preparation is also used before the header state hash/seal
// are available. It does not certify the header or publish the chain tip.
pub fn prepare<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    trees: &Trees<A, C>,
    header: &KeyHeader,
    parent: &Parent<'_>,
    history: &rewards::History,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
) -> Result<Prepared<A, C>, Error<A, C>> {
    prepare_inner(trees, header, parent, history, execution, rules, false)
}
pub fn prepare_on_demand<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    trees: &Trees<A, C>,
    header: &KeyHeader,
    parent: &Parent<'_>,
    history: &rewards::History,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
) -> Result<Prepared<A, C>, Error<A, C>> {
    let key_hash = Header::Key(header.clone())
        .hash()
        .map_err(Error::Encoding)?
        .0;
    let gas = execution
        .network
        .fixed_block_gas_limit()
        .map_or_else(|| rules.admission.configured_gas_limit.clone(), Into::into);
    crate::execution::with_block_environment_difficulty(
        execution,
        header,
        header.time,
        key_hash,
        &gas,
        ae_consensus::on_demand::TAG.into(),
        |execution| prepare_inner(trees, header, parent, history, execution, rules, true),
    )
}
fn prepare_inner<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    trees: &Trees<A, C>,
    header: &KeyHeader,
    parent: &Parent<'_>,
    history: &rewards::History,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
    in_environment: bool,
) -> Result<Prepared<A, C>, Error<A, C>> {
    if execution.consensus != ConsensusType::Pow {
        return Err(Error::WrongConsensus);
    }
    if parent.fees.sign() == Sign::Minus {
        return Err(Error::InvalidFees);
    }
    if rules.admission.configured_gas_limit.sign() == Sign::Minus
        && execution.network.fixed_block_gas_limit().is_none()
    {
        return Err(Error::InvalidGas);
    }
    let gas = rewards::unsigned(
        execution
            .network
            .fixed_block_gas_limit()
            .map_or_else(|| rules.admission.configured_gas_limit.clone(), Into::into),
    );
    let transform = if in_environment {
        pre_transform_in_environment
    } else {
        pre_transform
    };
    let base = transform(
        trees,
        header,
        parent,
        execution,
        TransformRules {
            gas: &gas,
            custom_forks: &rules.custom_forks,
            preset_forks: &rules.preset_forks,
            fork_limits: rules.fork_limits,
            max_calls: rules.max_calls,
        },
    )?;
    let mut next = base.trees;
    let fees = base.fees;
    let policy = rewards::Policy::for_network(execution.network, rules.reward_policy.clone());
    let reward = rewards::grant(
        &mut next,
        header,
        parent.reported_fraud,
        &rewards::Schedule {
            history,
            delay: rules.reward_delay,
            policy: &policy,
            max_history: rules.max_reward_history,
            genesis_hash: rules.genesis_hash,
        },
    )
    .map_err(Error::Rewards)?;
    Ok(Prepared {
        trees: next,
        fees,
        reward,
    })
}
pub(crate) struct TransformRules<'a> {
    pub gas: &'a Unsigned,
    pub custom_forks: &'a forks::CustomForks,
    pub preset_forks: &'a forks::PresetForks,
    pub fork_limits: forks::Limits,
    pub max_calls: usize,
}
pub(crate) struct Transformed<A, C> {
    pub trees: Trees<A, C>,
    pub fees: Unsigned,
}
// Shared tree expiry and protocol migration. Consensus-specific leader steps
// and rewards run after this stage in the corresponding executor.
pub(crate) fn pre_transform<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    trees: &Trees<A, C>,
    header: &KeyHeader,
    parent: &Parent<'_>,
    execution: &transactions::Config<'_, O>,
    rules: TransformRules<'_>,
) -> Result<Transformed<A, C>, Error<A, C>> {
    pre_transform_with(
        trees,
        header,
        parent,
        execution,
        &rules,
        |next, migration, context| {
            let key_hash = Header::Key(header.clone())
                .hash()
                .map_err(Error::Encoding)?
                .0;
            with_block_environment(
                execution,
                header,
                header.time,
                key_hash,
                &rewards::number(rules.gas),
                |config| {
                    forks::apply(
                        next,
                        migration,
                        context,
                        config,
                        rules.gas,
                        rules.fork_limits,
                    )
                },
            )
            .map_err(Error::Difficulty)?
            .map_err(Error::Migration)
        },
    )
}
// The caller has already constructed the exact environment. In particular,
// HC's fake candidate header has native difficulty -1, despite its encoded
// target word being u32::MAX. Do not reconstruct that environment from bytes.
pub(crate) fn pre_transform_in_environment<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
>(
    trees: &Trees<A, C>,
    header: &KeyHeader,
    parent: &Parent<'_>,
    execution: &transactions::Config<'_, O>,
    rules: TransformRules<'_>,
) -> Result<Transformed<A, C>, Error<A, C>> {
    pre_transform_with(
        trees,
        header,
        parent,
        execution,
        &rules,
        |next, migration, context| {
            forks::apply(
                next,
                migration,
                context,
                execution,
                rules.gas,
                rules.fork_limits,
            )
            .map_err(Error::Migration)
        },
    )
}
fn pre_transform_with<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    trees: &Trees<A, C>,
    header: &KeyHeader,
    parent: &Parent<'_>,
    execution: &transactions::Config<'_, O>,
    rules: &TransformRules<'_>,
    migrate: impl FnOnce(&mut Trees<A, C>, &forks::Migration, &Context) -> Result<(), Error<A, C>>,
) -> Result<Transformed<A, C>, Error<A, C>> {
    if parent.fees.sign() == Sign::Minus {
        return Err(Error::InvalidFees);
    }
    let current = Protocol::try_from(header.common.version).map_err(|e| Error::Header(e.into()))?;
    let previous = parent.headers.previous.common().version;
    if header.common.version < previous {
        return Err(Error::VersionRegression);
    }
    let fees = gas_fees(&trees.calls, rules.max_calls)
        .map_err(Error::GasFees)?
        .add(&rewards::unsigned(parent.fees.clone()));
    let context = Context::transaction(header.common.height, current);
    let mut next = trees.clone();
    next.calls.prune();
    ae_execution::oracles::prune(&mut next.accounts, &mut next.oracles, context.height)
        .map_err(Error::Expiry)?;
    ae_execution::names::prune(&mut next.accounts, &mut next.names, context.height, current)
        .map_err(Error::Expiry)?;
    if header.common.version > previous {
        let migration = if let Some(allocations) = rules.custom_forks.get(&current) {
            forks::Migration {
                allocations: allocations.clone(),
                contracts: vec![],
            }
        } else if let Some(preset) = rules.preset_forks.get(&current) {
            preset.clone()
        } else {
            forks::public(execution.network, current).map_err(|_| Error::ForkAsset)?
        };
        migrate(&mut next, &migration, &context)?;
    }
    Ok(Transformed { trees: next, fees })
}
#[derive(Debug)]
pub struct Executed {
    hash: Hash256,
    state_hash: Hash256,
    closed_generation_fees: Unsigned,
    reward: Option<rewards::Award>,
}
impl Executed {
    pub fn hash(&self) -> Hash256 {
        self.hash
    }
    pub fn state_hash(&self) -> Hash256 {
        self.state_hash
    }
    pub fn closed_generation_fees(&self) -> &Unsigned {
        &self.closed_generation_fees
    }
    pub fn reward(&self) -> Option<&rewards::Award> {
        self.reward.as_ref()
    }
}
pub fn pow_key<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    header: &KeyHeader,
    trees: &mut Trees<A, C>,
    parent: &Parent<'_>,
    history: &rewards::History,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
) -> Result<Executed, Error<A, C>> {
    execute_key(header, trees, parent, history, execution, rules, false)
}
pub fn on_demand_key<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    header: &KeyHeader,
    trees: &mut Trees<A, C>,
    parent: &Parent<'_>,
    history: &rewards::History,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
) -> Result<Executed, Error<A, C>> {
    execute_key(header, trees, parent, history, execution, rules, true)
}
pub(crate) struct KeyContext<'a, 'p> {
    header: &'a KeyHeader,
    headers: headers::Context<'p>,
    block: Block,
    on_demand: bool,
}
pub(crate) fn key_context<'a, 'p, A, C>(
    header: &'a KeyHeader,
    headers: headers::Context<'p>,
    network: &ae_protocol::NetworkProfile,
    consensus: ConsensusType,
    rules: &Rules,
    on_demand: bool,
) -> Result<KeyContext<'a, 'p>, Error<A, C>> {
    if consensus != ConsensusType::Pow {
        return Err(Error::WrongConsensus);
    }
    let block = Block::Key(header.clone());
    let validate = if on_demand {
        admission::validate_on_demand
    } else {
        admission::validate_pow
    };
    validate(&block, network, Some(headers.previous), &rules.admission)
        .map_err(Error::Admission)?;
    if on_demand {
        headers::validate_linkage(&block.header(), &headers).map_err(Error::Header)?;
    } else {
        headers::validate_context_with_rate(
            &block.header(),
            &headers,
            &rules.checkpoints,
            &rules.expected_mine_rate,
        )
        .map_err(Error::Header)?;
    }
    Ok(KeyContext {
        header,
        headers,
        block,
        on_demand,
    })
}
fn execute_key<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    header: &KeyHeader,
    trees: &mut Trees<A, C>,
    parent: &Parent<'_>,
    history: &rewards::History,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
    on_demand: bool,
) -> Result<Executed, Error<A, C>> {
    let checked = key_context::<A, C>(
        header,
        parent.headers,
        execution.network,
        execution.consensus,
        rules,
        on_demand,
    )?;
    key_validated(
        checked,
        trees,
        history,
        &crate::execution::Accounting::from_parent(parent),
        execution,
        rules,
    )
}
pub(crate) fn key_validated<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    checked: KeyContext<'_, '_>,
    trees: &mut Trees<A, C>,
    history: &rewards::History,
    accounting: &crate::execution::Accounting,
    execution: &transactions::Config<'_, O>,
    rules: &Rules,
) -> Result<Executed, Error<A, C>> {
    let KeyContext {
        header,
        headers,
        block,
        on_demand,
    } = checked;
    let parent = Parent {
        headers,
        previous_generation: crate::execution::PreviousGeneration::Missing,
        fees: accounting.fees.clone(),
        reported_fraud: accounting.reported_fraud,
    };
    if trees.roots().hash().0 != parent.headers.previous.common().state_hash {
        return Err(Error::ParentState);
    }
    let prepare = if on_demand {
        prepare_on_demand
    } else {
        prepare
    };
    let prepared = prepare(trees, header, &parent, history, execution, rules)?;
    let actual = prepared.trees.roots().hash();
    let expected = Hash256(header.common.state_hash);
    if actual != expected {
        return Err(Error::StateHash { actual, expected });
    }
    let r = Executed {
        hash: block.hash().map_err(Error::Encoding)?,
        state_hash: actual,
        closed_generation_fees: prepared.fees,
        reward: prepared.reward,
    };
    *trees = prepared.trees;
    Ok(r)
}
