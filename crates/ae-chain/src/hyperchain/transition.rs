use super::{Error, Outcome, Parent, Rules, validation};
use crate::{block::Block, execution, key, rewards};
use ae_codec::headers::{Header, KeyHeader};
use ae_execution::{Context as ExecutionContext, transactions::batch};
use ae_hyperchain::{
    block as hc,
    chain::{self, Reader},
    epochs, signing,
};
use ae_protocol::{Protocol, coinbase};
use ae_trie::NodeWriter;
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use ae_vm_fate::{machine::program::remote::context::Consensus, maps::MapOrder};
use std::sync::Arc;

pub(super) fn frame<E, A: Clone, C: Clone>(
    parent: &Parent<'_, A, C>,
    key: &KeyHeader,
    height: u64,
    time: u64,
    hash: Hash256,
    gas: &Unsigned,
) -> Result<chain::View<A, C>, Error<E, A, C>> {
    make_frame(
        parent.view,
        parent.execution_history.clone(),
        key,
        height,
        time,
        hash,
        gas,
    )
}
fn make_frame<E, A: Clone, C: Clone>(
    view: &chain::View<A, C>,
    history: Arc<ae_execution::chain_history::Snapshot>,
    key: &KeyHeader,
    height: u64,
    time: u64,
    hash: Hash256,
    gas: &Unsigned,
) -> Result<chain::View<A, C>, Error<E, A, C>> {
    let mut v = view.clone();
    v.context = ExecutionContext::transaction(
        height,
        Protocol::try_from(key.common.version).map_err(Error::Protocol)?,
    );
    v.history = history;
    v.environment.auth_tx_hash = None;
    v.environment.origin = [0; 32];
    v.environment.gas_price = 0.into();
    v.environment.fee = 0.into();
    v.environment.beneficiary = key.beneficiary;
    v.environment.timestamp = time.into();
    v.environment.difficulty = key.target.into();
    v.environment.block_gas_limit = rewards::number(gas);
    v.environment.consensus = Consensus::Pos;
    v.environment.key_hash = hash.0;
    if let Some(a) = &mut v.aevm {
        a.environment.genesis_height = 0;
        a.environment.key_hash = hash.0;
        a.environment.history = v.history.clone();
        a.environment.beneficiary = AccountPublicKey(key.beneficiary);
        a.environment.difficulty = key.target.into();
        a.environment.timestamp_ms = time.into();
        a.environment.block_gas_limit = rewards::number(gas);
        a.environment.auth_tx_hash = None;
        a.network_id = v.environment.network_id.clone().into();
        a.event_context = ae_execution::aevm_chain::EventContext::None;
    }
    Ok(v)
}
fn grant<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder, S: chain::Source<A, C>, E>(
    reader: &Reader<A, C, O, S>,
    view: &mut chain::View<A, C>,
    header: &KeyHeader,
    history: &rewards::History,
    rules: &Rules,
) -> Result<(), Error<E, A, C>> {
    if header.common.height <= rules.reward_delay {
        return Ok(());
    }
    let after_height = header.common.height - rules.reward_delay + 1;
    let mut after = header;
    let mut left = rules.max_reward_history;
    while after.common.height > after_height {
        after = &rewards::predecessor(after, history, &mut left)
            .map_err(Error::Rewards)?
            .1
            .header;
    }
    if after.common.height != after_height {
        return Err(Error::Rewards(rewards::Error::HistoryInvalid));
    }
    let (_, current) = rewards::predecessor(after, history, &mut left).map_err(Error::Rewards)?;
    let (before_hash, before) =
        rewards::predecessor(&current.header, history, &mut left).map_err(Error::Rewards)?;
    if before.header.common.height == 0 && before_hash != rules.genesis_hash {
        return Err(Error::Rewards(rewards::Error::HistoryInvalid));
    }
    let fees = current
        .fees
        .as_ref()
        .ok_or(Error::Rewards(rewards::Error::FeesMissing(
            Header::Key(current.header.clone())
                .hash()
                .map_err(Error::Encoding)?,
        )))?;
    let reward = &rules.fixed_coinbase;
    for (i, k) in [&before.header, &current.header, after]
        .into_iter()
        .enumerate()
    {
        let part = rewards::unsigned(
            rewards::number(fees) * rewards::number(&rules.fee_distribution[i]) / 100u32,
        );
        let amount = if i == 1 { part.add(reward) } else { part };
        if k.hole || k.common.height == 0 {
            continue;
        }
        let next = reader
            .with_execution(view, |cfg| {
                epochs::apply(
                    &view.trees,
                    reader.profile.contracts,
                    &epochs::Transition::Reward {
                        height: (header.common.height - rules.reward_delay).into(),
                        beneficiary: AccountPublicKey(k.beneficiary),
                        amount,
                    },
                    &view.context,
                    cfg,
                )
            })
            .map_err(Error::Contract)?;
        view.trees = Arc::new(next);
    }
    Ok(())
}
// Logical execution never publishes durable records. The ledger owner stages
// this cache/host pair until its block/state/index batch commits. Native cache
// prefixes are retained on modeled native errors; operational failures retry.
pub fn execute<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    block: &Block,
    parent: &Parent<'_, A, C>,
    history: &rewards::History,
    reader: &Reader<A, C, O, S>,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    execute_observed(block, parent, history, reader, state, host, rules, None)
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_observed<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    block: &Block,
    parent: &Parent<'_, A, C>,
    history: &rewards::History,
    reader: &Reader<A, C, O, S>,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    validate_parent(parent.view, reader)?;
    let headers = prepare_context(block, parent.header, parent.key, &reader.profile, rules)?;
    let finalize = if headers.needs_finalization() {
        Some(context_frame(
            &headers,
            parent.view,
            parent.execution_history.clone(),
        )?)
    } else {
        None
    };
    let checked = validate_context(headers, finalize, reader, state, host, rules)?;
    execute_validated(
        checked,
        ExecutionInput::from(parent),
        history,
        state,
        host,
        rules,
        observation,
    )
}

// Only header data is needed for this prefix. State-dependent finalization and
// leader lookup follow it, before execution accounting/history is loaded.
pub(crate) struct HeaderContext<'a> {
    block: &'a Block,
    previous: &'a Header,
    previous_key: &'a KeyHeader,
    header: Header,
    gas: Unsigned,
}
impl HeaderContext<'_> {
    pub(crate) fn needs_finalization(&self) -> bool {
        matches!(self.block, Block::Key(k) if k.end_of_epoch)
    }
}
pub(crate) fn prepare_context<'a, E, A, C, O>(
    block: &'a Block,
    previous: &'a Header,
    previous_key: &'a KeyHeader,
    profile: &chain::Profile<O>,
    rules: &Rules,
) -> Result<HeaderContext<'a>, Error<E, A, C>> {
    if rules.reward_delay < coinbase::FRAUD_REPORT_DELAY
        || profile.context.in_auth
        || !profile.context.on_chain
        || profile.context.reserved_gas != 0.into()
    {
        return Err(Error::Configuration);
    }
    if block.header().common().height == 0 {
        return Err(Error::Genesis);
    }
    validation::standalone(block, Some(previous), &profile.network, rules)?;
    validation::context(block, previous, previous_key)?;
    match block {
        Block::Key(k) => validation::key_target_count(k, previous_key)?,
        Block::Micro(m) if m.header.time <= ae_consensus::headers::timestamp(previous) => {
            return Err(Error::Micro(signing::MicroError::TimeTooLow));
        }
        Block::Micro(_) => {}
    }
    Ok(HeaderContext {
        block,
        previous,
        previous_key,
        header: block.header(),
        gas: profile.network.block_gas_limit(&rules.configured_gas_limit),
    })
}
pub(crate) fn context_frame<E, A: Clone, C: Clone>(
    headers: &HeaderContext<'_>,
    view: &chain::View<A, C>,
    history: Arc<ae_execution::chain_history::Snapshot>,
) -> Result<chain::View<A, C>, Error<E, A, C>> {
    let key = match headers.block {
        Block::Key(k) => k,
        Block::Micro(_) => headers.previous_key,
    };
    let hash = match headers.block {
        Block::Key(_) => headers.header.hash().map_err(Error::Encoding)?,
        Block::Micro(m) => Hash256(m.header.common.previous_key_hash),
    };
    make_frame(
        view,
        history,
        key,
        headers.header.common().height,
        ae_consensus::headers::timestamp(&headers.header),
        hash,
        &headers.gas,
    )
}
fn validate_parent<E, A, C, O, S>(
    view: &chain::View<A, C>,
    reader: &Reader<A, C, O, S>,
) -> Result<(), Error<E, A, C>> {
    if view.environment.consensus != Consensus::Pos
        || view.environment.network_id != reader.profile.network.network_id()
    {
        Err(Error::Configuration)
    } else {
        Ok(())
    }
}
pub(crate) struct ExecutionInput<'a, A, C> {
    pub view: &'a chain::View<A, C>,
    pub fees: &'a Unsigned,
    pub execution_history: Arc<ae_execution::chain_history::Snapshot>,
}
impl<'a, A, C> From<&Parent<'a, A, C>> for ExecutionInput<'a, A, C> {
    fn from(parent: &Parent<'a, A, C>) -> Self {
        Self {
            view: parent.view,
            fees: parent.fees,
            execution_history: parent.execution_history.clone(),
        }
    }
}
struct Context<'a, A, C, O, S> {
    headers: HeaderContext<'a>,
    reader: Reader<A, C, O, S>,
}
// The token owns the exact staged cache/host pair used by contextual validation.
// Execution receives accounting and trees separately, after admission finishes.
pub(crate) struct ValidatedContext<'a, A, C, O, S, H> {
    context: Context<'a, A, C, O, S>,
    state: hc::State,
    host: H,
}
#[allow(clippy::type_complexity)]
pub(crate) fn validate_context<
    'a,
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    headers: HeaderContext<'a>,
    finalize: Option<chain::View<A, C>>,
    reader: &Reader<A, C, O, S>,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
) -> Result<
    ValidatedContext<'a, A, C, O, chain::source::Pinned<S::Snapshot>, H>,
    Error<H::Error, A, C>,
> {
    let mut next = state.clone();
    let mut staged = host.clone();
    let run = || -> Result<_, Error<H::Error, A, C>> {
        let reader = reader.pin().map_err(Error::Chain)?;
        match headers.block {
            Block::Key(k) if k.end_of_epoch => {
                let frame = finalize.ok_or(Error::Configuration)?;
                validate_parent(&frame, &reader)?;
                validation::finalization(k, &reader, frame)?;
            }
            Block::Key(_) => {}
            Block::Micro(m) => signing::validate_micro(
                &mut next,
                &reader,
                &m.header,
                ae_consensus::headers::timestamp(headers.previous),
                &mut staged,
                rules.consensus.cache_limits,
            )
            .map_err(Error::Micro)?,
        }
        Ok(Context { headers, reader })
    };
    match run() {
        Ok(context) => Ok(ValidatedContext {
            context,
            state: next,
            host: staged,
        }),
        Err(error) => {
            if !error.is_operational::<H>() {
                *state = next;
                *host = staged;
            }
            Err(error)
        }
    }
}
// Consume the context and its owned pair after the captured admission read.
// Operational errors discard the complete prefix/suffix; native errors retain
// the same staged cache/host prefix as the original execute_observed path.
pub(crate) fn execute_validated<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    checked: ValidatedContext<'_, A, C, O, S, H>,
    input: ExecutionInput<'_, A, C>,
    history: &rewards::History,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    let ValidatedContext {
        context,
        state: mut next,
        host: mut staged,
    } = checked;
    let result = execute_context(
        context,
        input,
        history,
        &mut next,
        &mut staged,
        rules,
        observation,
    );
    if !result.as_ref().is_err_and(|e| e.is_operational::<H>()) {
        *state = next;
        *host = staged;
    }
    result
}
fn execute_context<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    checked: Context<'_, A, C, O, S>,
    input: ExecutionInput<'_, A, C>,
    history: &rewards::History,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    let Context { headers, reader } = checked;
    validate_parent(input.view, &reader)?;
    let current = context_frame(&headers, input.view, input.execution_history.clone())?;
    let HeaderContext {
        block,
        previous,
        previous_key,
        header: h,
        gas,
    } = headers;
    let parent = Parent {
        header: previous,
        key: previous_key,
        view: input.view,
        fees: input.fees,
        execution_history: input.execution_history,
    };
    state_suffix(
        block,
        &parent,
        history,
        &reader,
        state,
        host,
        rules,
        current,
        gas,
        h,
        observation,
    )
}

// Stored-block maintenance shares only the historical state suffix. It cannot
// manufacture an admission token, update the live consensus cache or emit host
// effects. The repository owner supplies an immutable captured host and checks
// canonical membership before entering this path.
pub(crate) fn repair_state<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    block: &Block,
    parent: &Parent<'_, A, C>,
    history: &rewards::History,
    reader: &Reader<A, C, O, S>,
    host: &H,
    rules: &Rules,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    if rules.reward_delay < coinbase::FRAUD_REPORT_DELAY
        || reader.profile.context.in_auth
        || !reader.profile.context.on_chain
        || reader.profile.context.reserved_gas != 0.into()
    {
        return Err(Error::Configuration);
    }
    let header = block.header();
    let gas = reader
        .profile
        .network
        .block_gas_limit(&rules.configured_gas_limit);
    let (key, hash) = match block {
        Block::Key(key) => (key, header.hash().map_err(Error::Encoding)?),
        Block::Micro(micro) => (parent.key, Hash256(micro.header.common.previous_key_hash)),
    };
    let current = frame(
        parent,
        key,
        header.common().height,
        ae_consensus::headers::timestamp(&header),
        hash,
        &gas,
    )?;
    let reader = reader.pin().map_err(Error::Chain)?;
    state_suffix(
        block,
        parent,
        history,
        &reader,
        &mut hc::State::default(),
        &mut host.clone(),
        rules,
        current,
        gas,
        header,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn state_suffix<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    block: &Block,
    parent: &Parent<'_, A, C>,
    history: &rewards::History,
    reader: &Reader<A, C, O, S>,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
    mut current: chain::View<A, C>,
    gas: Unsigned,
    header: Header,
    observation: Option<&crate::instrumentation::Insertion>,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    validate_parent(parent.view, reader)?;
    if parent.view.trees.roots().hash().0 != parent.header.common().state_hash {
        return Err(Error::ParentState);
    }
    let out = match block {
        Block::Key(k) => key_state(k, parent, history, reader, state, host, rules, current)?,
        Block::Micro(m) => {
            let incoming = if matches!(parent.header, Header::Key(_)) {
                0.into()
            } else {
                parent.fees.clone()
            };
            let transformed = state
                .pre_transform(
                    reader,
                    parent.view,
                    &parent.view.trees,
                    host,
                    hc::Kind::Micro,
                    header.common().height,
                    &rules.consensus,
                )
                .map_err(Error::Consensus)?;
            current.trees = Arc::new(transformed.trees);
            let mut trees = current.trees.as_ref().clone();
            let applied = reader
                .with_execution(&current, |cfg| {
                    let mut observed = crate::instrumentation::Micro::new(observation);
                    let result = batch::apply_micro_observed(
                        &m.transactions,
                        &mut trees,
                        &current.context,
                        cfg,
                        rewards::number(&gas),
                        rewards::number(&incoming),
                        |result| observed.completed(result),
                    );
                    observed.finish(result)
                })
                .map_err(Error::Transactions)?;
            Outcome {
                trees,
                fees: rewards::unsigned(applied.fees),
                score: validation::score(block),
                transactions: applied.transactions.events,
                consensus: transformed.events,
                wait_ms: transformed.wait_ms,
            }
        }
    };
    validation::root(&out.trees, &header)?;
    Ok(out)
}

// Shared key-state calculation. Header admission, target/seal checks and root
// verification remain the responsibility of the normal incoming-block path.
#[allow(clippy::too_many_arguments)]
pub(super) fn key_state<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
    H: hc::Host,
>(
    header: &KeyHeader,
    parent: &Parent<'_, A, C>,
    history: &rewards::History,
    reader: &Reader<A, C, O, S>,
    state: &mut hc::State,
    host: &mut H,
    rules: &Rules,
    mut current: chain::View<A, C>,
) -> Result<Outcome<A, C>, Error<H::Error, A, C>> {
    let input = input_trees_in_environment(reader, parent, header, rules, &current)
        .map_err(Error::Transform)?;
    let transformed = state
        .pre_transform(
            reader,
            parent.view,
            &input.trees,
            host,
            hc::Kind::Key,
            header.common.height,
            &rules.consensus,
        )
        .map_err(Error::Consensus)?;
    current.trees = Arc::new(transformed.trees);
    validation::leader(header, state)?;
    grant(reader, &mut current, header, history, rules)?;
    Ok(Outcome {
        trees: current.trees.as_ref().clone(),
        fees: input.fees,
        score: u64::from(header.target).into(),
        transactions: vec![],
        consensus: transformed.events,
        wait_ms: transformed.wait_ms,
    })
}

pub(crate) fn input_trees<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
>(
    reader: &Reader<A, C, O, S>,
    parent: &Parent<'_, A, C>,
    k: &KeyHeader,
    rules: &Rules,
) -> Result<key::Transformed<A, C>, key::Error<A, C>> {
    let gas = reader
        .profile
        .network
        .block_gas_limit(&rules.configured_gas_limit);
    // pre_transform installs its incoming block environment for migrations;
    // expiry and gas fees use the exact predecessor trees in both paths.
    let hash = Header::Key(k.clone())
        .hash()
        .map_err(key::Error::Encoding)?;
    let current =
        frame::<(), _, _>(parent, k, k.common.height, k.time, hash, &gas).map_err(|e| match e {
            Error::Protocol(p) => key::Error::Header(p.into()),
            _ => unreachable!("frame protocol"),
        })?;
    input_trees_in_environment(reader, parent, k, rules, &current)
}
fn input_trees_in_environment<
    A: NodeWriter + Clone,
    C: NodeWriter + Clone,
    O: MapOrder,
    S: chain::Source<A, C>,
>(
    reader: &Reader<A, C, O, S>,
    parent: &Parent<'_, A, C>,
    k: &KeyHeader,
    rules: &Rules,
    current: &chain::View<A, C>,
) -> Result<key::Transformed<A, C>, key::Error<A, C>> {
    let incoming = if matches!(parent.header, Header::Key(_)) {
        0.into()
    } else {
        parent.fees.clone()
    };
    let p = execution::Parent {
        headers: ae_consensus::headers::Context {
            previous: parent.header,
            previous_key: parent.key,
            recent_keys: &[],
        },
        previous_generation: execution::PreviousGeneration::Missing,
        fees: rewards::number(&incoming),
        reported_fraud: false,
    };
    let gas = reader
        .profile
        .network
        .block_gas_limit(&rules.configured_gas_limit);
    reader.with_execution(current, |cfg| {
        key::pre_transform_in_environment(
            &parent.view.trees,
            k,
            &p,
            cfg,
            key::TransformRules {
                gas: &gas,
                custom_forks: &rules.custom_forks,
                preset_forks: &rules.preset_forks,
                fork_limits: rules.fork_limits,
                max_calls: rules.max_calls,
            },
        )
    })
}
