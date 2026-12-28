pub mod resources;
use super::invocation::Invocation;
use super::{Completion, Error, Event, big, unsigned};
use crate::{
    Context, Origin,
    fate_chain::{
        self,
        remote::{State as Host, Store},
    },
};
use ae_codec::{rlp, sophia::SophiaCode};
use ae_state::{
    Trees,
    calls::{Call, LogEntry, ReturnType},
    contracts::{Code, Contract},
};
use ae_trie::{NodeWriter, OwnedReadView};
use ae_vm_fate::{
    Limits, abi, encoding,
    machine::{
        self, Executor,
        program::remote::{self, invocation},
    },
    maps::{MapOrder, listing::Overrides},
    types::Version,
    value::{ObjectPayload, Value},
};
use resources::{ResourceUsage, Stage, Window, operation_limits};
use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

pub struct Config<'a, O> {
    pub control: Option<ae_types::work::Control>,
    pub context: &'a machine::Context,
    pub order: &'a O,
    pub overrides: &'a Overrides,
    pub environment: &'a remote::context::Environment,
    pub history: Arc<fate_chain::history::Snapshot>,
    pub auth_tx: Option<Arc<ae_tx::WireTransaction>>,
    pub metering_floor: Option<u32>,
    pub diagnostic_profile: ae_vm_fate::diagnostic::Profile,
}
impl<O> Config<'_, O> {
    pub fn with_control(&self, control: Option<&ae_types::work::Control>) -> Config<'_, O> {
        Config {
            control: ae_types::work::Control::combine(self.control.as_ref(), control),
            context: self.context,
            order: self.order,
            overrides: self.overrides,
            environment: self.environment,
            history: self.history.clone(),
            auth_tx: self.auth_tx.clone(),
            metering_floor: self.metering_floor,
            diagnostic_profile: self.diagnostic_profile,
        }
    }
    pub(super) fn check(&self) -> Result<(), Error> {
        if let Some(control) = &self.control {
            control.check().map_err(|_| Error::Interrupted)?;
        }
        Ok(())
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) fn execute<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    calldata: &[u8],
    contract: &Contract,
    call: Call,
    allow_init: bool,
    trees: Trees<A, C>,
    context: &Context,
    config: &Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
) -> Result<Completion<A, C>, Error> {
    execute_with_store_key(
        tx,
        calldata,
        contract,
        call,
        allow_init,
        trees,
        context,
        config,
        limits,
        maximum_steps,
        None,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_observed<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    calldata: &[u8],
    contract: &Contract,
    call: Call,
    allow_init: bool,
    trees: Trees<A, C>,
    context: &Context,
    config: &Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    observation: Option<&mut ResourceUsage>,
) -> Result<Completion<A, C>, Error> {
    if observation.is_none() {
        return execute(
            tx,
            calldata,
            contract,
            call,
            allow_init,
            trees,
            context,
            config,
            limits,
            maximum_steps,
        );
    }
    execute_with_views_inner(
        tx,
        calldata,
        contract,
        call,
        allow_init,
        trees,
        context,
        config,
        limits,
        maximum_steps,
        None,
        None,
        observation,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_with_store_key<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    calldata: &[u8],
    contract: &Contract,
    call: Call,
    allow_init: bool,
    trees: Trees<A, C>,
    context: &Context,
    config: &Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    store_key: Option<[u8; 32]>,
) -> Result<Completion<A, C>, Error> {
    execute_with_views(
        tx,
        calldata,
        contract,
        call,
        allow_init,
        trees,
        context,
        config,
        limits,
        maximum_steps,
        store_key,
        None,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_with_views<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    calldata: &[u8],
    contract: &Contract,
    call: Call,
    allow_init: bool,
    trees: Trees<A, C>,
    context: &Context,
    config: &Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    store_key: Option<[u8; 32]>,
    onchain: Option<&Trees<A, C>>,
) -> Result<Completion<A, C>, Error> {
    execute_with_views_inner(
        tx,
        calldata,
        contract,
        call,
        allow_init,
        trees,
        context,
        config,
        limits,
        maximum_steps,
        store_key,
        onchain,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_with_views_inner<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    tx: Invocation<'_>,
    calldata: &[u8],
    contract: &Contract,
    mut call: Call,
    allow_init: bool,
    trees: Trees<A, C>,
    context: &Context,
    config: &Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    store_key: Option<[u8; 32]>,
    onchain: Option<&Trees<A, C>>,
    mut observation: Option<&mut ResourceUsage>,
) -> Result<Completion<A, C>, Error> {
    let sanitized = onchain.is_none() && sanitize(context, allow_init);
    let vm = match contract.version.vm {
        5 => Version::One,
        7 => Version::Two,
        8 => Version::Three,
        n => return Err(Error::UnsupportedVm(n)),
    };
    let wrapped = match &contract.code {
        Code::Inline(bytes) => Cow::Borrowed(bytes.as_slice()),
        Code::Reference(id) => {
            if id.tag != ae_types::IdTag::Contract {
                return Err(Error::Exception(machine::Exception::Native(
                    "function_clause",
                )));
            }
            let reference = trees
                .contracts
                .record(id.value)?
                .ok_or(Error::Rejected("contract_does_not_exist"))?;
            let Code::Inline(bytes) = reference.code else {
                return Err(Error::Exception(machine::Exception::Native("badmatch")));
            };
            Cow::Owned(bytes)
        }
    };
    let code = decode_code(&wrapped, limits)?;
    match abi::decode_vm_calldata(calldata, operation_limits(limits)) {
        Ok(_) => {}
        Err(ae_vm_fate::Error::ResourceLimit) => return Err(Error::ResourceLimit),
        Err(_) => {
            call.return_type = ReturnType::Error;
            call.gas_used = tx.gas().clone();
            call.return_value = if sanitized {
                vec![]
            } else {
                b"bad_call_data".to_vec()
            };
            return Ok(Completion {
                call,
                trees,
                events: vec![],
            });
        }
    }
    if contract.version.abi != 3 {
        return Err(Error::Exception(machine::Exception::Native("illegal_abi")));
    }
    let mut environment = config.environment.clone();
    environment.origin = tx.call_origin();
    environment.gas_price = big(tx.gas_price());
    environment.fee = big(tx.fee());
    if context.ga_transaction.is_some() {
        environment.auth_tx_hash = context.ga_transaction_hash.map(|h| h.0.to_vec());
    }
    let host = Host {
        name_claim_bid_timeout: context.name_claim_bid_timeout.clone(),
        contract_cache: Default::default(),
        auth_tx: context
            .ga_transaction
            .clone()
            .or_else(|| config.auth_tx.clone()),
        accounts: trees.accounts.clone(),
        contracts: trees.contracts.clone(),
        height: context.height,
        authentication: fate_chain::remote::Authentication {
            dry_run: context.dry_run,
            payer: context.payer,
            ga_authenticated: context.ga_authenticated.clone(),
            ga_nonces: context.ga_nonces.clone(),
        },
        events: vec![],
        names: trees.names.clone(),
        name_cache: Default::default(),
        oracles: trees.oracles.clone(),
        oracle_reads: Default::default(),
        name_base: None,
        oracle_base: None,
        onchain: onchain.map(|t| {
            Box::new(fate_chain::remote::View {
                accounts: t.accounts.clone(),
                contracts: t.contracts.clone(),
                names: t.names.clone(),
                name_cache: Default::default(),
                oracles: t.oracles.clone(),
                oracle_reads: Default::default(),
            })
        }),
        environment,
        history: config.history.clone(),
    };
    let (store, limits) = if allow_init {
        // Init uses its supplied fresh store, even if an existing contract's
        // persisted subtree has entries left by a prior incarnation.
        let metadata = encoding::encode(&Value::Map(BTreeMap::new()), limits)
            .map_err(|e| Error::Vm(machine::Error::Data(e)))?;
        let mut remaining = limits;
        remaining.max_bytes = remaining
            .max_bytes
            .checked_sub(metadata.len())
            .ok_or(Error::ResourceLimit)?;
        remaining.max_nodes = remaining
            .max_nodes
            .checked_sub(1)
            .ok_or(Error::ResourceLimit)?;
        let mut store = ae_state::contracts::store::Store::new(ae_trie::Trie::new(
            OwnedReadView::new(host.contracts.tree().store().clone()),
        ));
        store.put(vec![0, 0], metadata);
        (Store(crate::fate_store::Backend(store)), remaining)
    } else if let Some(key) = store_key {
        let mut remaining = limits;
        remaining.max_bytes = remaining
            .max_bytes
            .checked_sub(32)
            .ok_or(Error::ResourceLimit)?;
        remaining.max_nodes = remaining
            .max_nodes
            .checked_sub(1)
            .ok_or(Error::ResourceLimit)?;
        let tree = host
            .contracts
            .tree()
            .owned_read_only_subtree(&ae_trie::Nibbles::from_bytes(
                &ae_state::contracts::store_id(key),
            ))
            .map_err(ae_state::contracts::Error::from)?;
        (
            Store(crate::fate_store::Backend(
                ae_state::contracts::store::Store::new(tree),
            )),
            remaining,
        )
    } else {
        let source = Window::new(limits);
        let (store, left) = host.contract_store_source(contract.public_key, source.limit)?;
        (store, source.carry(left)?)
    };
    let spec = invocation::Spec {
        contract: contract.public_key,
        bytecode: &code.byte_code,
        calldata,
        vm_version: vm,
        gas: Value::Integer(big(tx.gas())),
        value: Value::Integer(if allow_init {
            0.into()
        } else {
            big(tx.amount())
        }),
        store,
        allow_init,
    };
    let env = invocation::Environment {
        protocol: context.protocol as u32,
        caller: Some(ObjectPayload::Bytes(tx.actor().value.to_vec())),
        metering_floor: config.metering_floor,
        debug: false,
    };
    if let Some(usage) = observation.as_deref_mut() {
        usage.record(Stage::RunStart, limits);
    }
    let terminal = run(
        &spec,
        &env,
        Arc::new(host),
        config,
        limits,
        maximum_steps,
        observation.as_deref_mut(),
    )?;
    if let Some(usage) = observation.as_deref_mut() {
        usage.outcome(Stage::VmTerminal, &terminal);
    }
    let (state, return_type, output, mut remaining) = match terminal {
        remote::Outcome::Returned {
            state,
            remaining_limits,
        } => {
            let output = encoding::encode(
                &state.program.machine.accumulator.top,
                operation_limits(remaining_limits),
            )
            .map_err(|e| Error::Vm(machine::Error::Data(e)))?;
            (state, ReturnType::Ok, output, remaining_limits)
        }
        remote::Outcome::Abort {
            state,
            reason,
            remaining_limits,
        } => {
            let (output, remaining_limits) = if sanitized {
                (vec![], remaining_limits)
            } else {
                let diagnostic = Window::new(remaining_limits);
                let (output, left) = ae_vm_fate::diagnostic::reason(
                    &reason,
                    config.order,
                    config.diagnostic_profile,
                    diagnostic.limit,
                )
                .map_err(|e| Error::Vm(machine::Error::Data(e)))?
                .ok_or(Error::UnformattedDiagnostic(reason))?;
                (output, diagnostic.carry(left)?)
            };
            (state, ReturnType::Error, output, remaining_limits)
        }
        remote::Outcome::Revert {
            state,
            value,
            remaining_limits,
        } => {
            let output =
                encoding::encode(&Value::String(value), operation_limits(remaining_limits))
                    .map_err(|e| Error::Vm(machine::Error::Data(e)))?;
            (state, ReturnType::Revert, output, remaining_limits)
        }
        remote::Outcome::Exception(e) => return Err(Error::Exception(e)),
        remote::Outcome::Break { .. } => return Err(Error::Suspended),
        remote::Outcome::Continue { .. } => unreachable!("run returns a terminal outcome"),
    };
    remaining.max_bytes = remaining
        .max_bytes
        .checked_sub(output.len())
        .ok_or(Error::ResourceLimit)?;
    if let Some(usage) = observation.as_deref_mut() {
        usage.record(Stage::ReturnEncoded, remaining);
    }
    call.gas_used = unsigned(big(tx.gas()) - &state.program.machine.meter.gas)?;
    if &call.gas_used > tx.gas() {
        return Err(Error::InvalidVmGas);
    }
    call.return_type = return_type;
    call.return_value = output;
    if return_type == ReturnType::Ok {
        for log in &state.session.logs {
            let topics = log
                .topics
                .iter()
                .map(|p| match p {
                    ObjectPayload::Bytes(bytes) => Ok(bytes.clone()),
                    _ => Err(Error::UnsupportedLogPayload),
                })
                .collect::<Result<Vec<_>, _>>()?;
            call.log.push(LogEntry {
                address: log.contract.to_vec(),
                topics,
                data: log.payload.clone(),
            });
        }
        let projection = Window::new(remaining);
        let (trees, left) =
            state
                .session
                .host
                .final_trees(&trees.calls, &trees.channels, projection.limit)?;
        let remaining = projection.carry(left)?;
        if let Some(usage) = observation {
            usage.record(Stage::TreesProjected, remaining);
        }
        Ok(Completion {
            call,
            trees,
            events: Arc::unwrap_or_clone(state.session.host)
                .events
                .into_iter()
                .map(Event::Internal)
                .collect(),
        })
    } else {
        Ok(Completion {
            call,
            trees,
            events: vec![],
        })
    }
}
fn sanitize(context: &Context, allow_init: bool) -> bool {
    (allow_init || context.origin != Origin::Contract)
        && context.protocol > ae_protocol::Protocol::Fortuna
        && !context.dry_run
}

// Operational context only. It is never encoded in a call receipt or state tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceFailure {
    pub allowance_at_run_start: machine::resources::Allowance,
    pub maximum_advances: usize,
    pub attempted_advances: usize,
    pub checkpoint: machine::resources::Checkpoint,
    // Excludes work inside the failing operation; None means unavailable.
    pub charged_before_checkpoint: Option<(usize, usize)>,
}
fn resource_error(
    error: Error,
    initial: Limits,
    maximum_advances: usize,
    attempted_advances: usize,
    window: Window,
    checkpoint: machine::resources::Checkpoint,
) -> Error {
    if matches!(
        &error,
        Error::ResourceLimit
            | Error::Vm(machine::Error::Data(ae_vm_fate::Error::ResourceLimit))
            | Error::Host(remote::HostFailure::ResourceLimit)
    ) {
        let initial = initial.into();
        Error::FateResourceLimit(Box::new(ResourceFailure {
            allowance_at_run_start: initial,
            maximum_advances,
            attempted_advances,
            charged_before_checkpoint: window.charged_before(initial, checkpoint),
            checkpoint,
        }))
    } else {
        error
    }
}

type VmStore<C> = Store<OwnedReadView<C>>;
#[allow(clippy::too_many_arguments)]
fn run<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    spec: &invocation::Spec<'_, VmStore<C>>,
    env: &invocation::Environment,
    host: Arc<Host<A, C>>,
    config: &Config<'_, O>,
    limits: Limits,
    maximum_steps: usize,
    mut observation: Option<&mut ResourceUsage>,
) -> Result<remote::Outcome<VmStore<C>, Arc<Host<A, C>>>, Error> {
    config.check()?;
    let mut machine_context = config.context.clone();
    if host.onchain.is_some() {
        machine_context.on_chain = false;
    }
    let mut sources = BTreeMap::new();
    let initial_limits = limits;
    let setup = Window::new(limits);
    let mut checkpoint = machine::resources::Checkpoint::new(spec.contract, setup.limit);
    let out = (Executor {
        context: &machine_context,
        order: config.order,
        overrides: config.overrides,
        contracts: &sources,
    })
    .setup_invocation(spec, env, &host, setup.limit)
    .map_err(|error| {
        resource_error(
            error.into(),
            initial_limits,
            maximum_steps,
            0,
            setup,
            checkpoint,
        )
    })?;
    drop(host);
    let out = setup.outcome(out)?;
    if let Some(usage) = observation.as_deref_mut() {
        usage.outcome(Stage::SetupComplete, &out);
    }
    config.check()?;
    let remote::Outcome::Continue {
        state,
        remaining_limits: limits,
    } = out
    else {
        return Ok(out);
    };
    let cursor = Window::new(limits);
    checkpoint.phase(machine::resources::Phase::Cursor, cursor.limit);
    let (mut state, left) =
        remote::OwnedState::from_state(state, cursor.limit).map_err(|error| {
            resource_error(
                Error::Vm(machine::Error::Data(error)),
                initial_limits,
                maximum_steps,
                0,
                cursor,
                checkpoint,
            )
        })?;
    let mut limits = cursor.carry(left)?;
    for attempt in 0..maximum_steps {
        config.check()?;
        if let Some(usage) = observation.as_deref_mut() {
            usage.attempted_advances = attempt + 1;
        }
        let step = Window::new(limits);
        match (Executor {
            context: &machine_context,
            order: config.order,
            overrides: config.overrides,
            contracts: &sources,
        })
        .advance_owned_remote_program(&state, step.limit, &mut checkpoint)
        {
            Err(machine::Error::NeedContract(key)) => {
                if sources.contains_key(&key) {
                    return Err(Error::Vm(machine::Error::NeedContract(key)));
                }
                checkpoint.phase(machine::resources::Phase::HostStore, step.limit);
                let (store, remaining) = state
                    .host()
                    .contract_store_source(key, step.limit)
                    .map_err(|error| {
                        resource_error(
                            error.into(),
                            initial_limits,
                            maximum_steps,
                            attempt + 1,
                            step,
                            checkpoint,
                        )
                    })?;
                config.check()?;
                sources.insert(key, store);
                limits = step.carry(remaining)?;
            }
            Err(e) => {
                return Err(resource_error(
                    e.into(),
                    initial_limits,
                    maximum_steps,
                    attempt + 1,
                    step,
                    checkpoint,
                ));
            }
            Ok(remote::OwnedOutcome::Continue {
                state: next,
                remaining_limits,
            }) => {
                state = next;
                limits = step.carry(remaining_limits)?;
                // A protected rollback/redeployment may reuse an address.
                // The next instruction must load from its current host state.
                sources.clear();
            }
            Ok(remote::OwnedOutcome::Terminal(remote::Outcome::Returned {
                state,
                remaining_limits,
            })) => {
                config.check()?;
                let remaining_limits = step.carry(remaining_limits)?;
                checkpoint = machine::resources::Checkpoint::at_cursor(
                    state.session.current_contract,
                    &state.program.cursor,
                    remaining_limits,
                );

                if let Some(usage) = observation.as_deref_mut() {
                    usage.record(Stage::BeforeFinalize, remaining_limits);
                }
                let finalize = Window::new(remaining_limits);
                checkpoint.phase(machine::resources::Phase::Finalize, finalize.limit);
                let result = (Executor {
                    context: &machine_context,
                    order: config.order,
                    overrides: config.overrides,
                    contracts: &sources,
                })
                .finalize_remote_program(&state, finalize.limit)
                .map_err(|error| {
                    resource_error(
                        error.into(),
                        initial_limits,
                        maximum_steps,
                        attempt + 1,
                        finalize,
                        checkpoint,
                    )
                })?;
                config.check()?;
                return finalize.outcome(result);
            }
            Ok(remote::OwnedOutcome::Terminal(other)) => {
                config.check()?;
                return step.outcome(other);
            }
        }
    }
    let next = Window::new(limits);
    checkpoint = state.checkpoint(next.limit);
    checkpoint.phase(machine::resources::Phase::AdvanceLimit, next.limit);
    Err(resource_error(
        Error::ResourceLimit,
        initial_limits,
        maximum_steps,
        maximum_steps,
        next,
        checkpoint,
    ))
}

pub(crate) fn decode_code(wrapped: &[u8], limits: Limits) -> Result<SophiaCode, Error> {
    let limits = operation_limits(limits);
    SophiaCode::decode_with_limits(
        wrapped,
        rlp::DecodeLimits {
            max_input_bytes: limits.max_bytes,
            max_items: limits.max_nodes,
            max_depth: limits.max_depth,
        },
    )
    .map_err(|e| match e {
        ae_codec::object::ObjectError::Rlp(rlp::DecodeError::ResourceLimit) => Error::ResourceLimit,
        ae_codec::object::ObjectError::ExpectedList => {
            let rlp::Rlp::Bytes(bytes) = rlp::decode_with_limits(
                wrapped,
                rlp::DecodeLimits {
                    max_input_bytes: limits.max_bytes,
                    max_items: limits.max_nodes,
                    max_depth: limits.max_depth,
                },
            )
            .expect("same bounded decoder") else {
                unreachable!()
            };
            use ae_vm_fate::native::{Class, Exception, Term};
            Error::NativeException(Box::new(Exception {
                class: Class::Error,
                reason: Term::tagged("badmatch", vec![Term::Binary(bytes.to_vec())]),
            }))
        }
        e => Error::State(ae_state::contracts::Error::Object(e)),
    })
}
