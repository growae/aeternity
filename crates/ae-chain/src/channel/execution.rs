// aesc_fsm:load_pinned_env and aesc_offchain_state:set_signed_tx, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::environment;
use crate::{
    dry_run,
    repository::{self as repo, Read, View, execution, point},
};
use ae_execution::{
    channels::state::{self, Signed, State},
    transactions::{self, owned::Owned},
};
use ae_hyperchain::chain::LookupError;
use ae_protocol::Protocol;
use ae_state::transport;
use ae_trie::Overlay;
use ae_tx::{TransactionLimits, channels::Update};
use ae_types::{Hash256, Unsigned, work::Control};
use ae_vm_fate::maps::MapOrder;

pub use super::environment::Limits as EnvironmentLimits;
mod contract;
pub use contract::Contract;
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub environment: EnvironmentLimits,
    pub state: transport::Limits,
    pub transaction: TransactionLimits,
}
impl Default for Limits {
    fn default() -> Self {
        let state = transport::Limits {
            max_input_bytes: 1 << 20,
            max_items: 8192,
            max_depth: 64,
            max_entries: 8192,
            max_key_bytes: 256,
            max_work_bytes: 8 << 20,
        };
        let mut transaction = TransactionLimits::default();
        transaction.rlp.max_input_bytes = 1 << 20;
        transaction.rlp.max_items = 8192;
        transaction.rlp.max_depth = 64;
        transaction.max_layers = 64;
        transaction.max_total_bytes = 16 << 20;
        Self {
            environment: Default::default(),
            state,
            transaction,
        }
    }
}
#[derive(Debug)]
pub enum Error {
    Repository(repo::Error),
    Selection(dry_run::Error<LookupError>),
    State(Box<state::Error>),
    Rejected(Option<transactions::reasons::Reason>),
    NativeException,
    Operational,
}
fn failure<A, C>(error: state::Error<A, C>) -> Error {
    use state::Error as E;
    let local = match error {
        E::Rejected(s) => E::Rejected(s),
        E::Native(s) => E::Native(s),
        E::Account(e) => E::Account(e),
        E::Call(e) => E::Call(e),
        E::Transaction(e) => E::Transaction(e),
        E::Transport(e) => E::Transport(e),
        E::Rlp(e) => E::Rlp(e),
        E::Execution(error) => {
            // aesc_fsm:process_update_error unwraps off_chain_update_error;
            // plain native error atoms are returned to the client unchanged.
            let caught = match error.as_ref() {
                transactions::Error::Channel(e) => match e.as_ref() {
                    ae_execution::channels::Error::Native(
                        ae_execution::channels::NativeFailure::OffchainUpdate(reason),
                    ) => Some(*reason),
                    _ => None,
                },
                transactions::Error::Contract(e) => match e.as_ref() {
                    ae_execution::contracts::Error::NativeException(e) => match &e.reason {
                        ae_vm_fate::native::Term::Atom(reason) => Some(*reason),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            };
            if let Some(tag) = caught {
                return Error::Rejected(Some(transactions::reasons::Reason { tag, tuple: false }));
            }
            let reason = transactions::reasons::transaction(&error);
            let failure = transactions::batch::Failure::Transaction(error);
            return if failure.is_operational() {
                Error::Operational
            } else if failure.is_native() {
                Error::NativeException
            } else {
                Error::Rejected(reason)
            };
        }
    };
    Error::State(Box::new(local))
}
pub struct Transition<'a> {
    // Authentication and update validation belong to the enclosing FSM before
    // this native ledger setter. Applying a state is not authorization.
    pub state: &'a State,
    pub signed: &'a Signed,
    pub updates: &'a [Update],
    pub block_hash: Hash256,
    pub reserve: &'a Unsigned,
}
#[derive(Debug)]
pub struct Applied {
    pub state: State,
    pub block: Hash256,
    pub height: u64,
    pub protocol: Protocol,
}
#[derive(Clone, Copy)]
pub enum Action<'a> {
    Apply(&'a Signed),
    Contract {
        request: &'a Contract,
        actor: ae_types::AccountPublicKey,
        channel: [u8; 32],
        dry_run: bool,
    },
    Prepare {
        channel: [u8; 32],
    },
    Check {
        signed: &'a Signed,
        channel: [u8; 32],
    },
}
pub struct Request<'a> {
    pub state: &'a State,
    pub updates: &'a [Update],
    pub block_hash: Hash256,
    pub reserve: &'a Unsigned,
    pub action: Action<'a>,
}
#[derive(Debug)]
pub enum Outcome {
    Applied(Box<State>),
    Prepared {
        signed: Box<Signed>,
        calls: Vec<Option<ae_state::calls::Call>>,
    },
    ContractPrepared {
        signed: Box<Signed>,
        calls: Vec<Option<ae_state::calls::Call>>,
        updates: Vec<Update>,
    },
    DryRun(Box<ae_state::calls::Call>),
    Checked,
}
#[derive(Debug)]
pub struct Executed {
    pub outcome: Outcome,
    pub block: Hash256,
    pub height: u64,
    pub protocol: Protocol,
}
pub struct Runner<'a, O> {
    pub identity: &'a repo::Identity,
    pub execution: &'a Owned<O>,
    pub block_gas_limit: &'a Unsigned,
    pub limits: Limits,
    pub control: Option<&'a Control>,
}
impl<O: MapOrder> Runner<'_, O> {
    pub fn apply<S: Read>(
        &self,
        view: &View<S>,
        request: Transition<'_>,
    ) -> Result<Applied, Error> {
        let result = self.execute(
            view,
            Request {
                state: request.state,
                updates: request.updates,
                block_hash: request.block_hash,
                reserve: request.reserve,
                action: Action::Apply(request.signed),
            },
        )?;
        let Outcome::Applied(state) = result.outcome else {
            unreachable!("apply operation");
        };
        Ok(Applied {
            state: *state,
            block: result.block,
            height: result.height,
            protocol: result.protocol,
        })
    }
    pub fn execute<S: Read>(
        &self,
        view: &View<S>,
        request: Request<'_>,
    ) -> Result<Executed, Error> {
        if let Action::Contract {
            request: contract,
            dry_run,
            ..
        } = request.action
            && (contract
                .input_bytes()
                .is_none_or(|n| n > self.limits.transaction.rlp.max_input_bytes)
                || (dry_run && !matches!(contract, Contract::Call { .. })))
        {
            return Err(Error::Operational);
        }
        self.execution.with_config(|base| {
            let control = Control::combine(base.control, self.control);
            if control.as_ref().is_some_and(|c| c.check().is_err()) {
                return Err(Error::Operational);
            }
            let view =
                point::view(view, self.limits.environment.reads).map_err(Error::Repository)?;
            if self.execution.consensus() != self.identity.consensus {
                return Err(Error::Repository(repo::Error::Identity));
            }
            let block = if request.block_hash == Hash256::ZERO {
                view.status()
                    .tip
                    .ok_or(Error::Repository(repo::Error::Uninitialized))?
            } else {
                request.block_hash
            };
            let snapshot = execution::snapshot(
                view,
                self.identity,
                base.network,
                execution::Config {
                    overlays: self.limits.environment.overlays,
                    maximum_history_headers: self.limits.environment.history_headers,
                    configured_block_gas_limit: self.block_gas_limit.clone(),
                    aevm: base.aevm.cloned(),
                },
            )
            .map_err(Error::Repository)?;
            let selected = snapshot
                .dry_run_view(&dry_run::Selector::Hash(block))
                .map_err(Error::Selection)?;
            let mut context = selected.context.clone();
            context.origin = ae_execution::Origin::Contract;
            environment::configured(
                base,
                &selected,
                &self.limits.environment,
                control.as_ref(),
                |config| {
                    let transport = transport::Config {
                        limits: self.limits.state,
                        existing_name_status_atoms: config.channel_state_atoms,
                    };
                    // Only the channel's bounded local ledger is serialized. The
                    // on-chain trees remain overlays over the immutable repository.
                    let bytes = request
                        .state
                        .serialize(self.limits.state)
                        .map_err(failure)?;
                    let store = Overlay::new(
                        snapshot.repository().source().clone(),
                        self.limits.environment.overlays,
                    );
                    let mut state = State::deserialize_with(
                        &bytes,
                        store.clone(),
                        store,
                        transport,
                        self.limits.transaction,
                    )
                    .map_err(failure)?;
                    let execution = state::Execution {
                        onchain: &selected.trees,
                        context: &context,
                        reserve: request.reserve,
                        config,
                    };
                    let outcome = match request.action {
                        Action::Apply(signed) => {
                            state
                                .set_signed(signed.clone(), request.updates, false, &execution)
                                .map_err(failure)?;
                            let bytes = state.serialize(self.limits.state).map_err(failure)?;
                            Outcome::Applied(Box::new(
                                State::deserialize(&bytes, transport, self.limits.transaction)
                                    .map_err(failure)?,
                            ))
                        }
                        Action::Prepare { channel } => {
                            let (transaction, calls) = state
                                .make_update(request.updates, channel, context.protocol, &execution)
                                .map_err(failure)?;
                            bounded_calls(&calls, self.limits.state.max_input_bytes)?;
                            let signed = Signed::new(
                                ae_tx::Transaction::new(ae_tx::TransactionLeaf::Channel(Box::new(
                                    transaction,
                                ))),
                                vec![],
                            );
                            Outcome::Prepared {
                                signed: Box::new(signed),
                                calls,
                            }
                        }
                        Action::Contract {
                            request: contract,
                            actor,
                            channel,
                            dry_run,
                        } => {
                            if !request
                                .updates
                                .iter()
                                .all(|u| matches!(u, Update::Meta { .. }))
                            {
                                return Err(Error::Operational);
                            }
                            let mut updates = Vec::with_capacity(request.updates.len() + 1);
                            updates.push(contract.update(actor, &state, request.reserve)?);
                            updates.extend_from_slice(request.updates);
                            let (transaction, calls) = state
                                .make_update(&updates, channel, context.protocol, &execution)
                                .map_err(failure)?;
                            bounded_calls(&calls, self.limits.state.max_input_bytes)?;
                            let signed = Signed::new(
                                ae_tx::Transaction::new(ae_tx::TransactionLeaf::Channel(Box::new(
                                    transaction,
                                ))),
                                vec![],
                            );
                            if dry_run {
                                let Contract::Call { contract, .. } = contract else {
                                    return Err(Error::Operational);
                                };
                                // Original dry_run prepares, then applies the same update
                                // a second time with signatures disabled on a copied state.
                                state
                                    .set_signed(signed, &updates, false, &execution)
                                    .map_err(failure)?;
                                let (round, _) = state.latest_signed().map_err(failure)?;
                                let call = state
                                    .contract_call(*contract, actor, &round)
                                    .map_err(failure)?
                                    .ok_or(Error::NativeException)?;
                                bounded_calls(
                                    &[Some(call.clone())],
                                    self.limits.state.max_input_bytes,
                                )?;
                                Outcome::DryRun(Box::new(call))
                            } else {
                                Outcome::ContractPrepared {
                                    signed: Box::new(signed),
                                    calls,
                                    updates,
                                }
                            }
                        }
                        Action::Check { signed, channel } => {
                            state
                                .check_update(
                                    signed,
                                    request.updates,
                                    channel,
                                    context.protocol,
                                    &execution,
                                )
                                .map_err(failure)?;
                            Outcome::Checked
                        }
                    };
                    if control.as_ref().is_some_and(|c| c.check().is_err()) {
                        return Err(Error::Operational);
                    }
                    Ok(Executed {
                        outcome,
                        block,
                        height: context.height,
                        protocol: context.protocol,
                    })
                },
            )
        })
    }
}

fn bounded_calls(calls: &[Option<ae_state::calls::Call>], maximum: usize) -> Result<(), Error> {
    let mut retained = 0usize;
    for call in calls.iter().flatten() {
        let bytes = call
            .serialize()
            .map_err(|e| Error::State(Box::new(state::Error::Call(e))))?;
        retained = retained
            .checked_add(bytes.len())
            .filter(|n| *n <= maximum)
            .ok_or(Error::Operational)?;
    }
    Ok(())
}
