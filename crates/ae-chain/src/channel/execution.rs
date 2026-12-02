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
                    state
                        .set_signed(
                            request.signed.clone(),
                            request.updates,
                            false,
                            &state::Execution {
                                onchain: &selected.trees,
                                context: &context,
                                reserve: request.reserve,
                                config,
                            },
                        )
                        .map_err(failure)?;
                    let bytes = state.serialize(self.limits.state).map_err(failure)?;
                    let state = State::deserialize(&bytes, transport, self.limits.transaction)
                        .map_err(failure)?;
                    if control.as_ref().is_some_and(|c| c.check().is_err()) {
                        return Err(Error::Operational);
                    }
                    Ok(Applied {
                        state,
                        block,
                        height: context.height,
                        protocol: context.protocol,
                    })
                },
            )
        })
    }
}
