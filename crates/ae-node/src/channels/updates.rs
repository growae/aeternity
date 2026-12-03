// Pinned off-chain update execution on the owning node's bounded executor.
use super::{execution, watch};
use crate::runtime;
use ae_chain::{
    channel::{execution as chain, pin},
    repository::point,
};
use ae_channels::{funding::pin::Policy, signing};
use ae_execution::channels::state::{Signed, State};
use ae_tx::channels::Update;
use ae_types::{Hash256, Unsigned, work::Control};
pub use chain::{Contract, Executed, Outcome};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Timeout,
    Capacity,
    Genesis,
    Configuration,
    Pin(pin::Error),
    Validation(ae_channels::updates::Error),
    Execution(execution::Error),
}
#[derive(Clone)]
pub struct Input {
    pub state: Arc<State>,
    pub updates: Arc<[Update]>,
    pub channel: [u8; 32],
    pub reserve: Unsigned,
    pub block: Block,
}
#[derive(Clone)]
pub enum Block {
    // Explicit hashes (including the zero/current-top sentinel) are retained.
    Hash(Hash256),
    Policy(Policy),
}
pub enum Action {
    Prepare,
    Contract {
        request: Arc<Contract>,
        actor: ae_types::AccountPublicKey,
        dry_run: bool,
    },
    Check {
        signed: Arc<Signed>,
        bounds: pin::Bounds,
    },
    CheckAdjustment {
        kind: ae_channels::adjustment::Kind,
        signed: Arc<Signed>,
        bounds: pin::Bounds,
    },
    Apply(Arc<Signed>),
}
struct Cancel(Control);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
impl runtime::Handle {
    pub async fn execute_channel_update(
        &self,
        genesis: [u8; 32],
        input: Input,
        action: Action,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<Executed, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let base = execution::weight(limits).map_err(Error::Execution)?;
        if !execution::bounded_updates(
            &input.updates,
            &input.reserve,
            limits.transaction.rlp.max_input_bytes,
        ) {
            return Err(Error::Capacity);
        }
        let contract_bytes = if let Action::Contract {
            request, dry_run, ..
        } = &action
        {
            if (*dry_run && !matches!(request.as_ref(), Contract::Call { .. }))
                || input.updates.len() >= 1024
                || !input
                    .updates
                    .iter()
                    .all(|u| matches!(u, Update::Meta { .. }))
            {
                return Err(Error::Configuration);
            }
            request.input_bytes().ok_or(Error::Capacity)?
        } else {
            0
        };
        if contract_bytes > limits.transaction.rlp.max_input_bytes
            || !execution::bounded_updates(
                &input.updates,
                &input.reserve,
                limits
                    .transaction
                    .rlp
                    .max_input_bytes
                    .saturating_sub(contract_bytes),
            )
        {
            return Err(Error::Capacity);
        }
        let calls = input
            .updates
            .iter()
            .filter(|u| {
                matches!(
                    u,
                    Update::CreateContract { .. } | Update::CallContract { .. }
                )
            })
            .count()
            + usize::from(matches!(&action, Action::Contract { .. }));
        let weight = limits
            .environment
            .vm_bytes
            .checked_mul(calls)
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(base))
            .filter(|n| *n <= 128 << 20)
            .ok_or(Error::Capacity)?;
        if let Action::Check { signed, .. }
        | Action::CheckAdjustment { signed, .. }
        | Action::Apply(signed) = &action
        {
            signing::transaction_weight(signed).map_err(|_| Error::Capacity)?;
        }
        if let Action::Check { bounds, .. } | Action::CheckAdjustment { bounds, .. } = &action
            && (bounds.not_newer_than.as_bytes().len() > 4096
                || bounds.not_older_than.as_bytes().len() > 4096)
        {
            return Err(Error::Capacity);
        }
        let block = match input.block {
            Block::Policy(policy) => {
                Block::Policy(policy.normalize().map_err(|_| Error::Capacity)?)
            }
            other => other,
        };
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
        let execution = parent.information.channel_authentication.clone();
        if genesis != bound.identity.genesis.0 {
            return Err(Error::Genesis);
        }
        let importer = parent
            .importer()
            .ok_or_else(|| Error::Execution(execution::Error::Node(watch::Error::Unavailable)))?;
        let expected = Arc::downgrade(&importer);
        let node = |error| Error::Execution(execution::Error::Node(error));
        watch::live(&parent, &expected).map_err(node)?;
        let database = bound
            .database
            .upgrade()
            .ok_or_else(|| node(watch::Error::Unavailable))?;
        let work = timeout_at(deadline, importer.service_work_wait(weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let pending = work
            .submit(move || {
                control.check().map_err(|_| Error::Timeout)?;
                let raw = database
                    .view()
                    .map_err(|e| node(watch::Error::Storage(e)))?;
                let view = point::view(&raw, limits.environment.reads)
                    .map_err(|e| node(watch::Error::Repository(e)))?;
                let tip = view
                    .status()
                    .tip
                    .ok_or_else(|| node(watch::Error::Unavailable))?;
                let height = view
                    .require_header(tip)
                    .map_err(|e| node(watch::Error::Repository(e)))?
                    .common()
                    .height;
                let hash = match block {
                    Block::Hash(hash) => hash,
                    Block::Policy(policy) => {
                        let selected = policy
                            .height(&height.into())
                            .map_err(|_| Error::Capacity)?
                            .to_u64()
                            .map_err(|_| Error::Configuration)?;
                        view.canonical_key(selected)
                            .map_err(|e| node(watch::Error::Repository(e)))?
                            .ok_or(Error::Configuration)?
                    }
                };
                if let Action::Check { bounds, signed } = &action {
                    pin::check(&view, height, &hash.0, bounds).map_err(Error::Pin)?;
                    ae_channels::updates::incoming(signed, &input.state, input.channel)
                        .map_err(Error::Validation)?;
                }
                if let Action::CheckAdjustment {
                    kind,
                    bounds,
                    signed,
                } = &action
                {
                    pin::check(&view, height, &hash.0, bounds).map_err(Error::Pin)?;
                    if !ae_channels::adjustment::incoming(
                        *kind,
                        signed,
                        &input.state,
                        input.channel,
                    )
                    .map_err(Error::Validation)?
                    {
                        let selected = if hash == Hash256::ZERO { tip } else { hash };
                        let header = view
                            .require_header(selected)
                            .map_err(|e| node(watch::Error::Repository(e)))?;
                        return Ok(Executed {
                            outcome: Outcome::Checked,
                            block: selected,
                            height: header.common().height,
                            protocol: ae_protocol::Protocol::try_from(header.common().version)
                                .map_err(|_| Error::Configuration)?,
                        });
                    }
                }
                let action = match &action {
                    Action::Contract {
                        request,
                        actor,
                        dry_run,
                    } => chain::Action::Contract {
                        request,
                        actor: *actor,
                        channel: input.channel,
                        dry_run: *dry_run,
                    },
                    Action::Prepare => chain::Action::Prepare {
                        channel: input.channel,
                    },
                    Action::Check { signed, .. } | Action::CheckAdjustment { signed, .. } => {
                        chain::Action::Check {
                            signed,
                            channel: input.channel,
                        }
                    }
                    Action::Apply(signed) => chain::Action::Apply(signed),
                };
                chain::Runner {
                    identity: &bound.identity,
                    execution: &execution.execution,
                    block_gas_limit: &execution.gas_limit,
                    limits,
                    control: Some(&control),
                }
                .execute(
                    &view,
                    chain::Request {
                        state: &input.state,
                        updates: &input.updates,
                        block_hash: hash,
                        reserve: &input.reserve,
                        action,
                    },
                )
                .map_err(|e| Error::Execution(execution::Error::Execution(e)))
            })
            .map_err(|e| node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| node(watch::Error::Importer(e)))?;
        watch::live(&parent, &expected).map_err(node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        result
    }
}
