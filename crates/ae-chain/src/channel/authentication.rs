// aesc_fsm:authentication_env uses current top, independently of the update pin.
// aeternity fa2a6d7. Copyright (c) Aeternity developers. ISC: LICENSE.
use super::pin;
use crate::{
    dry_run,
    repository::{self as repo, Read, View, execution, point},
};
use ae_execution::{
    channels::{
        authentication::{self, CreateError, CreateSigners},
        state::Signed,
    },
    contracts,
    transactions::{self, owned::Owned},
};
use ae_hyperchain::chain::LookupError;
use ae_protocol::Protocol;
use ae_trie::OverlayLimits;
use ae_types::{Hash256, Unsigned, work::Control};
use ae_vm_fate::maps::MapOrder;

#[derive(Debug)]
pub enum Error {
    Repository(repo::Error),
    Selection(dry_run::Error<LookupError>),
    NotCreateTransaction,
    Rejected(Option<transactions::reasons::Reason>),
    NativeException,
    Pin(pin::Error),
    // Generic VM errors may retain backend snapshots. Keep their operational
    // classification, never transport a VM machine or relabel it bad_signature.
    Operational,
}
impl Error {
    pub fn is_operational(&self) -> bool {
        if let Self::Pin(error) = self {
            return error.is_operational();
        }
        matches!(
            self,
            Self::Repository(_) | Self::Selection(_) | Self::Operational
        )
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub overlays: OverlayLimits,
    pub history_headers: usize,
    pub vm_bytes: usize,
    pub vm_nodes: usize,
    pub vm_depth: usize,
    pub vm_steps: usize,
    pub aevm_words: usize,
}
impl Default for Limits {
    fn default() -> Self {
        let mut reads = point::Limits {
            read_bytes: 8 << 20,
            reads: 4096,
            node_bytes: 1 << 20,
            value_bytes: 1 << 20,
            ..Default::default()
        };
        reads.rlp.max_input_bytes = 1 << 20;
        reads.rlp.max_items = 8192;
        Self {
            reads,
            overlays: OverlayLimits {
                nodes: 4096,
                bytes: 1 << 20,
            },
            history_headers: 1024,
            vm_bytes: 4 << 20,
            vm_nodes: 32768,
            vm_depth: 64,
            vm_steps: 1_000_000,
            aevm_words: 65536,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verified {
    pub top: Hash256,
    pub height: u64,
    pub protocol: Protocol,
}
pub struct Verifier<'a, O> {
    pub identity: &'a repo::Identity,
    pub execution: &'a Owned<O>,
    pub block_gas_limit: &'a Unsigned,
    pub limits: Limits,
    pub control: Option<&'a Control>,
}
impl<O: MapOrder> Verifier<'_, O> {
    pub fn verify<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        who: CreateSigners,
    ) -> Result<Verified, Error> {
        self.verify_with_pin(view, signed, who, None)
    }
    pub fn verify_created<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        hash: &[u8],
        bounds: &pin::Bounds,
    ) -> Result<Verified, Error> {
        self.verify_with_pin(view, signed, CreateSigners::Initiator, Some((hash, bounds)))
    }
    fn verify_with_pin<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        who: CreateSigners,
        pin: Option<(&[u8], &pin::Bounds)>,
    ) -> Result<Verified, Error> {
        authentication::create_responder(signed).ok_or(Error::NotCreateTransaction)?;
        self.execution.with_config(|base| {
            let control = Control::combine(base.control, self.control);
            if control.as_ref().is_some_and(|c| c.check().is_err()) {
                return Err(Error::Operational);
            }
            let view = point::view(view, self.limits.reads).map_err(Error::Repository)?;
            if self.execution.consensus() != self.identity.consensus {
                return Err(Error::Repository(repo::Error::Identity));
            }
            let top = view.status().tip;
            let snapshot = execution::snapshot(
                view,
                self.identity,
                base.network,
                execution::Config {
                    overlays: self.limits.overlays,
                    maximum_history_headers: self.limits.history_headers,
                    configured_block_gas_limit: self.block_gas_limit.clone(),
                    aevm: base.aevm.cloned(),
                },
            )
            .map_err(Error::Repository)?;
            let current = snapshot
                .dry_run_view(&dry_run::Selector::Top)
                .map_err(Error::Selection)?;
            let mut context = current.context.clone();
            context.origin = ae_execution::Origin::Contract;
            let original = base.fate.expect("Owned retains both configured VMs");
            let fate = contracts::fate::Config {
                control: Control::combine(original.control.as_ref(), control.as_ref()),
                context: original.context,
                order: original.order,
                overrides: original.overrides,
                environment: &current.environment,
                history: current.history.clone(),
                auth_tx: None,
                metering_floor: original.metering_floor,
                diagnostic_profile: original.diagnostic_profile,
            };
            let mut aevm = current.aevm.clone().expect("Owned retains AEVM");
            aevm.control = Control::combine(aevm.control.as_ref(), control.as_ref());
            let mut fate_limits = base.fate_limits;
            fate_limits.max_bytes = fate_limits.max_bytes.min(self.limits.vm_bytes);
            fate_limits.max_nodes = fate_limits.max_nodes.min(self.limits.vm_nodes);
            fate_limits.max_depth = fate_limits.max_depth.min(self.limits.vm_depth);
            let mut aevm_limits = base.aevm_limits;
            aevm_limits.max_bytes = aevm_limits.max_bytes.min(self.limits.vm_bytes);
            aevm_limits.max_work = aevm_limits.max_work.min(self.limits.vm_steps);
            aevm_limits.max_depth = aevm_limits.max_depth.min(self.limits.vm_depth);
            aevm_limits.max_memory_words = aevm_limits.max_memory_words.min(self.limits.aevm_words);
            let config = transactions::Config {
                control: control.as_ref(),
                network: base.network,
                consensus: base.consensus,
                fate: Some(&fate),
                aevm: Some(&aevm),
                signature_limits: base.signature_limits,
                channel_limits: base.channel_limits,
                name_claim_bid_timeout: base.name_claim_bid_timeout,
                channel_state_atoms: base.channel_state_atoms,
                oracle_limits: base.oracle_limits,
                fate_limits,
                maximum_fate_steps: base.maximum_fate_steps.min(self.limits.vm_steps),
                aevm_limits,
            };
            authentication::verify_create(signed, who, &current.trees, &context, &config).map_err(
                |error| match error {
                    CreateError::NotCreateTransaction => Error::NotCreateTransaction,
                    CreateError::Authentication(error) => {
                        let reason = transactions::reasons::transaction(&error);
                        let failure = transactions::batch::Failure::Transaction(error);
                        if failure.is_operational() {
                            Error::Operational
                        } else if failure.is_native() {
                            Error::NativeException
                        } else {
                            Error::Rejected(reason)
                        }
                    }
                },
            )?;
            if control.as_ref().is_some_and(|c| c.check().is_err()) {
                return Err(Error::Operational);
            }
            if let Some((hash, bounds)) = pin {
                pin::check(snapshot.repository(), current.context.height, hash, bounds)
                    .map_err(Error::Pin)?;
            }
            Ok(Verified {
                top: top.expect("selected top exists"),
                height: current.context.height,
                protocol: current.context.protocol,
            })
        })
    }
}
