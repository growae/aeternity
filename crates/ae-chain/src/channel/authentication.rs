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
    transactions::{self, owned::Owned},
};
use ae_hyperchain::chain::LookupError;
use ae_protocol::Protocol;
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
pub use super::environment::Limits;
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
            super::environment::configured(
                base,
                &current,
                &self.limits,
                control.as_ref(),
                |config| {
                    authentication::verify_create(signed, who, &current.trees, &context, config)
                },
            )
            .map_err(|error| match error {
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
            })?;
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
