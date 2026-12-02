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
    NotOffchainTransaction,
    ChannelUnavailable,
    NotParticipant,
    ChannelState(ae_state::channels::Error),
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
            Self::Repository(_) | Self::Selection(_) | Self::ChannelState(_) | Self::Operational
        )
    }
}
pub use super::environment::Limits;
#[derive(Debug, Clone, Copy)]
pub enum UpdateSigners {
    One(ae_types::AccountPublicKey),
    Both,
}
#[derive(Debug, Clone, Copy)]
pub enum ClientSigners {
    One(ae_types::AccountPublicKey),
    Both([ae_types::AccountPublicKey; 2]),
}
impl ClientSigners {
    fn as_slice(&self) -> &[ae_types::AccountPublicKey] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Both(keys) => keys,
        }
    }
}
fn offchain(signed: &Signed) -> bool {
    let mut inner = signed.transaction().view();
    while matches!(
        inner.layer().map(|l| l.wrapper()),
        Some(ae_tx::Wrapper::GaMeta(_))
    ) {
        inner = inner.inner().expect("GA inner");
    }
    inner.kind() == ae_tx::TransactionKind::ChannelOffchain
}
#[derive(Clone, Copy)]
enum Mode {
    Create(CreateSigners),
    Client {
        channel: [u8; 32],
        keys: ClientSigners,
        onchain: bool,
    },
    Offchain {
        channel: [u8; 32],
        who: UpdateSigners,
    },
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
        self.verify_with_pin(view, signed, Mode::Create(who), None)
    }
    pub fn verify_client<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        channel: [u8; 32],
        keys: ClientSigners,
        onchain: bool,
    ) -> Result<Verified, Error> {
        self.verify_with_pin(
            view,
            signed,
            Mode::Client {
                channel,
                keys,
                onchain,
            },
            None,
        )
    }
    pub fn verify_created<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        hash: &[u8],
        bounds: &pin::Bounds,
    ) -> Result<Verified, Error> {
        self.verify_with_pin(
            view,
            signed,
            Mode::Create(CreateSigners::Initiator),
            Some((hash, bounds)),
        )
    }
    pub fn verify_offchain<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        channel: [u8; 32],
        who: UpdateSigners,
    ) -> Result<Verified, Error> {
        self.verify_with_pin(view, signed, Mode::Offchain { channel, who }, None)
    }
    fn verify_with_pin<S: Read>(
        &self,
        view: &View<S>,
        signed: &Signed,
        mode: Mode,
        pin: Option<(&[u8], &pin::Bounds)>,
    ) -> Result<Verified, Error> {
        match mode {
            Mode::Client { .. } => (),
            Mode::Create(_) => {
                authentication::create_responder(signed).ok_or(Error::NotCreateTransaction)?;
            }
            Mode::Offchain { channel, .. } => {
                if signed
                    .transaction()
                    .layers()
                    .iter()
                    .any(|layer| matches!(layer.wrapper(), ae_tx::Wrapper::PayingFor(_)))
                {
                    return Err(Error::NotOffchainTransaction);
                }
                if !matches!(signed.transaction().leaf(),ae_tx::TransactionLeaf::Channel(tx) if matches!(tx.operation(),ae_tx::channels::Operation::Offchain{channel:id,..} if *id==channel))
                {
                    return Err(Error::NotOffchainTransaction);
                }
            }
        }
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
            let channel = match mode {
                Mode::Create(_) => None,
                Mode::Client {
                    channel, onchain, ..
                } => {
                    if !onchain && offchain(signed) {
                        Some(
                            current
                                .trees
                                .channels
                                .lookup(channel)
                                .map_err(Error::ChannelState)?
                                .ok_or(Error::ChannelUnavailable)?,
                        )
                    } else {
                        None
                    }
                }
                Mode::Offchain { channel, who } => {
                    let value = current
                        .trees
                        .channels
                        .lookup(channel)
                        .map_err(Error::ChannelState)?
                        .ok_or(Error::ChannelUnavailable)?;
                    if let UpdateSigners::One(account) = who
                        && !value.peers().contains(&account)
                    {
                        return Err(Error::NotParticipant);
                    }
                    Some(value)
                }
            };
            super::environment::configured(
                base,
                &current,
                &self.limits,
                control.as_ref(),
                |config| match mode {
                    Mode::Client { keys, .. } => authentication::verify_checked(
                        signed,
                        channel.as_ref().map_or(
                            authentication::Authorization::Onchain,
                            authentication::Authorization::Offchain,
                        ),
                        &current.trees,
                        &context,
                        keys.as_slice(),
                        config,
                    )
                    .map_err(|e| CreateError::Authentication(Box::new(e))),
                    Mode::Create(who) => {
                        authentication::verify_create(signed, who, &current.trees, &context, config)
                    }
                    Mode::Offchain { who, .. } => {
                        let channel = channel.as_ref().expect("loaded offchain channel");
                        let skipped: Vec<_> = match who {
                            UpdateSigners::One(account)
                                if authentication::authentication_count(signed) < 2 =>
                            {
                                channel
                                    .peers()
                                    .into_iter()
                                    .filter(|peer| *peer != account)
                                    .collect()
                            }
                            _ => vec![],
                        };
                        authentication::verify(
                            signed,
                            authentication::Authorization::Offchain(channel),
                            &current.trees,
                            &context,
                            &skipped,
                            config,
                        )
                        .map_err(|e| CreateError::Authentication(Box::new(e)))
                    }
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
