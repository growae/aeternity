use super::{execution, inputs, updates, watch};
use crate::runtime;
use ae_channels::{force_progress as core, funding, signing};
use ae_execution::channels::state::State;
use ae_tx::channels::Update;
use ae_types::{AccountPublicKey, Hash256, Unsigned};
pub use core::{Options, RawOptions};
use std::sync::Arc;
use tokio::time::Instant;

#[derive(Clone)]
pub struct Input<O = Options, U = Update> {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub state: Arc<State>,
    pub reserve: Unsigned,
    pub update: U,
    pub options: O,
    pub block: updates::Block,
}
#[derive(Clone)]
pub enum Call {
    Update(Box<Update>),
    Raw(Arc<updates::Contract>),
}
impl Call {
    pub fn bounded(&self, reserve: &Unsigned, maximum: usize) -> bool {
        match self {
            Self::Update(update) => {
                execution::bounded_updates(std::slice::from_ref(update.as_ref()), reserve, maximum)
            }
            Self::Raw(request) => {
                matches!(request.as_ref(), updates::Contract::ForceProgress { .. })
                    && reserve.as_bytes().len() <= 4096
                    && request.input_bytes().is_some_and(|bytes| bytes <= maximum)
            }
        }
    }
}
#[derive(Debug)]
pub enum Error {
    Capacity,
    Timeout,
    ChannelUnavailable,
    Inputs(inputs::Error),
    Execution(Box<updates::Error>),
    Prepare(core::Error),
    Signing(signing::Error),
    Node(watch::Error),
}
pub fn bounded(options: &Options) -> bool {
    [options.nonce.as_ref(), options.fee.as_ref()]
        .into_iter()
        .flatten()
        .all(|n| n.as_bytes().len() <= 4096)
        && match &options.ttl {
            ae_channels::unilateral::Ttl::Absolute(n) => n.as_bytes().len() <= 4096,
            _ => true,
        }
}
impl runtime::Handle {
    pub async fn prepare_channel_force_progress(
        &self,
        genesis: [u8; 32],
        input: Input,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        self.prepare_channel_force_progress_raw(
            genesis,
            Input {
                channel: input.channel,
                account: input.account,
                state: input.state,
                reserve: input.reserve,
                update: Call::Update(Box::new(input.update)),
                options: (&input.options).into(),
                block: input.block,
            },
            limits,
            deadline,
        )
        .await
    }
    pub async fn prepare_channel_force_progress_raw(
        &self,
        genesis: [u8; 32],
        mut input: Input<RawOptions, Call>,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        if !input.options.bounded()
            || !input
                .update
                .bounded(&input.reserve, limits.transaction.rlp.max_input_bytes)
        {
            return Err(Error::Capacity);
        }
        if let Call::Update(update) = &input.update {
            core::call(update, input.account).map_err(Error::Prepare)?;
        }
        let ttl = input
            .options
            .defaults(Default::default())
            .map_err(|e| Error::Prepare(core::Error::Funding(e)))?;
        let parent = self.clone().without_http();
        let mut dependencies =
            inputs::Dependencies::new(&parent, genesis, Default::default(), deadline)
                .map_err(Error::Inputs)?;
        let _ttl = dependencies.ttl(ttl).await.map_err(|e| match e {
            inputs::Error::Create(e) => Error::Prepare(core::Error::Funding(e)),
            other => Error::Inputs(other),
        })?;
        let nonce = if input.options.nonce.is_none() {
            Some(
                dependencies
                    .nonce(input.account)
                    .await
                    .map_err(Error::Inputs)?,
            )
        } else {
            None
        };
        input.options.ttl = None;
        input.options.default_ttl = Default::default();
        let captured = dependencies
            .capture(input.block)
            .await
            .map_err(Error::Inputs)?;
        let mut progress = core::preparation::start(
            &input.options,
            &captured.context,
            input.account,
            |_| nonce.ok_or(funding::Error::NonceUnavailable),
            Default::default(),
        )
        .map_err(Error::Prepare)?;
        loop {
            dependencies.check().map_err(Error::Inputs)?;
            progress = match progress {
                core::preparation::Progress::Build(build) => {
                    let (changes, action): (Arc<[Update]>, _) = match &input.update {
                        Call::Update(update) => {
                            (vec![*update.clone()].into(), updates::Action::Prepare)
                        }
                        Call::Raw(request) => (
                            Arc::from([]),
                            updates::Action::Contract {
                                request: request.clone(),
                                actor: input.account,
                                dry_run: false,
                            },
                        ),
                    };
                    // mk_force_progress_tx re-executes the original call at the
                    // current top for every preset/minimum candidate, then reads
                    // the channel round. Neither read belongs to the signing pin.
                    let executed = parent
                        .execute_channel_update(
                            genesis,
                            updates::Input {
                                state: input.state.clone(),
                                updates: changes.clone(),
                                channel: input.channel,
                                reserve: input.reserve.clone(),
                                block: updates::Block::Hash(Hash256::ZERO),
                            },
                            action,
                            limits,
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Execution(Box::new(e)))?;
                    dependencies.check().map_err(Error::Inputs)?;
                    let (candidate, changes) = match executed.outcome {
                        updates::Outcome::Prepared { signed, .. } => (signed, changes),
                        updates::Outcome::ContractPrepared {
                            signed, updates, ..
                        } => (signed, updates.into()),
                        _ => return Err(Error::Prepare(core::Error::Candidate)),
                    };
                    let onchain_round = dependencies
                        .channel_round(input.channel)
                        .await
                        .map_err(Error::Inputs)?
                        .ok_or(Error::ChannelUnavailable)?;
                    let state = input.state.clone();
                    let channel = input.channel;
                    let account = input.account;
                    dependencies
                        .work(move || {
                            build.complete(core::Input {
                                channel,
                                account,
                                state: &state,
                                update: &changes[0],
                                candidate: &candidate,
                                onchain_round: &onchain_round,
                            })
                        })
                        .await
                        .map_err(Error::Inputs)?
                        .map_err(Error::Prepare)?
                }
                core::preparation::Progress::Price(pricing) => {
                    let before = dependencies.current().await.map_err(Error::Inputs)?;
                    dependencies.pool_price().await.map_err(Error::Inputs)?;
                    let after = dependencies.current().await.map_err(Error::Inputs)?;
                    dependencies
                        .work(move || {
                            pricing.resume(&before.height.into(), before.protocol, after.protocol)
                        })
                        .await
                        .map_err(Error::Inputs)?
                        .map_err(Error::Prepare)?
                }
                core::preparation::Progress::Complete(signed) => {
                    let block = captured.context.block_hash;
                    return dependencies
                        .work(move || {
                            let ae_tx::TransactionLeaf::Channel(tx) = signed.transaction().leaf()
                            else {
                                return Err(Error::Prepare(core::Error::Candidate));
                            };
                            let ae_tx::channels::Operation::ForceProgress { update, .. } =
                                tx.operation()
                            else {
                                return Err(Error::Prepare(core::Error::Candidate));
                            };
                            signing::Request::new(
                                signing::Tag::ForceProgress,
                                &signed,
                                std::slice::from_ref(update),
                                block,
                            )
                            .map_err(Error::Signing)
                        })
                        .await
                        .map_err(Error::Inputs)?;
                }
            };
        }
    }
}
