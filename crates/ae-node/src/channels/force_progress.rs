use super::{execution, inputs, updates, watch};
use crate::runtime;
use ae_channels::{force_progress as core, funding, signing};
use ae_execution::channels::state::State;
use ae_tx::channels::Update;
use ae_types::{AccountPublicKey, Unsigned};
pub use core::{Options, RawOptions};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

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
        input: Input<RawOptions, Call>,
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
        input
            .options
            .validate_ttl(Default::default())
            .map_err(|e| Error::Prepare(core::Error::Funding(e)))?;
        let parent = self.clone().without_http();
        let importer = parent
            .importer()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let expected = Arc::downgrade(&importer);
        watch::live(&parent, &expected).map_err(Error::Node)?;
        let captured = parent
            .capture_channel_inputs(
                inputs::Capture {
                    genesis,
                    owner: input.account,
                    need_nonce: input.options.nonce.is_none(),
                    need_price: false,
                    block: input.block,
                    channel: Some(input.channel),
                },
                Default::default(),
                deadline,
            )
            .await
            .map_err(Error::Inputs)?;
        let onchain_round = captured.onchain_round.ok_or(Error::ChannelUnavailable)?;
        let (updates, action): (Arc<[Update]>, _) = match input.update {
            Call::Update(update) => (vec![*update].into(), updates::Action::Prepare),
            Call::Raw(request) => (
                Arc::from([]),
                updates::Action::Contract {
                    request,
                    actor: input.account,
                    dry_run: false,
                },
            ),
        };
        let executed = parent
            .execute_channel_update(
                genesis,
                updates::Input {
                    state: input.state.clone(),
                    updates: updates.clone(),
                    channel: input.channel,
                    reserve: input.reserve,
                    block: updates::Block::Hash(captured.current_hash),
                },
                action,
                limits,
                deadline,
            )
            .await
            .map_err(|e| Error::Execution(Box::new(e)))?;
        let (candidate, updates) = match executed.outcome {
            updates::Outcome::Prepared { signed, .. } => (signed, updates),
            updates::Outcome::ContractPrepared {
                signed, updates, ..
            } => (signed, updates.into()),
            _ => return Err(Error::Prepare(core::Error::Candidate)),
        };
        let work = timeout_at(deadline, importer.service_work_wait(64 << 20))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let pending = work
            .submit(move || {
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
                let signed = core::prepare_raw(
                    core::Input {
                        channel: input.channel,
                        account: input.account,
                        state: &input.state,
                        update: &updates[0],
                        candidate: &candidate,
                        onchain_round: &onchain_round,
                    },
                    &input.options,
                    &captured.context,
                    |_| captured.nonce.ok_or(funding::Error::NonceUnavailable),
                    Default::default(),
                )
                .map_err(Error::Prepare)?;
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
                signing::Request::new(
                    signing::Tag::ForceProgress,
                    &signed,
                    &updates,
                    captured.context.block_hash,
                )
                .map_err(Error::Signing)
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        result
    }
}
