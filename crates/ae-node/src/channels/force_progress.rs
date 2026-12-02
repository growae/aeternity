use super::{execution, inputs, updates, watch};
use crate::runtime;
use ae_channels::{force_progress as core, funding, signing};
use ae_execution::channels::state::State;
use ae_tx::channels::Update;
use ae_types::{AccountPublicKey, Unsigned};
pub use core::Options;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Clone)]
pub struct Input {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub state: Arc<State>,
    pub reserve: Unsigned,
    pub update: Update,
    pub options: Options,
    pub block: updates::Block,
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
        if !bounded(&input.options)
            || !execution::bounded_updates(
                std::slice::from_ref(&input.update),
                &input.reserve,
                limits.transaction.rlp.max_input_bytes,
            )
        {
            return Err(Error::Capacity);
        }
        core::call(&input.update, input.account).map_err(Error::Prepare)?;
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
        let updates: Arc<[Update]> = vec![input.update].into();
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
                updates::Action::Prepare,
                limits,
                deadline,
            )
            .await
            .map_err(|e| Error::Execution(Box::new(e)))?;
        let updates::Outcome::Prepared {
            signed: candidate, ..
        } = executed.outcome
        else {
            return Err(Error::Prepare(core::Error::Candidate));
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
                let signed = core::prepare(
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
