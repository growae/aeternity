// Bounded node inputs for mutual-close preparation. The channel command
// protocol owns peer exchange, authentication, submission and confirmation.
use super::{inputs, updates, watch};
use crate::runtime;
pub use ae_channels::mutual::Options;
use ae_channels::{funding, mutual as core, signing};
use ae_execution::channels::state::State;
use ae_types::AccountPublicKey;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
mod checks;
pub(super) use checks::Check;

#[derive(Clone)]
pub struct Input {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub participants: [AccountPublicKey; 2],
    pub state: Arc<State>,
    pub options: Options,
    pub block: updates::Block,
}
#[derive(Debug)]
pub enum Error {
    Capacity,
    Timeout,
    Inputs(inputs::Error),
    Prepare(core::Error),
    Signing(signing::Error),
    Node(watch::Error),
    Genesis,
    Pin(ae_chain::channel::pin::Error),
    Validation(ae_channels::updates::Error),
    Read(ae_chain::channel::preparation::Error),
    Storage(ae_chain::repository::Error),
    UnknownRequest,
    InvalidShutdown,
    OuterChannel,
    Proposal,
}
impl runtime::Handle {
    pub async fn prepare_channel_mutual_close(
        &self,
        genesis: [u8; 32],
        input: Input,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        if !super::unilateral::bounded(&input.options) {
            return Err(Error::Capacity);
        }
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
                    need_nonce: input.options.pricing.nonce.is_none(),
                    need_price: input.options.pricing.fee.is_none()
                        && input.options.pricing.gas_price.is_none(),
                    block: input.block,
                    channel: None,
                },
                limits,
                deadline,
            )
            .await
            .map_err(Error::Inputs)?;
        // State reads and serialization run off the async reactor. State
        // objects entering the session already carry bounded tree inputs.
        let work = timeout_at(deadline, importer.service_work_wait(64 << 20))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let pending = work
            .submit(move || {
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
                let prepared = core::prepare(
                    core::Input {
                        channel: input.channel,
                        account: input.account,
                        participants: input.participants,
                        state: &input.state,
                    },
                    &input.options,
                    &captured.context,
                    |_| captured.nonce.ok_or(funding::Error::NonceUnavailable),
                    limits.create,
                )
                .map_err(Error::Prepare)?;
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
                signing::Request::new(
                    signing::Tag::Shutdown,
                    &prepared.signed,
                    &[],
                    prepared.block_hash,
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
