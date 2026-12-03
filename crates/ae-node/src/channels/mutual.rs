// Bounded node inputs for mutual-close preparation. The channel command
// protocol owns peer exchange, authentication, submission and confirmation.
use super::{inputs, updates, watch};
use crate::runtime;
pub use ae_channels::mutual::{Options, RawOptions};
use ae_channels::{funding, mutual as core, signing};
use ae_execution::channels::state::State;
use ae_types::AccountPublicKey;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
mod checks;
pub(super) use checks::Check;

#[derive(Clone)]
pub struct Input<O = Options> {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub participants: [AccountPublicKey; 2],
    pub state: Arc<State>,
    pub options: O,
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
        let options = (&input.options).into();
        self.prepare_channel_mutual_close_raw(
            genesis,
            input.with_options(options),
            limits,
            deadline,
        )
        .await
    }
    pub async fn prepare_channel_mutual_close_raw(
        &self,
        genesis: [u8; 32],
        input: Input<RawOptions>,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        if !input.options.bounded() {
            return Err(Error::Capacity);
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
                let prepared = core::prepare_raw(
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

impl<O> Input<O> {
    fn with_options<P>(self, options: P) -> Input<P> {
        Input {
            options,
            channel: self.channel,
            account: self.account,
            participants: self.participants,
            state: self.state,
            block: self.block,
        }
    }
}
