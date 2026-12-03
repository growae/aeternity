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
        mut input: Input<RawOptions>,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        if !input.options.bounded() {
            return Err(Error::Capacity);
        }
        let ttl = input
            .options
            .defaults(limits.create)
            .map_err(|e| Error::Prepare(core::Error::Funding(e)))?;
        let mut dependencies =
            inputs::Dependencies::new(self, genesis, limits, deadline).map_err(Error::Inputs)?;
        let ttl = dependencies.ttl(ttl).await.map_err(|e| match e {
            inputs::Error::Create(e) => Error::Prepare(core::Error::Funding(e)),
            other => Error::Inputs(other),
        })?;
        let mut nonces = Vec::new();
        if input.options.pricing.nonce.is_none() {
            nonces.push(
                dependencies
                    .nonce(input.account)
                    .await
                    .map_err(Error::Inputs)?,
            );
        }
        input.options.ttl = Some(ttl);
        input.options.default_ttl = Default::default();
        let captured = dependencies
            .capture(input.block)
            .await
            .map_err(Error::Inputs)?;
        let context = captured.context;
        let start_context = context.clone();
        let progress = dependencies
            .work(move || {
                let mut nonces = nonces.into_iter();
                core::start_raw(
                    core::Input {
                        channel: input.channel,
                        account: input.account,
                        participants: input.participants,
                        state: &input.state,
                    },
                    &input.options,
                    &start_context,
                    |_| nonces.next().ok_or(funding::Error::NonceUnavailable),
                    limits.create,
                )
            })
            .await
            .map_err(Error::Inputs)?
            .map_err(Error::Prepare)?;
        let transaction = dependencies.price(progress).await.map_err(|e| match e {
            inputs::Error::Create(e) => Error::Prepare(core::Error::Funding(e)),
            other => Error::Inputs(other),
        })?;
        dependencies
            .work(move || {
                let prepared =
                    core::finish(transaction, &context, limits.create).map_err(Error::Prepare)?;
                signing::Request::new(
                    signing::Tag::Shutdown,
                    &prepared.signed,
                    &[],
                    prepared.block_hash,
                )
                .map_err(Error::Signing)
            })
            .await
            .map_err(Error::Inputs)?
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
