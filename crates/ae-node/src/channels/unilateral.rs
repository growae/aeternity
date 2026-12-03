// Node-bound input selection and bounded unilateral transaction preparation.
use super::{inputs, updates, watch};
use crate::runtime;
pub use ae_channels::unilateral::{Kind, Options, RawOptions, Ttl};
use ae_channels::{funding, signing, unilateral as core};
use ae_execution::channels::state::State;
use ae_types::AccountPublicKey;
use std::sync::Arc;
use tokio::time::Instant;

#[derive(Clone)]
pub struct Input<O = Options> {
    pub kind: Kind,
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
}
pub fn bounded(options: &Options) -> bool {
    let n = &options.pricing;
    [n.nonce.as_ref(), n.fee.as_ref(), n.gas_price.as_ref()]
        .into_iter()
        .flatten()
        .all(|n| n.as_bytes().len() <= 4096)
        && match &options.ttl {
            Ttl::Absolute(n) => n.as_bytes().len() <= 4096,
            _ => true,
        }
}
impl runtime::Handle {
    pub async fn prepare_channel_unilateral(
        &self,
        genesis: [u8; 32],
        input: Input,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        let options = (&input.options).into();
        self.prepare_channel_unilateral_raw(genesis, input.with_options(options), limits, deadline)
            .await
    }
    pub async fn prepare_channel_unilateral_raw(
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
        let captured = dependencies
            .capture(input.block)
            .await
            .map_err(Error::Inputs)?;
        // Native inner slash/settle defaults perform another real lookup after
        // the pinned environment is loaded; its result is discarded, errors are not.
        if matches!(input.kind, Kind::Slash | Kind::Settle) {
            let inner = core::ttl::adjust(&input.options.default_ttl, limits.create)
                .map_err(|e| Error::Prepare(core::Error::Funding(e)))?;
            dependencies.ttl(inner).await.map_err(|e| match e {
                inputs::Error::Create(e) => Error::Prepare(core::Error::Funding(e)),
                other => Error::Inputs(other),
            })?;
            nonces.push(
                dependencies
                    .nonce(input.account)
                    .await
                    .map_err(Error::Inputs)?,
            );
        }
        let state = input.state.clone();
        let kind = input.kind;
        let participants = input.participants;
        dependencies
            .work(move || core::before_final_ttl(kind, &state, participants))
            .await
            .map_err(Error::Inputs)?
            .map_err(Error::Prepare)?;
        let final_ttl = core::ttl::adjust(&ttl, limits.create)
            .map_err(|e| Error::Prepare(core::Error::Funding(e)))?;
        input.options.ttl = Some(dependencies.ttl(final_ttl).await.map_err(|e| match e {
            inputs::Error::Create(e) => Error::Prepare(core::Error::Funding(e)),
            other => Error::Inputs(other),
        })?);
        input.options.default_ttl = Default::default();
        let onchain_round = if matches!(kind, Kind::CloseSolo | Kind::SnapshotSolo) {
            let state = input.state.clone();
            dependencies
                .work(move || core::before_channel_read(kind, &state))
                .await
                .map_err(Error::Inputs)?
                .map_err(Error::Prepare)?;
            dependencies
                .channel_round(input.channel)
                .await
                .map_err(Error::Inputs)?
        } else {
            None
        };

        let context = captured.context;
        let start_context = context.clone();
        let progress = dependencies
            .work(move || {
                let mut nonces = nonces.into_iter();
                core::start_raw(
                    kind,
                    core::Input {
                        channel: input.channel,
                        account: input.account,
                        participants: input.participants,
                        state: &input.state,
                        onchain_round: onchain_round.as_ref(),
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
                signing::Request::new(kind.tag(), &prepared.signed, &[], prepared.block_hash)
                    .map_err(Error::Signing)
            })
            .await
            .map_err(Error::Inputs)?
    }
}
impl<O> Input<O> {
    fn with_options<N>(self, options: N) -> Input<N> {
        Input {
            kind: self.kind,
            channel: self.channel,
            account: self.account,
            participants: self.participants,
            state: self.state,
            options,
            block: self.block,
        }
    }
}
