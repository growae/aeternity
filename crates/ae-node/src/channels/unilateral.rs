// Node-bound input selection and bounded unilateral transaction preparation.
use super::{inputs, updates, watch};
use crate::runtime;
pub use ae_channels::unilateral::{Kind, Options, RawOptions, Ttl};
use ae_channels::{funding, signing, unilateral as core};
use ae_execution::channels::state::State;
use ae_types::AccountPublicKey;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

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
        input: Input<RawOptions>,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        if !input.options.bounded() {
            return Err(Error::Capacity);
        }
        input
            .options
            .validate_ttl(limits.create)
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
                    need_nonce: input.kind.needs_raw_nonce(&input.options),
                    need_price: input.options.pricing.fee.is_none()
                        && input.options.pricing.gas_price.is_none(),
                    block: input.block,
                    channel: matches!(input.kind, Kind::CloseSolo | Kind::SnapshotSolo)
                        .then_some(input.channel),
                },
                limits,
                deadline,
            )
            .await
            .map_err(Error::Inputs)?;
        // Proof construction/serialization runs off the async reactor. State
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
                    input.kind,
                    core::Input {
                        channel: input.channel,
                        account: input.account,
                        participants: input.participants,
                        state: &input.state,
                        onchain_round: captured.onchain_round.as_ref(),
                    },
                    &input.options,
                    &captured.context,
                    |_| {
                        captured
                            .nonce
                            .clone()
                            .ok_or(funding::Error::NonceUnavailable)
                    },
                    limits.create,
                )
                .map_err(Error::Prepare)?;
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
                signing::Request::new(input.kind.tag(), &prepared.signed, &[], prepared.block_hash)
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
