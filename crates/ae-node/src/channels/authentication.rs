// Current-top channel authentication bound to the launched node's execution.
use super::watch;
use crate::runtime;
use ae_chain::channel::authentication::{self as chain, Verified};
use ae_channels::{
    codec,
    funding::exchange::{AsyncError, Decode, Exchange, SignTag},
    opening::Accepted,
};
use ae_execution::{
    channels::{authentication::CreateSigners, state::Signed},
    transactions::owned::Owned,
};
use ae_types::{Unsigned, work::Control};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

pub(crate) struct Bound {
    execution: Owned,
    gas_limit: Unsigned,
}
impl Bound {
    pub fn capture(prepared: &runtime::Prepared) -> Self {
        let execution = prepared.configured().execution();
        Self {
            execution: execution.execution().clone(),
            gas_limit: execution.effective_gas_limit().clone(),
        }
    }
}
#[derive(Debug)]
pub enum Error {
    Timeout,
    Configuration,
    Genesis,
    Capacity,
    Node(watch::Error),
    Verification(chain::Error),
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub execution: chain::Limits,
    pub transaction_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            execution: Default::default(),
            transaction_bytes: 1 << 20,
        }
    }
}
impl Limits {
    fn weight(self) -> Result<usize, Error> {
        let e = self.execution;
        if self.transaction_bytes > 1 << 20
            || e.reads.reads > 4096
            || e.reads.rlp.max_depth > 128
            || e.overlays.nodes > 4096
            || e.history_headers > 1024
            || e.vm_steps > 1_000_000
            || e.vm_depth > 64
            || e.vm_nodes > 32768
            || e.aevm_words > 65536
        {
            return Err(Error::Configuration);
        }
        // Charge retained input, decoding, eight tree overlays, history and VM
        // working budgets to the same bounded node executor before any snapshot.
        [
            Some(e.reads.read_bytes),
            Some(e.reads.value_bytes),
            e.reads.rlp.max_items.checked_mul(128),
            e.overlays.bytes.checked_mul(8),
            self.transaction_bytes.checked_mul(4),
            e.history_headers.checked_mul(256),
            e.vm_bytes.checked_mul(4),
            e.vm_nodes.checked_mul(64),
            e.aevm_words.checked_mul(32),
        ]
        .into_iter()
        .try_fold(0usize, |n, part| n.checked_add(part?))
        .filter(|n| *n > 0 && *n <= 64 << 20)
        .ok_or(Error::Configuration)
    }
}
struct Cancel(Control);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl runtime::Handle {
    pub async fn verify_channel_create(
        &self,
        opening: &Accepted,
        signed: Arc<Signed>,
        who: CreateSigners,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Verified, Error> {
        self.authenticate_channel_create(
            *opening.negotiation().chain_hash(),
            signed,
            who,
            limits,
            deadline,
        )
        .await
    }
    async fn authenticate_channel_create(
        &self,
        genesis: [u8; 32],
        signed: Arc<Signed>,
        who: CreateSigners,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Verified, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let weight = limits.weight()?;
        signed
            .signatures()
            .len()
            .checked_mul(66)
            .and_then(|n| n.checked_add(signed.transaction().view().wire_size()))
            .filter(|n| *n <= limits.transaction_bytes)
            .ok_or(Error::Capacity)?;
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
        let execution = parent.information.channel_authentication.clone();
        if genesis != bound.identity.genesis.0 {
            return Err(Error::Genesis);
        }
        let importer = parent
            .importer()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let expected = Arc::downgrade(&importer);
        watch::live(&parent, &expected).map_err(Error::Node)?;
        let database = bound
            .database
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let work = timeout_at(deadline, importer.service_work_wait(weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let pending = work
            .submit(move || {
                if control.check().is_err() {
                    return Err(Error::Timeout);
                }
                let view = database
                    .view()
                    .map_err(|e| Error::Node(watch::Error::Storage(e)))?;
                chain::Verifier {
                    identity: &bound.identity,
                    execution: &execution.execution,
                    block_gas_limit: &execution.gas_limit,
                    limits: limits.execution,
                    control: Some(&control),
                }
                .verify(&view, &signed, who)
                .map_err(Error::Verification)
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        result
    }
    pub async fn submit_channel_signature(
        &self,
        exchange: &mut Exchange,
        tag: SignTag,
        signed: Signed,
        limits: Limits,
        deadline: Instant,
    ) -> Result<(), AsyncError<Error>> {
        let genesis = *exchange.opening().negotiation().chain_hash();
        exchange
            .submit_signature_with(
                tag,
                signed,
                |signed, who| async move {
                    self.authenticate_channel_create(genesis, signed, who, limits, deadline)
                        .await
                        .map(|_| ())
                },
                deadline,
            )
            .await
    }
    pub async fn receive_channel_funding_signed(
        &self,
        exchange: &mut Exchange,
        message: &codec::Signed<'_>,
        mut decode: Decode<'_>,
        limits: Limits,
        deadline: Instant,
    ) -> Result<(), AsyncError<Error>> {
        limits.weight().map_err(AsyncError::Authentication)?;
        decode.transaction.rlp.max_input_bytes = decode
            .transaction
            .rlp
            .max_input_bytes
            .min(limits.transaction_bytes);
        decode.transaction.rlp.max_items = decode.transaction.rlp.max_items.min(8192);
        decode.transaction.rlp.max_depth = decode.transaction.rlp.max_depth.min(64);
        decode.transaction.max_layers = decode.transaction.max_layers.min(64);
        decode.transaction.max_total_bytes = decode.transaction.max_total_bytes.min(16 << 20);
        let genesis = *exchange.opening().negotiation().chain_hash();
        exchange
            .receive_signed_with(
                message,
                |signed, who| async move {
                    self.authenticate_channel_create(genesis, signed, who, limits, deadline)
                        .await
                        .map(|_| ())
                },
                decode,
            )
            .await
    }
}
