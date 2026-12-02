// Node-owned preparation for deposits and withdrawals; no state mutation or push.
use super::{execution, inputs, unilateral, updates, watch};
use crate::runtime;
pub use ae_channels::adjustment::{Kind, Options, Ttl};
use ae_channels::{adjustment as core, funding, signing};
use ae_execution::channels::state::State;
use ae_tx::channels::Update;
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Clone)]
pub struct Input {
    pub kind: Kind,
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub amount: Unsigned,
    pub metadata: Arc<[Vec<u8>]>,
    pub state: Arc<State>,
    pub reserve: Unsigned,
    pub options: Options,
    pub block: updates::Block,
}
#[derive(Clone)]
pub struct Command {
    pub kind: Kind,
    pub account: Option<AccountPublicKey>,
    pub amount: Unsigned,
    pub metadata: Arc<[Vec<u8>]>,
    pub options: Options,
    pub block: updates::Block,
}
#[derive(Debug)]
pub enum Error {
    UnknownRequest,
    ConflictingAccount,
    Capacity,
    Timeout,
    Inputs(inputs::Error),
    Execution(Box<updates::Error>),
    Prepare(core::Error),
    Signing(signing::Error),
    Node(watch::Error),
}
impl runtime::Handle {
    pub async fn prepare_channel_adjustment(
        &self,
        genesis: [u8; 32],
        input: Input,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<Arc<signing::Request>, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if !unilateral::bounded(&input.options)
            || input.amount.as_bytes().len() > 4096
            || input.reserve.as_bytes().len() > 4096
            || input.metadata.len() > 1023
        {
            return Err(Error::Capacity);
        }
        let mut weight = input
            .amount
            .as_bytes()
            .len()
            .saturating_add(input.reserve.as_bytes().len())
            .saturating_add(std::mem::size_of::<Update>());
        for data in input.metadata.iter() {
            weight = weight
                .saturating_add(data.len())
                .saturating_add(std::mem::size_of::<Update>());
        }
        if weight > limits.transaction.rlp.max_input_bytes.min(1 << 20) {
            return Err(Error::Capacity);
        }
        execution::weight(limits).map_err(|_| Error::Capacity)?;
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
                Default::default(),
                deadline,
            )
            .await
            .map_err(Error::Inputs)?;
        let mut changes = Vec::with_capacity(input.metadata.len() + 1);
        changes.push(input.kind.update(input.account, input.amount.clone()));
        changes.extend(
            input
                .metadata
                .iter()
                .map(|data| Update::Meta { data: data.clone() }),
        );
        let changes: Arc<[Update]> = changes.into();
        let block = Hash256(captured.context.block_hash);
        // Resolve the zero/top sentinel once, so execution uses the same block
        // whose height/protocol were captured for pricing and the final fee check.
        let pinned = if block == Hash256::ZERO {
            captured.current_hash
        } else {
            block
        };
        let executed = parent
            .execute_channel_update(
                genesis,
                updates::Input {
                    state: input.state,
                    updates: changes.clone(),
                    channel: input.channel,
                    reserve: input.reserve,
                    block: updates::Block::Hash(pinned),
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
                let prepared = core::prepare(
                    core::Input {
                        kind: input.kind,
                        channel: input.channel,
                        account: input.account,
                        amount: &input.amount,
                        candidate: &candidate,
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
                    input.kind.tag(),
                    &prepared.signed,
                    &changes,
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
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        result
    }
}
