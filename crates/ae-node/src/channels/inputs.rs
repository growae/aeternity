// Real node inputs for aesc_fsm create_tx_for_signing, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use super::{updates, watch};
use crate::runtime;
use ae_chain::{channel::preparation, repository::point};
use ae_channels::{funding, noise::Role, opening::Accepted};
use ae_mempool::pool::accounts::{Limits as PoolLimits, Strategy};
use ae_storage::pool::worker;
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Timeout,
    Configuration,
    Genesis,
    UnavailableHeight,
    Node(watch::Error),
    Read(preparation::Error),
    Pin(funding::pin::Error),
    Pool(worker::Error),
    Create(funding::Error),
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub pool: PoolLimits,
    pub create: funding::Limits,
}
impl Default for Limits {
    fn default() -> Self {
        let mut reads = point::Limits {
            read_bytes: 16 << 20,
            reads: 512,
            node_bytes: 1 << 20,
            value_bytes: 1 << 20,
            ..Default::default()
        };
        reads.rlp.max_input_bytes = 1 << 20;
        reads.rlp.max_items = 8192;
        Self {
            reads,
            pool: PoolLimits::default(),
            create: funding::Limits::default(),
        }
    }
}
impl Limits {
    fn weight(self) -> Result<usize, Error> {
        let weight = self
            .reads
            .read_bytes
            .checked_add(self.reads.value_bytes)
            .and_then(|n| n.checked_add(self.reads.rlp.max_items.checked_mul(128)?))
            .filter(|n| *n > 0 && *n <= 64 << 20)
            .ok_or(Error::Configuration)?;
        if self.reads.reads > 4096
            || self.reads.rlp.max_depth > 128
            || self.pool.bytes > 16 << 20
            || self.pool.items > 100_000
            || self.create.integer_bytes > 4096
            || self.create.transaction_bytes > 1 << 20
        {
            return Err(Error::Configuration);
        }
        Ok(weight)
    }
}
struct Captured {
    current: preparation::Block,
    pinned: preparation::Block,
    nonce: Option<funding::NextNonce>,
    onchain_round: Option<Unsigned>,
    hash: Hash256,
}
pub(super) struct Capture {
    pub genesis: [u8; 32],
    pub owner: AccountPublicKey,
    pub need_nonce: bool,
    pub need_price: bool,
    pub block: updates::Block,
    pub channel: Option<[u8; 32]>,
}
pub(super) struct Inputs {
    pub current_hash: Hash256,
    pub context: funding::Context,
    pub nonce: Option<funding::NextNonce>,
    pub onchain_round: Option<Unsigned>,
}

impl runtime::Handle {
    pub(super) async fn channel_account_exists(
        &self,
        genesis: [u8; 32],
        account: AccountPublicKey,
        limits: Limits,
        deadline: Instant,
    ) -> Result<bool, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let weight = limits.weight()?;
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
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
        let pending = work
            .submit(move || {
                let view = database
                    .view()
                    .map_err(|e| Error::Node(watch::Error::Storage(e)))?;
                if view.identity() != &bound.identity {
                    return Err(Error::Node(watch::Error::Unavailable));
                }
                match preparation::Reader::new(&view, limits.reads)
                    .map_err(Error::Read)?
                    .account(account)
                {
                    Ok(_) => Ok(true),
                    Err(preparation::Error::Account(ae_chain::account::Error::AccountNotFound)) => {
                        Ok(false)
                    }
                    Err(error) => Err(Error::Read(error)),
                }
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let exists = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))??;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        Ok(exists)
    }
    pub async fn prepare_channel_create(
        &self,
        opening: &Accepted,
        options: &funding::Options,
        policy: &funding::pin::Policy,
        limits: Limits,
        deadline: Instant,
    ) -> Result<funding::CreateRequest, Error> {
        self.prepare_channel_create_raw(
            opening,
            &funding::RawOptions::from(options),
            policy,
            limits,
            deadline,
        )
        .await
    }
    pub async fn prepare_channel_create_raw(
        &self,
        opening: &Accepted,
        options: &funding::RawOptions,
        policy: &funding::pin::Policy,
        limits: Limits,
        deadline: Instant,
    ) -> Result<funding::CreateRequest, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if opening.role() != Role::Initiator {
            return Err(Error::Create(funding::Error::WrongRole));
        }
        let captured = self
            .capture_channel_inputs(
                Capture {
                    genesis: *opening.negotiation().chain_hash(),
                    owner: AccountPublicKey(opening.negotiation().parameters().initiator),
                    need_nonce: options.nonce.is_none(),
                    need_price: options.gas_price.is_none()
                        && options.fee.as_ref().is_none_or(|fee| *fee != 0.into()),
                    block: updates::Block::Policy(policy.clone()),
                    channel: None,
                },
                limits,
                deadline,
            )
            .await?;
        opening
            .create_raw_request(
                options,
                &captured.context,
                |_| captured.nonce.ok_or(funding::Error::NonceUnavailable),
                limits.create,
            )
            .map_err(Error::Create)
    }
    pub(super) async fn capture_channel_inputs(
        &self,
        input: Capture,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Inputs, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let weight = limits.weight()?;
        if let updates::Block::Policy(policy) = &input.block {
            policy.normalize().map_err(Error::Pin)?;
        }
        let parent = self.clone().without_http();
        let bound = parent.information.channel_watches.clone();
        if input.genesis != bound.identity.genesis.0 {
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
        let owner = input.owner;
        let need_nonce = input.need_nonce;
        let need_price = input.need_price;
        let work = timeout_at(deadline, importer.service_work_wait(weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let pending = work
            .submit(move || {
                let view = database
                    .view()
                    .map_err(|e| Error::Node(watch::Error::Storage(e)))?;
                if view.identity() != &bound.identity {
                    return Err(Error::Node(watch::Error::Unavailable));
                }
                let reader = preparation::Reader::new(&view, limits.reads).map_err(Error::Read)?;
                let current = reader.current().map_err(Error::Read)?;
                let (pinned, hash) = match input.block {
                    updates::Block::Policy(policy) => {
                        let selected = policy
                            .height(&current.height.into())
                            .map_err(Error::Pin)?
                            .to_u64()
                            .map_err(|_| Error::UnavailableHeight)?;
                        let pinned = reader.pinned(selected).map_err(Error::Read)?;
                        (pinned, pinned.hash)
                    }
                    updates::Block::Hash(hash) => (
                        reader
                            .at(if hash == Hash256::ZERO {
                                current.hash
                            } else {
                                hash
                            })
                            .map_err(Error::Read)?,
                        hash,
                    ),
                };
                let onchain_round = match input.channel {
                    Some(channel) => reader
                        .channel(channel)
                        .map_err(Error::Read)?
                        .map(|c| c.round),
                    None => None,
                };
                let nonce = if need_nonce {
                    let account = reader.account(owner).map_err(Error::Read)?;
                    Some(if account.authorization().is_some() {
                        funding::NextNonce::Generalized
                    } else {
                        funding::NextNonce::Basic(account.nonce().clone())
                    })
                } else {
                    None
                };
                Ok(Captured {
                    current,
                    pinned,
                    nonce,
                    onchain_round,
                    hash,
                })
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let captured = timeout_at(deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))??;
        watch::live(&parent, &expected).map_err(Error::Node)?;

        let need_pool_nonce = matches!(&captured.nonce, Some(funding::NextNonce::Basic(_)));
        let mut nonce = captured.nonce;
        let mut price: Unsigned = 0.into();
        if need_price || need_pool_nonce {
            let pool = parent
                .worker_bindings()
                .and_then(|b| b.admission.current())
                .ok_or(Error::Node(watch::Error::Unavailable))?
                .client;
            let same = || {
                watch::live(&parent, &expected).map_err(Error::Node)?;
                if parent
                    .worker_bindings()
                    .and_then(|b| b.admission.current())
                    .is_none_or(|p| !p.client.same_worker(&pool))
                {
                    return Err(Error::Node(watch::Error::Unavailable));
                }
                Ok(())
            };
            if let Some(funding::NextNonce::Basic(state)) = nonce {
                let pending = pool
                    .account_nonce(owner, state, Strategy::Max, limits.pool)
                    .map_err(Error::Pool)?;
                nonce = Some(funding::NextNonce::Basic(
                    timeout_at(deadline, pending)
                        .await
                        .map_err(|_| Error::Timeout)?
                        .map_err(Error::Pool)?
                        .value,
                ));
                same()?;
            }
            if need_price {
                price = timeout_at(
                    deadline,
                    pool.bounded_miner_gas_price(limits.create.integer_bytes)
                        .map_err(Error::Pool)?,
                )
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(Error::Pool)?
                .value;
                same()?;
            }
        }
        watch::live(&parent, &expected).map_err(Error::Node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        Ok(Inputs {
            current_hash: captured.current.hash,
            context: funding::Context {
                current_height: captured.current.height.into(),
                current_protocol: captured.current.protocol,
                pinned_height: captured.pinned.height.into(),
                pinned_protocol: captured.pinned.protocol,
                block_hash: captured.hash.0,
                minimum_miner_gas_price: price,
            },
            nonce,
            onchain_round: captured.onchain_round,
        })
    }
}
