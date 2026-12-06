use super::*;
use ae_chain::{account, block::Block};
use ae_codec::api::{self, ApiType};
use ae_mempool::pool as policy;
use ae_storage::{
    pool::{Failure, worker},
    snapshots,
};
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{Id, IdTag, Unsigned};
use num_bigint::{BigInt, Sign};
use std::time::{SystemTime, UNIX_EPOCH};

fn number(n: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, n.as_bytes())
}
fn unsigned(n: BigInt) -> Result<Unsigned, Error> {
    if n.sign() == Sign::Minus {
        return Err(Error::Data("negative fee"));
    }
    Unsigned::from_field_bytes(&n.to_bytes_be().1).map_err(|_| Error::Data("fee"))
}
fn wait<T>(ticket: Result<worker::Ticket<T>, worker::Error>) -> Result<T, Error> {
    ticket
        .and_then(|ticket| ticket.wait_timeout(Duration::from_secs(2)))
        .map_err(Error::Pool)
}
fn admitted<T>(ticket: Result<worker::Ticket<T>, worker::Error>) -> Result<T, Error> {
    let ticket = ticket.map_err(Error::Pool)?;
    loop {
        // A push accepted by the pool has independent commit ownership. A
        // local observation deadline cannot cancel it or permit replay. Keep
        // this same receipt until the pool completes it, including while the
        // enclosing runtime is joining its pool during shutdown.
        match ticket.wait_timeout(Duration::from_millis(50)) {
            Err(worker::Error::Timeout) => (),
            result => return result.map_err(Error::Pool),
        }
    }
}
fn raw_transaction(
    public_key: ae_types::AccountPublicKey,
    height: u64,
    nonce: &Unsigned,
    payload: &[u8],
    fee: Unsigned,
    policy: &crate::configuration::monitor::Policy,
) -> Result<Spend, Error> {
    let mut tx = Spend::new(public_key, Id::new(IdTag::Account, public_key.0))
        .map_err(|_| Error::Data("spend"))?;
    tx.set_amount(policy.amount().map_err(Error::Settings)?);
    tx.set_nonce(nonce.clone());
    tx.set_ttl(policy.ttl().map_err(Error::Settings)?.add(&height.into()));
    tx.set_payload(payload.to_vec());
    tx.set_fee(fee);
    Ok(tx)
}
// Numeric construction is shared with the pinned native trace comparisons.
fn adjust_transaction(
    previous: &Spend,
    height: u64,
    protocol: ae_protocol::Protocol,
    gas_price: &Unsigned,
    policy: &crate::configuration::monitor::Policy,
) -> Result<Spend, Error> {
    let candidate = Transaction::new(TransactionLeaf::Spend(previous.clone()));
    let pricing = candidate.view().pricing(&height.into(), protocol);
    let fee = unsigned(
        pricing
            .minimum_fee
            .max(number(gas_price) * pricing.gas_limit)
            .max(number(&policy.fee().map_err(Error::Settings)?)),
    )?;
    // Fee uses the preceding candidate even if new amount/TTL changes size.
    raw_transaction(
        previous.sender(),
        height,
        previous.nonce(),
        previous.payload(),
        fee,
        policy,
    )
}
#[cfg(test)]
mod tests;
impl Engine {
    fn adjusted_transaction(
        &self,
        previous: &Spend,
        pool: &worker::Client,
        height: u64,
        protocol: ae_protocol::Protocol,
    ) -> Result<Spend, Error> {
        let gas_price =
            wait(pool.bounded_miner_gas_price(ae_storage::pool::MAX_MINER_GAS_PRICE_BYTES))?;
        let policy = self.publisher_policy()?;
        adjust_transaction(previous, height, protocol, &gas_price.value, &policy)
    }

    pub(super) fn publish(&mut self, balance: bool) -> Result<Hash256, Error> {
        self.active()?;
        if self.queue.len() >= 16_384 {
            return Err(Error::Capacity);
        }
        let secret = self.settings.secret.clone().ok_or(Error::NoSigningKey)?;
        let pool = self
            .parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .map(|b| b.client)
            .filter(|p| p.uses_database(&self.database))
            .ok_or(Error::Unavailable)?;
        let view = snapshots::Owner::current(&self.database)
            .and_then(|o| o.view())
            .map_err(|_| Error::Unavailable)?
            .value;
        let top = view.status().tip.ok_or(Error::Unavailable)?;
        let block = view
            .require_block(top)
            .map_err(|_| Error::Data("top block"))?;
        let header = block.header();
        let height = header.common().height;
        let key = match block {
            Block::Key(_) => top,
            Block::Micro(_) => Hash256(header.common().previous_key_hash),
        };
        let protocol = ae_protocol::Protocol::try_from(header.common().version)
            .map_err(|_| Error::Data("protocol"))?;
        if balance {
            match account::repository::Reader::new(
                &view,
                ae_sync::chain::query::accounts::limits(),
                false,
            )
            .and_then(|r| r.account(self.settings.public_key, account::Selection::Current))
            {
                Ok(account) => self
                    .metrics
                    .value("publisher.balance", number(account.balance())),
                Err(_) => self.metrics.value("publisher.balance.not_found", 1),
            }
        }
        // Release the snapshot before waiting for a pool operation, which may
        // need to commit or refresh its own canonical-state view.
        drop(view);
        let nonce = wait(pool.next_nonce(self.settings.public_key))?.unwrap_or_else(|| 0.into());
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Data("clock"))?
            .as_secs();
        let top_kind = if matches!(block, Block::Key(_)) {
            ApiType::KeyBlockHash
        } else {
            ApiType::MicroBlockHash
        };
        let payload = format!(
            "{height}:{}:{}:{seconds}",
            api::encode(ApiType::KeyBlockHash, &key.0),
            api::encode(top_kind, &top.0)
        );
        let initial_policy = self.publisher_policy()?;
        let initial = raw_transaction(
            self.settings.public_key,
            height,
            &nonce,
            payload.as_bytes(),
            1.into(),
            &initial_policy,
        )?;
        let mut tx = self.adjusted_transaction(&initial, &pool, height, protocol)?;
        for _ in 0..5 {
            self.active()?;
            if self
                .parent
                .worker_bindings()
                .and_then(|b| b.admission.current())
                .is_none_or(|b| !pool.same_worker(&b.client))
            {
                return Err(Error::Unavailable);
            }
            let mut message = self.parent.information.network.signing_prefix(false);
            message.extend(tx.encode());
            let signed = Arc::new(SignedTransaction::new(
                Transaction::new(TransactionLeaf::Spend(tx.clone())),
                vec![secret.sign(&message)],
            ));
            #[cfg(feature = "test-support")]
            self.state
                .publication
                .at(test_support::PublicationPoint::BeforeAdmission);
            let ticket = pool.push(signed.clone(), policy::Event::Created, false);
            #[cfg(feature = "test-support")]
            if ticket.is_ok() {
                self.state
                    .publication
                    .at(test_support::PublicationPoint::BeforeReceipt);
            }
            match admitted(ticket) {
                Ok(_) => {
                    let hash = signed.hash();
                    self.metrics.value("publisher.post_tx.success", 1);
                    if let Some(size) = self.queue.insert(height, hash, tx.ttl().clone()) {
                        self.metrics.value("publisher.queue.size", size);
                    }
                    let mut status = self.state.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.submitted = status.submitted.saturating_add(1);
                    status.last_transaction = Some(hash);
                    status.queued = self.queue.len();
                    return Ok(hash);
                }
                Err(Error::Pool(worker::Error::Service(Failure::Policy(
                    policy::Error::TooLowFee | policy::Error::TooLowMinerGasPrice,
                )))) => {
                    // Native post_tx also rebuilds once after the fifth fee
                    // rejection, then reports exhaustion without a sixth push.
                    tx = self.adjusted_transaction(&tx, &pool, height, protocol)?;
                }
                Err(error) => {
                    if let Error::Pool(worker::Error::Service(Failure::Policy(reason))) = &error {
                        let suffix = match reason {
                            policy::Error::NonceTooLow => "nonce_too_low",
                            policy::Error::NonceTooHigh => "nonce_too_high",
                            _ => "error",
                        };
                        self.metrics
                            .value(&format!("publisher.post_tx.{suffix}"), 1);
                    }
                    return Err(error);
                }
            }
        }
        self.metrics.value("publisher.post_tx.max_adjustment", 1);
        Err(Error::MaximumFeeAdjustments)
    }
}
