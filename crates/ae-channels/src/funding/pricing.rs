// Staged aesc_fsm new_onchain_tx_ pricing for plain channel transactions.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;

pub enum Progress {
    Complete(Box<Transaction>),
    Price(Box<Pricing>),
}
pub struct Pricing {
    candidate: Transaction,
    preset: Option<Transaction>,
    gas_price: Option<BigInt>,
    context: Context,
    limits: Limits,
    remaining: u8,
}

pub(crate) fn prepare(
    options: &RawOptions,
    context: &Context,
    limits: Limits,
    mut build: impl FnMut(BigInt) -> Result<Transaction, Error>,
) -> Result<Progress, Error> {
    let preset = options
        .fee
        .as_ref()
        .map(|fee| {
            raw::check(fee, limits)?;
            build(fee.clone())
        })
        .transpose()?;
    if options.gas_price.is_none()
        && let Some(tx) = preset
    {
        return Ok(Progress::Complete(Box::new(tx)));
    }
    // Native constructs before min_tx_fee, whose default pool read is eager
    // even when gas_price was supplied. Never inspect price before this point.
    let candidate = build(0.into())?;
    Ok(Progress::Price(Box::new(Pricing {
        candidate,
        preset,
        gas_price: options.gas_price.clone(),
        context: context.clone(),
        limits,
        remaining: 5,
    })))
}
impl Pricing {
    pub fn resume(self, pool_price: &Unsigned) -> Result<Progress, Error> {
        let height = self.context.current_height.clone();
        let protocol = self.context.current_protocol;
        self.resume_at(pool_price, &height, protocol)
    }
    // min_tx_fee observes the top header anew for each constructed candidate,
    // before reading the pool. A fixed-context caller can still use resume.
    pub fn resume_at(
        mut self,
        pool_price: &Unsigned,
        height: &Unsigned,
        protocol: Protocol,
    ) -> Result<Progress, Error> {
        self.limits.check(height)?;
        let price = self
            .gas_price
            .clone()
            .unwrap_or_else(|| number(pool_price).max(protocol.minimum_gas_price().into()));
        raw::check(&price, self.limits)?;
        let fee = self.candidate.view().pricing(height, protocol).fee_gas * price;
        if fee <= number(self.candidate.view().fee()) {
            return Ok(Progress::Complete(Box::new(match self.preset {
                Some(tx) if tx.view().fee() > self.candidate.view().fee() => tx,
                _ => self.candidate,
            })));
        }
        if self.remaining == 1 {
            return Err(Error::CouldNotComputeFee);
        }
        self.remaining -= 1;
        raw::check(&fee, self.limits)?;
        let TransactionLeaf::Channel(old) = self.candidate.leaf() else {
            return Err(Error::WrongPhase);
        };
        // These constructors change only fee between iterations. Force progress
        // executes its original call again through a separate preparation path.
        let tx = ChannelTransaction::new(
            old.operation().clone(),
            old.nonce().clone(),
            raw::unsigned(&fee, "fee")?,
            old.ttl().clone(),
            Default::default(),
        )
        .map_err(Error::Transaction)?;
        if tx.wire_size() > self.limits.transaction_bytes {
            return Err(Error::Capacity);
        }
        self.candidate = Transaction::new(TransactionLeaf::Channel(Box::new(tx)));
        Ok(Progress::Price(Box::new(self)))
    }
}
pub fn resolve(mut progress: Progress, pool_price: &Unsigned) -> Result<Transaction, Error> {
    loop {
        progress = match progress {
            Progress::Complete(tx) => return Ok(*tx),
            Progress::Price(pricing) => pricing.resume(pool_price)?,
        };
    }
}

#[cfg(test)]
mod tests;
