use super::*;
use ae_protocol::Protocol;

#[cfg(test)]
mod tests;

pub enum Progress {
    Build(Box<Build>),
    Price(Box<Price>),
    Complete(Box<Signed>),
}
struct Engine {
    nonce: BigInt,
    preset: Option<Transaction>,
    context: funding::Context,
    limits: funding::Limits,
}
pub struct Build {
    engine: Engine,
    fee: BigInt,
    // A supplied fee is constructed first, before the minimum-fee loop.
    preset: bool,
    remaining: u8,
}
pub struct Price {
    engine: Engine,
    candidate: Transaction,
    gas_price: Unsigned,
    remaining: u8,
}
pub fn start(
    options: &RawOptions,
    context: &funding::Context,
    account: AccountPublicKey,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Progress, Error> {
    crate::unilateral::ttl::resolve(options.defaults(limits)?, &context.current_height)?;
    let nonce = match &options.nonce {
        Some(n) => n.clone(),
        None => match next_nonce(account)? {
            funding::NextNonce::Basic(n) => number(&n),
            funding::NextNonce::Generalized => 0.into(),
        },
    };
    funding::raw::check(&nonce, limits)?;
    Ok(Progress::Build(Box::new(Build {
        engine: Engine {
            nonce,
            preset: None,
            context: context.clone(),
            limits,
        },
        fee: options.fee.clone().unwrap_or_else(|| 0.into()),
        preset: options.fee.is_some(),
        remaining: 5,
    })))
}
impl Build {
    // The owner executes the original call on fresh top state and obtains the
    // current on-chain channel round for every Build, including the preset.
    pub fn complete(mut self, input: Input<'_>) -> Result<Progress, Error> {
        let (candidate, gas_price) =
            construct(input, &self.engine.nonce, &self.fee, self.engine.limits)?;
        if self.preset {
            self.engine.preset = Some(candidate);
            self.preset = false;
            self.fee = 0.into();
            return Ok(Progress::Build(Box::new(self)));
        }
        Ok(Progress::Price(Box::new(Price {
            engine: self.engine,
            candidate,
            gas_price,
            remaining: self.remaining,
        })))
    }
}
impl Price {
    // Native min_tx_fee reads current height/protocol before its eager pool
    // lookup; create_with_minimum_fee reads protocol again afterwards for the
    // pinned-height fee-gas divisor. The explicit call gas price wins the pool
    // value, but the owner must still perform that fallible pool lookup.
    pub fn resume(
        self,
        height: &Unsigned,
        protocol: Protocol,
        division_protocol: Protocol,
    ) -> Result<Progress, Error> {
        let minimum =
            self.candidate.view().pricing(height, protocol).fee_gas * number(&self.gas_price);
        let pinned_gas = self
            .candidate
            .view()
            .pricing(&self.engine.context.pinned_height, division_protocol)
            .fee_gas;
        if pinned_gas <= BigInt::from(0) {
            return Err(funding::Error::CouldNotComputeFee.into());
        }
        if minimum <= number(self.candidate.view().fee())
            && number(&self.gas_price) >= &minimum / pinned_gas
        {
            let transaction = match self.engine.preset {
                Some(tx) if tx.view().fee() > self.candidate.view().fee() => tx,
                _ => self.candidate,
            };
            funding::check_fee(&transaction, &self.engine.context)?;
            let signed = Signed::new(transaction, vec![]);
            if signed.encode().len() > self.engine.limits.transaction_bytes {
                return Err(funding::Error::Capacity.into());
            }
            return Ok(Progress::Complete(Box::new(signed)));
        }
        if self.remaining == 1 || minimum.sign() == Sign::Minus {
            return Err(funding::Error::CouldNotComputeFee.into());
        }
        // Native writes a bumped `update`, but mk_force_progress_tx rebuilds
        // from the original call options. Request another execution unchanged.
        // If only the gas-price check failed, native retains the existing fee.
        let fee = minimum.max(number(self.candidate.view().fee()));
        Ok(Progress::Build(Box::new(Build {
            engine: self.engine,
            fee,
            preset: false,
            remaining: self.remaining - 1,
        })))
    }
}
