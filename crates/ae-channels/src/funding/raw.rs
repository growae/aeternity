use super::*;

// Startup values remain signed until native transaction construction/pricing.
// These are operational inputs, not a way to encode negative canonical fields.
#[derive(Debug, Clone, Default)]
pub struct RawOptions {
    pub nonce: Option<BigInt>,
    pub fee: Option<BigInt>,
    pub gas_price: Option<BigInt>,
}
impl From<&Options> for RawOptions {
    fn from(value: &Options) -> Self {
        Self {
            nonce: value.nonce.as_ref().map(number),
            fee: value.fee.as_ref().map(number),
            gas_price: value.gas_price.as_ref().map(number),
        }
    }
}
pub(crate) fn check(value: &BigInt, limits: Limits) -> Result<(), Error> {
    if value.bits().div_ceil(8) > limits.integer_bytes as u64 {
        Err(Error::Capacity)
    } else {
        Ok(())
    }
}
pub(crate) fn unsigned(value: &BigInt, field: &'static str) -> Result<Unsigned, Error> {
    if value.sign() == Sign::Minus {
        return Err(Error::IllegalInteger {
            field,
            value: value.clone(),
        });
    }
    Ok(Unsigned::from_field_bytes(&value.to_bytes_be().1).expect("nonnegative canonical integer"))
}
pub(crate) fn priced(
    options: &RawOptions,
    context: &Context,
    limits: Limits,
    build: impl Fn(BigInt) -> Result<Transaction, Error>,
) -> Result<Transaction, Error> {
    let tx = price(options, context, limits, build)?;
    check_fee(&tx, context)?;
    Ok(tx)
}
// Mutual close prices the original balances, deducts the resulting fee, then
// checks the minimum against the smaller final transaction.
pub(crate) fn price(
    options: &RawOptions,
    context: &Context,
    limits: Limits,
    build: impl Fn(BigInt) -> Result<Transaction, Error>,
) -> Result<Transaction, Error> {
    let preset = options
        .fee
        .as_ref()
        .map(|fee| {
            check(fee, limits)?;
            build(fee.clone())
        })
        .transpose()?;
    let transaction = match (preset, options.gas_price.as_ref()) {
        (Some(tx), None) => tx,
        (preset, _) => {
            let price = match &options.gas_price {
                Some(price) => {
                    check(price, limits)?;
                    price.clone()
                }
                None => number(&context.minimum_miner_gas_price)
                    .max(context.current_protocol.minimum_gas_price().into()),
            };
            check(&price, limits)?;
            let mut fee = BigInt::from(0);
            let mut minimum = None;
            for _ in 0..5 {
                let tx = build(fee)?;
                let min_fee = tx
                    .view()
                    .pricing(&context.current_height, context.current_protocol)
                    .fee_gas
                    * &price;
                if min_fee <= number(tx.view().fee()) {
                    minimum = Some(tx);
                    break;
                }
                fee = min_fee;
            }
            let minimum = minimum.ok_or(Error::CouldNotComputeFee)?;
            match preset {
                Some(tx) if tx.view().fee() > minimum.view().fee() => tx,
                _ => minimum,
            }
        }
    };
    Ok(transaction)
}

#[cfg(test)]
mod tests;
