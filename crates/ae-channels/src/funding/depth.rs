// aesc_fsm:min_depth/3, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use crate::opening::{Depth, Strategy};
use ae_types::Unsigned;
use num_bigint::BigUint;
use num_traits::{FromPrimitive, ToPrimitive};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Arithmetic,
}

fn float(n: &Unsigned) -> Result<f64, Error> {
    BigUint::from_bytes_be(n.as_bytes())
        .to_f64()
        .filter(|n| n.is_finite())
        .ok_or(Error::Arithmetic)
}

// These are native floating-point operations, not an integer nth-root policy.
// The outer transaction fee is supplied, including the outer GA fee when used.
pub fn minimum(
    depth: &Depth,
    fee: &Unsigned,
    minimum_miner_gas_price: &Unsigned,
) -> Result<Unsigned, Error> {
    if depth.value.as_bytes().len() > 4096 {
        return Err(Error::Capacity);
    }
    if depth.strategy == Strategy::Plain {
        return Ok(depth.value.clone());
    }
    if fee.as_bytes().len() > 4096 || minimum_miner_gas_price.as_bytes().len() > 4096 {
        return Err(Error::Capacity);
    }
    let coefficient = float(fee)? / float(minimum_miner_gas_price)?;
    if !coefficient.is_finite() {
        return Err(Error::Arithmetic);
    }
    // Native evaluates the division even when the factor is zero.
    if depth.value == 0.into() {
        return Ok(1.into());
    }
    let result = coefficient.powf(1.0 / float(&depth.value)?).ceil();
    let integer = BigUint::from_f64(result).ok_or(Error::Arithmetic)?;
    Ok(Unsigned::from_field_bytes(&integer.to_bytes_be()).expect("canonical unsigned integer"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    fn unsigned(v: &Value) -> Unsigned {
        Unsigned::from_field_bytes(&v.to_string().parse::<BigUint>().unwrap().to_bytes_be())
            .unwrap()
    }
    #[test]
    fn original_floating_depth_and_native_arithmetic_failures_match() {
        let native: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_channel_funding_runtime.json"
        ))
        .unwrap();
        for row in native["depth"].as_array().unwrap() {
            let depth = Depth {
                strategy: if row["strategy"] == "plain" {
                    Strategy::Plain
                } else {
                    Strategy::TxFee
                },
                value: unsigned(&row["factor"]),
            };
            let actual = minimum(&depth, &unsigned(&row["fee"]), &unsigned(&row["price"]));
            if row["result"]["error"] == "badarith" {
                assert_eq!(actual, Err(Error::Arithmetic), "{row}");
            } else {
                assert_eq!(actual, Ok(unsigned(&row["result"]["ok"])), "{row}");
            }
        }
    }
    #[test]
    fn operational_limit_does_not_change_plain_strategy_inputs() {
        let huge = Unsigned::from_field_bytes(&vec![1; 4097]).unwrap();
        assert_eq!(
            minimum(
                &Depth {
                    strategy: Strategy::Plain,
                    value: 4.into()
                },
                &huge,
                &huge
            ),
            Ok(4.into())
        );
        assert_eq!(
            minimum(
                &Depth {
                    strategy: Strategy::TxFee,
                    value: 0.into()
                },
                &huge,
                &1.into()
            ),
            Err(Error::Capacity)
        );
    }
}
