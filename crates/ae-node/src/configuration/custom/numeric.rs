// Adapted from Jesse. Copyright 2012- Klarna AB; Copyright 2015- AUTHORS.
// Apache-2.0: LICENSE-APACHE-2.0. Modified: exact binary-rational comparison
// and a shared bounded-work counter; no native floating-integer coercion loss.
use super::{Evaluator, Failure, Result, require};
use num_bigint::BigInt;
use num_traits::{FromPrimitive, ToPrimitive};
use serde_json::Value;
use std::cmp::Ordering;

pub(super) fn integer(value: &Value) -> bool {
    value
        .as_number()
        .is_some_and(|n| !n.as_str().contains(['.', 'e', 'E']))
}
fn parts(value: &Value) -> Result<(BigInt, i32)> {
    let number = value.as_number().ok_or(Failure::Crash)?;
    if integer(value) {
        return Ok((number.as_str().parse().map_err(|_| Failure::Crash)?, 0));
    }
    let f = number
        .as_f64()
        .filter(|f| f.is_finite())
        .ok_or(Failure::Crash)?;
    let bits = f.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i32;
    let mantissa = (bits & ((1 << 52) - 1)) | if exponent == 0 { 0 } else { 1 << 52 };
    let sign = if bits >> 63 == 0 { 1 } else { -1 };
    Ok((
        BigInt::from(mantissa) * sign,
        if exponent == 0 {
            -1074
        } else {
            exponent - 1075
        },
    ))
}
pub(super) fn compare(left: &Value, right: &Value) -> Result<Ordering> {
    // Erlang term ordering puts numbers below every nonnumeric JSON term.
    if !right.is_number() {
        return Ok(Ordering::Less);
    }
    let (a, ae) = parts(left)?;
    let (b, be) = parts(right)?;
    let e = ae.min(be);
    Ok((a << (ae - e) as usize).cmp(&(b << (be - e) as usize)))
}
fn float(value: &Value) -> Result<f64> {
    let f = if integer(value) {
        let (n, _) = parts(value)?;
        n.to_f64()
    } else {
        value.as_f64()
    };
    f.filter(|v| v.is_finite()).ok_or(Failure::Crash)
}
impl Evaluator<'_> {
    pub(super) fn bound(
        &mut self,
        left: &Value,
        right: &Value,
        min: bool,
        exclusive: bool,
    ) -> Result {
        self.charge(
            left.as_number().map_or(1, |n| n.as_str().len())
                + right.as_number().map_or(1, |n| n.as_str().len()),
        )?;
        let order = compare(left, right)?;
        require(if min {
            order.is_gt() || !exclusive && order.is_eq()
        } else {
            order.is_lt() || !exclusive && order.is_eq()
        })
    }
    pub(super) fn multiple(&mut self, value: &Value, divisor: &Value, positive: bool) -> Result {
        self.charge(
            value.as_number().map_or(1, |n| n.as_str().len())
                + divisor.as_number().map_or(1, |n| n.as_str().len()),
        )?;
        if positive
            && (!divisor.is_number() || compare(divisor, &Value::from(0))? != Ordering::Greater)
        {
            return Err(Failure::Invalid);
        }
        let d = float(divisor)?;
        let v = float(value)?;
        if d == 0.0 {
            if !positive && integer(divisor) {
                return Err(Failure::Rejected);
            }
            return Err(Failure::Crash);
        }
        let quotient = v / d;
        if !quotient.is_finite() {
            return Err(Failure::Crash);
        }
        // Native trunc produces an arbitrary integer before subtraction.
        let truncated = BigInt::from_f64(quotient)
            .and_then(|n| n.to_f64())
            .ok_or(Failure::Crash)?;
        let remainder = (quotient - truncated) * d;
        if !remainder.is_finite() {
            return Err(Failure::Crash);
        }
        require(remainder == 0.0)
    }
    pub(super) fn equal(&mut self, left: &Value, right: &Value) -> Result<bool> {
        self.charge(1)?;
        Ok(match (left, right) {
            (Value::Number(a), Value::Number(b)) => {
                self.charge(a.as_str().len() + b.as_str().len())?;
                compare(left, right)?.is_eq()
            }
            (Value::String(a), Value::String(b)) => {
                self.charge(a.len().min(b.len()))?;
                a == b
            }
            (Value::Array(a), Value::Array(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (x, y) in a.iter().zip(b) {
                    if !self.equal(x, y)? {
                        return Ok(false);
                    }
                }
                true
            }
            (Value::Object(a), Value::Object(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (key, x) in a {
                    self.charge(key.len())?;
                    let Some(y) = b.get(key) else {
                        return Ok(false);
                    };
                    if !self.equal(x, y)? {
                        return Ok(false);
                    }
                }
                true
            }
            _ => left == right,
        })
    }
    fn normalizable(&mut self, value: &Value) -> Result {
        self.charge(1)?;
        match value {
            Value::Number(n) => {
                self.charge(n.as_str().len())?;
                float(value)?;
            }
            Value::Array(a) => {
                for v in a {
                    self.normalizable(v)?;
                }
            }
            Value::Object(o) => {
                for v in o.values() {
                    self.normalizable(v)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
    pub(super) fn unique(&mut self, values: &[Value], spec: &Value) -> Result {
        if spec == &Value::Bool(false) {
            return Ok(());
        }
        if spec != &Value::Bool(true) {
            return Err(Failure::Crash);
        }
        if values.len() < 2 {
            return Ok(());
        }
        for v in values {
            self.normalizable(v)?;
        }
        for (index, value) in values.iter().enumerate() {
            for other in &values[index + 1..] {
                require(!self.equal(value, other)?)?;
            }
        }
        Ok(())
    }
}
