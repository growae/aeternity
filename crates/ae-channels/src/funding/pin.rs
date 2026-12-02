// aesc_fsm check_block_hash_deltas / pick_hash, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use ae_types::Unsigned;
use num_bigint::{BigInt, Sign};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    pub not_older_than: Unsigned,
    pub not_newer_than: Unsigned,
    pub pick: BigInt,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    fn unsigned(v: &Value) -> Unsigned {
        Unsigned::from_decimal(&v.to_string()).unwrap()
    }
    fn policy(v: &Value) -> Policy {
        Policy {
            not_older_than: unsigned(&v["not_older_than"]),
            not_newer_than: unsigned(&v["not_newer_than"]),
            pick: v["pick"].to_string().parse().unwrap(),
        }
    }
    #[test]
    fn native_integer_delta_fallback_and_selected_heights_match() {
        let native: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/erlang_channel_pin.json"))
                .unwrap();
        for row in native["pin"].as_array().unwrap() {
            let input = policy(&row["input"]);
            assert_eq!(
                input.normalize().unwrap(),
                policy(&row["normalized"]),
                "{row}"
            );
            assert_eq!(
                input.height(&unsigned(&row["height"])).unwrap(),
                unsigned(&row["selected"]),
                "{row}"
            );
        }
    }
    #[test]
    fn pin_integer_credit_is_checked_before_native_fallback() {
        let policy = Policy {
            pick: BigInt::from(1) << 32768,
            ..Default::default()
        };
        assert_eq!(policy.normalize(), Err(Error::Capacity));
    }
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            not_older_than: 10.into(),
            not_newer_than: 0.into(),
            pick: 0.into(),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
}
impl Policy {
    pub fn normalize(&self) -> Result<Self, Error> {
        if self.not_older_than.as_bytes().len() > 4096
            || self.not_newer_than.as_bytes().len() > 4096
            || self.pick.bits() > 4096 * 8
        {
            return Err(Error::Capacity);
        }
        if super::number(&self.not_older_than) < super::number(&self.not_newer_than) + &self.pick {
            Ok(Self::default())
        } else {
            Ok(self.clone())
        }
    }
    pub fn height(&self, current: &Unsigned) -> Result<Unsigned, Error> {
        if current.as_bytes().len() > 4096 {
            return Err(Error::Capacity);
        }
        let policy = self.normalize()?;
        let newer = super::number(&policy.not_newer_than);
        let older = super::number(&policy.not_older_than);
        let offset = older.min(&newer + policy.pick);
        let selected = (super::number(current) - newer - offset).max(BigInt::from(0));
        let (sign, bytes) = selected.to_bytes_be();
        debug_assert!(sign != Sign::Minus);
        Ok(Unsigned::from_field_bytes(&bytes).expect("nonnegative canonical height"))
    }
}
