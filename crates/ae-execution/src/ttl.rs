// aetx_utils:check_ttl/2 and aetx:ttl/1, aeternity fa2a6d7.
// Copyright (c) 2017, Aeternity Anstalt. ISC notice in repository LICENSE.
use super::{Error, Unsigned};

// The standalone utility compares two literal nonnegative integers.
pub fn check_ttl(ttl: &Unsigned, height: &Unsigned) -> Result<(), Error> {
    if ttl < height {
        Err(Error::TtlExpired)
    } else {
        Ok(())
    }
}

// In a transaction, the wire value zero represents max_ttl.
pub(super) fn check_transaction(ttl: &Unsigned, height: u64) -> Result<(), Error> {
    if ttl == &0.into() {
        return Ok(());
    }
    check_ttl(ttl, &height.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_ttl_matches_original_inclusive_bounds_at_arbitrary_precision() {
        let two_to_64 = Unsigned::from(u64::MAX).add(&1.into());
        let two_to_256 = Unsigned::from_field_bytes(&[&[1][..], &[0; 32]].concat()).unwrap();
        // All 100 pairs in ascending order, as in the original utility capture.
        let values = [
            0.into(),
            1.into(),
            2.into(),
            3.into(),
            u64::from(u32::MAX).into(),
            (1u64 << 32).into(),
            u64::MAX.into(),
            two_to_64,
            two_to_256.clone(),
            two_to_256.add(&1.into()),
        ];
        for (i, ttl) in values.iter().enumerate() {
            for (j, height) in values.iter().enumerate() {
                let expected = if i < j {
                    Err(Error::TtlExpired)
                } else {
                    Ok(())
                };
                assert_eq!(check_ttl(ttl, height), expected, "{i}, {j}");
            }
        }
    }

    #[test]
    fn transaction_zero_is_unbounded_and_positive_ttl_is_inclusive() {
        for height in [0, 1, 2, u64::MAX] {
            assert_eq!(check_transaction(&0.into(), height), Ok(()));
        }
        assert_eq!(check_ttl(&0.into(), &1.into()), Err(Error::TtlExpired));
        assert_eq!(check_transaction(&1.into(), 1), Ok(()));
        assert_eq!(check_transaction(&1.into(), 2), Err(Error::TtlExpired));
        assert_eq!(check_transaction(&u64::MAX.into(), u64::MAX), Ok(()));
    }
}
