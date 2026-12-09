use super::*;
#[test]
fn captured_positive_quotas_clamp_exactly_without_losing_legacy_zero() {
    for (value, expected) in [
        (BigInt::from(1), [0, 1, 1]),
        (2.into(), [0, 1, 2]),
        (BigInt::from(1) << 256usize, [0, 1, 3]),
    ] {
        let quota = Selection::captured(value).unwrap();
        assert_eq!(
            [quota.count_for(0), quota.count_for(1), quota.count_for(3)],
            expected
        );
        assert!(!quota.is_legacy_zero());
    }
    for n in [BigInt::from(0), (-1).into(), -(BigInt::from(1) << 256usize)] {
        assert_eq!(Selection::captured(n), Err(ReadError::Value));
    }
    assert!(Selection::legacy(0).unwrap().is_legacy_zero());
    assert_ne!(
        Selection::legacy(1).unwrap(),
        Selection::captured(1.into()).unwrap()
    );
    assert_eq!(Selection::legacy(65_537), Err(ReadError::Value));
    assert_eq!(
        Selection::captured(BigInt::from(usize::MAX))
            .unwrap()
            .count_for(usize::MAX),
        usize::MAX
    );
}
