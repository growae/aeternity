use super::*;
#[test]
fn captured_timer_profile_distinguishes_value_range_and_legacy_domains() {
    for millis in [0, 1, CAPTURED_MAX_MS] {
        assert_eq!(Selection::captured(millis.into()).unwrap().millis(), millis);
    }
    assert_eq!(Selection::captured((-1).into()), Err(ReadError::Value));
    assert_eq!(
        Selection::captured((CAPTURED_MAX_MS + 1).into()),
        Err(ReadError::TimerRange)
    );
    assert_eq!(
        Selection::captured(BigInt::from(1u8) << 120),
        Err(ReadError::TimerRange)
    );
    // The captured profile must not narrow the existing caller-owned domain.
    assert_eq!(Selection::legacy(u64::MAX).millis(), u64::MAX);
    let now = Instant::now();
    assert_eq!(
        Selection::captured(0.into()).unwrap().deadline(now),
        Ok(now)
    );
    assert_eq!(
        Selection::legacy(1).deadline(now),
        now.checked_add(Duration::from_millis(1))
            .ok_or(ReadError::TimerRange)
    );
    for error in [
        ReadError::Value,
        ReadError::Expansion,
        ReadError::Unavailable,
        ReadError::TimerRange,
    ] {
        let reader = Reader::new(move || Err(error));
        assert_eq!(reader.read(), Err(error));
    }
}
