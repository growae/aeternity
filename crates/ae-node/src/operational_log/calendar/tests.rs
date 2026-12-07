use super::*;
use std::sync::{Arc, Mutex};

#[test]
fn default_midnight_delay_uses_native_civil_seconds_and_rejects_invalid_fields() {
    for (civil, seconds) in [
        ((0, 0, 0), 86_400),
        ((12, 0, 0), 43_200),
        ((23, 59, 58), 2),
        ((23, 59, 59), 1),
    ] {
        assert_eq!(delay(civil), Ok(Duration::from_secs(seconds)));
    }
    for invalid in [(24, 0, 0), (0, 60, 0), (0, 0, 60), (255, 255, 255)] {
        assert_eq!(delay(invalid), Err(ClockError::InvalidCivilTime));
    }
    // Date arithmetic disappears for fixed $D0: the civil-day difference is
    // the same at year/month/leap-day ends, without a future offset lookup.
    for (year, month, day) in [
        (2024, time::Month::February, 29),
        (2026, time::Month::December, 31),
        (2027, time::Month::April, 30),
    ] {
        let local = time::Date::from_calendar_date(year, month, day)
            .unwrap()
            .with_hms(23, 59, 59)
            .unwrap();
        assert_eq!(
            delay((local.hour(), local.minute(), local.second())),
            Ok(Duration::from_secs(1))
        );
    }
}

#[test]
fn local_clock_conversion_is_fallible_for_epoch_offset_and_range_boundaries() {
    assert_eq!(unix_nanos(UNIX_EPOCH), Ok(0));
    assert_eq!(
        unix_nanos(UNIX_EPOCH.checked_sub(Duration::from_millis(500)).unwrap()),
        Ok(-500_000_000)
    );
    assert_eq!(
        from_unix_nanos(-500_000_000, |_| Ok(UtcOffset::UTC)),
        Ok((23, 59, 59))
    );
    assert_eq!(
        from_unix_nanos(0, |_| Ok(UtcOffset::from_hms(5, 30, 0).unwrap())),
        Ok((5, 30, 0))
    );
    assert_eq!(
        from_unix_nanos(0, |_| Err(ClockError::LocalOffset)),
        Err(ClockError::LocalOffset)
    );
    for nanos in [i128::MIN, i128::MAX] {
        assert_eq!(
            from_unix_nanos(nanos, |_| panic!("range failure precedes offset lookup")),
            Err(ClockError::UnixTimestamp)
        );
    }
    let max = time::Date::MAX
        .with_hms(23, 59, 59)
        .unwrap()
        .assume_utc()
        .unix_timestamp_nanos();
    assert_eq!(
        from_unix_nanos(max, |_| Ok(UtcOffset::from_hms(1, 0, 0).unwrap())),
        Err(ClockError::LocalDateTime)
    );
    // Exercise the actual safe OS adapter from a thread without changing TZ or
    // refreshing the process timezone. Unsupported local offset is explicit.
    let sampled = std::thread::spawn(|| SystemClock.civil()).join().unwrap();
    match sampled {
        Ok(civil) => assert!(delay(civil).is_ok()),
        Err(error) => assert_eq!(error, ClockError::LocalOffset),
    }
}

struct ManualState {
    elapsed: u64,
    civil: (u8, u8, u8),
    samples: usize,
}
struct Manual {
    origin: Instant,
    state: Arc<Mutex<ManualState>>,
}
impl Clock for Manual {
    fn now(&self) -> Instant {
        self.origin
            .checked_add(Duration::from_secs(self.state.lock().unwrap().elapsed))
            .unwrap()
    }
    fn civil(&self) -> Result<(u8, u8, u8), ClockError> {
        let mut state = self.state.lock().unwrap();
        state.samples += 1;
        Ok(state.civil)
    }
}
#[test]
fn armed_deadline_ignores_later_wall_samples_and_late_event_rearms_once() {
    let state = Arc::new(Mutex::new(ManualState {
        elapsed: 0,
        civil: (23, 59, 50),
        samples: 0,
    }));
    let mut daily = Daily::new(Box::new(Manual {
        origin: Instant::now(),
        state: state.clone(),
    }))
    .unwrap();
    assert_eq!(daily.remaining(), Duration::from_secs(10));
    {
        let mut s = state.lock().unwrap();
        s.elapsed = 9;
        s.civil = (12, 0, 0);
    }
    assert!(!daily.due());
    assert_eq!(daily.remaining(), Duration::from_secs(1));
    assert_eq!(state.lock().unwrap().samples, 1);
    // Late wake after multiple nominal days still performs only one rearm from
    // the current sampled local time. There is no catch-up iteration.
    state.lock().unwrap().elapsed = 3 * 86_400;
    assert!(daily.due());
    daily.rearm().unwrap();
    assert_eq!(state.lock().unwrap().samples, 2);
    assert!(!daily.due());
    assert_eq!(daily.remaining(), Duration::from_secs(43_200));
}
