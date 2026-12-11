use super::*;

#[test]
fn interval_bounds_preserve_clocks_and_source_errors_return_zero() {
    let mut intervals = Intervals::default();
    let limits = report::Limits {
        integer_bits: 128,
        ..Default::default()
    };
    let first = Timestamp::from_microseconds(-1001);
    assert_eq!(first.microseconds(), BigInt::from(-1001));
    assert_eq!(
        intervals.event(Event::BlockCreated, first.clone(), limits),
        Ok(None)
    );
    let too_large = Timestamp {
        megaseconds: BigInt::from(1u8) << 200usize,
        seconds: 0.into(),
        microseconds: 0.into(),
    };
    assert_eq!(
        intervals.event(Event::BlockCreated, too_large, limits),
        Err(pool::Error::Limit)
    );
    assert_eq!(intervals.last(Event::BlockCreated), Some(&first));
    assert_eq!(
        intervals.event(Event::TopChanged, Timestamp::from_microseconds(0), limits),
        Ok(None)
    );
    assert_eq!(
        intervals.event(Event::BlockCreated, Timestamp::from_microseconds(0), limits),
        Ok(Some(1.into()))
    );
    assert_eq!(
        intervals.event(
            Event::BlockCreated,
            Timestamp::from_microseconds(-1),
            limits
        ),
        Ok(Some(0.into()))
    );
    assert_eq!(
        read_with(|| Err(repository::Error::Backend("unavailable".into()))),
        0.into()
    );
    assert_eq!(
        read_with(|| Ok(BigInt::from(1u8) << 200usize)),
        BigInt::from(1u8) << 200usize
    );
}

#[test]
fn database_source_reads_current_difficulty_and_does_not_retain_database_owner() {
    let node = crate::test_support::Node::new();
    let input = Input::new(&node.db);
    let count = Arc::strong_count(&node.db);
    let weak = Arc::downgrade(&node.db);
    let expected = {
        let view = node.db.view().unwrap();
        let record = view.require_record(view.status().tip.unwrap()).unwrap();
        BigInt::from_bytes_be(Sign::Plus, record.difficulty.as_bytes())
    };
    assert_eq!(input.sample().unwrap(), expected);
    assert_eq!(Arc::strong_count(&node.db), count);
    drop(node);
    assert!(weak.upgrade().is_none());
    assert_eq!(input.sample().unwrap(), 0.into());
}
