use super::*;
use num_bigint::BigInt;
use num_traits::{ToPrimitive, Zero};
use std::sync::Arc;
use unblock::{Deadline, Interval};

fn raw_interval(input: &Value, wall: &BigInt) -> Interval {
    let text = input["value"].as_str().unwrap();
    match input["kind"].as_str().unwrap() {
        "integer" => text.parse::<BigInt>().unwrap().into(),
        "float" => Interval::float(text.parse().unwrap()).unwrap(),
        _ => match text {
            "negative_clock" => (-wall).into(),
            "negative_float_clock" => Interval::float(-wall.to_f64().unwrap()).unwrap(),
            _ => Interval::non_numeric(),
        },
    }
}
fn initial(mode: &str, wall: &BigInt) -> Deadline {
    let integer = match mode {
        "first" => 0.into(),
        "future" => BigInt::from(1u8) << 256usize,
        "expired" => -(BigInt::from(1u8) << 256usize),
        "equal" => wall.clone(),
        "before" => wall - 1,
        "float_zero" => return Deadline::float(0.0).unwrap(),
        _ => panic!("{mode}"),
    };
    Deadline::Integer(Arc::new(integer))
}
fn check_number(actual: &Deadline, expected: &Value, offset: &BigInt) {
    match actual {
        Deadline::Integer(value) => {
            assert_eq!(expected["kind"], "integer");
            assert_eq!(
                value.as_ref() - offset,
                expected["value"]
                    .as_str()
                    .unwrap()
                    .parse::<BigInt>()
                    .unwrap()
            );
        }
        Deadline::Float { bits, .. } => {
            assert_eq!(expected["kind"], "float");
            assert_eq!(
                (f64::from_bits(*bits) - offset.to_f64().unwrap()).to_bits(),
                expected["value"]
                    .as_str()
                    .unwrap()
                    .parse::<f64>()
                    .unwrap()
                    .to_bits()
            );
        }
    }
}
#[test]
fn native_lazy_unblock_matches_signed_wide_float_nonnumeric_and_zero_sentinel_cases() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_peer_maintenance.json"
    ))
    .unwrap();
    // Same integer/float resolution as the independently recorded real clocks.
    let wall = BigInt::from(1_700_000_000_000u64);
    let rows = data["unblock"].as_array().unwrap();
    assert_eq!(rows.len(), 126);
    for row in rows {
        let mut c = config();
        c.unblock_interval = raw_interval(&row["input"], &wall);
        let mut r = registry(c);
        let p = peer(1, false);
        r.state.blocked.insert(
            p.id,
            crate::address::Address {
                id: p.id,
                host: p.host,
                port: Some(p.port.into()),
            },
        );
        let before = initial(row["mode"].as_str().unwrap(), &wall);
        r.state.next_unblock = before.clone();
        let result = r.prepare_with_clock(0, wall.clone(), Command::IsBlocked(p.id), None);
        assert_eq!(r.state.next_unblock, before);
        assert_eq!(r.state.blocked.len(), 1);
        let expected = &row["result"];
        if expected.get("reason").is_some() {
            assert_eq!(expected["reason"], "badarith");
            assert!(matches!(result, Err(Error::UnblockInterval)), "{row}");
            continue;
        }
        r.commit(result.unwrap()).unwrap();
        assert_eq!(
            r.state.blocked.len() as u64,
            expected["blocked"].as_u64().unwrap(),
            "{row}"
        );
        assert_eq!(
            r.state.next_unblock == before && r.state.blocked.len() == 1,
            expected["unchanged"].as_bool().unwrap(),
            "{row}"
        );
        let next = &expected["next"];
        if next["kind"] == "retained" {
            assert_eq!(r.state.next_unblock, before, "{row}");
        } else if let Some(absolute) = next.get("absolute") {
            check_number(&r.state.next_unblock, absolute, &BigInt::zero());
        } else {
            assert_eq!(
                r.state.next_unblock.unset(),
                next["absolute_zero"].as_bool().unwrap()
            );
            check_number(&r.state.next_unblock, &next["offset"], &wall);
        }
    }
}

#[test]
fn live_unblock_interval_preserves_deadlines_through_clock_retreat_and_defers_invalid_arithmetic() {
    let mut r = registry(config());
    let id = peer(1, false).id;
    let mut policy = crate::registry::configuration::Operational::from(r.configuration());
    policy.unblock_interval = 5.into();
    let prepared = r
        .prepare_with_clock(0, 100.into(), Command::IsBlocked(id), Some(&policy))
        .unwrap();
    r.commit(prepared).unwrap();
    let deadline = r.state.next_unblock.clone();
    policy.unblock_interval = Interval::non_numeric();
    for (now, wall) in [(1, 102), (2, 99), (3, 105)] {
        let prepared = r
            .prepare_with_clock(now, wall.into(), Command::IsBlocked(id), Some(&policy))
            .unwrap();
        r.commit(prepared).unwrap();
        assert_eq!(r.state.next_unblock, deadline);
    }
    let revision = r.revision();
    assert!(matches!(
        r.prepare_with_clock(4, 106.into(), Command::IsBlocked(id), Some(&policy)),
        Err(Error::UnblockInterval)
    ));
    assert!(matches!(
        r.prepare_with_clock(4, 100.into(), Command::UnblockAll, Some(&policy)),
        Err(Error::UnblockInterval)
    ));
    assert_eq!(r.revision(), revision);
    assert_eq!(r.state.next_unblock, deadline);
    policy.unblock_interval = (-1).into();
    let prepared = r
        .prepare_with_clock(4, 106.into(), Command::IsBlocked(id), Some(&policy))
        .unwrap();
    r.commit(prepared).unwrap();
    assert_eq!(r.state.next_unblock, deadline);
    assert!(r.state.next_unblock.expired(&106.into()));
    policy.unblock_interval = (BigInt::from(1u8) << 256usize).into();
    let prepared = r
        .prepare_with_clock(5, 107.into(), Command::UnblockAll, Some(&policy))
        .unwrap();
    r.commit(prepared).unwrap();
    assert!(!r.state.next_unblock.expired(&BigInt::from(u64::MAX)));
    policy.unblock_interval = (BigInt::from(1u8) << (64usize * 1024 * 8)).into();
    assert!(matches!(
        r.prepare_with_clock(6, 108.into(), Command::IsBlocked(id), Some(&policy)),
        Err(Error::ResourceLimit)
    ));
    r.commit(r.prepare(6, Command::Shutdown).unwrap()).unwrap();
}
