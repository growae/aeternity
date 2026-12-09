use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn signed_wide_and_finite_float_depth_preserve_native_operation_order() {
    let integer = |n| Numeric::integer(BigInt::from(n));
    assert!(!integer(0).allows(1 << 53, (1 << 53) + 1).unwrap());
    assert!(
        Numeric::float(0.0)
            .unwrap()
            .allows(1 << 53, (1 << 53) + 1)
            .unwrap()
    );
    assert!(
        !Numeric::float(0.0)
            .unwrap()
            .allows((1 << 53) + 3, (1 << 53) + 3)
            .unwrap()
    );
    assert!(
        !Numeric::float(0.0)
            .unwrap()
            .allows(u64::MAX, u64::MAX)
            .unwrap()
    );
    assert!(integer(0).allows(u64::MAX, u64::MAX).unwrap());
    assert!(!integer(-1).allows(10, 10).unwrap());
    assert!(integer(-1).allows(11, 10).unwrap());
    assert!(
        Numeric::integer(BigInt::from(1_u8) << 256)
            .allows(0, 10)
            .unwrap()
    );
    assert!(
        !Numeric::integer(-(BigInt::from(1_u8) << 256_usize))
            .allows(u64::MAX, 10)
            .unwrap()
    );
    for (depth, height, top, expected) in [
        (0.5, 9, 10, false),
        (0.5, 10, 10, true),
        (-0.5, 10, 10, false),
        (-0.5, 11, 10, true),
        (-0.0, 0, 0, true),
        (f64::from_bits(1), 0, 0, true),
        (-f64::from_bits(1), 0, 0, false),
        (-f64::from_bits(1), 1, 0, true),
        (f64::MAX, 0, 10, true),
        (-f64::MAX, u64::MAX, 10, false),
    ] {
        assert_eq!(
            Numeric::float(depth).unwrap().allows(height, top),
            Ok(expected)
        );
    }
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(Numeric::float(value), Err(ReadError::Arithmetic));
    }
    for (height, top, depth) in [
        (0, 0, 5),
        (0, 4, 5),
        (4, 10, 5),
        (5, 10, 5),
        (u64::MAX, u64::MAX, 0),
    ] {
        assert_eq!(
            Numeric::from(depth).allows(height, top),
            Ok(height >= top.saturating_sub(depth))
        );
    }
}

#[test]
fn shared_identity_does_not_freeze_reads_or_extend_weak_owner_lifetime() {
    let owner = Arc::new(AtomicUsize::new(0));
    let identity = Identity::default();
    let make = || {
        let weak = Arc::downgrade(&owner);
        Binding::with_identity(
            identity.clone(),
            Arc::new(move || {
                let owner = weak.upgrade().ok_or(ReadError::Unavailable)?;
                Ok(Numeric::from(owner.fetch_add(1, Ordering::SeqCst) as u64))
            }),
        )
    };
    let first = make();
    let second = make();
    assert!(Binding::same(Some(&first), Some(&second)));
    assert!(!first.allows(9, 10).unwrap());
    assert!(second.allows(9, 10).unwrap());
    assert_eq!(owner.load(Ordering::SeqCst), 2);
    let other = Binding::new(Arc::new(|| Ok(Numeric::from(5))));
    assert!(!Binding::same(Some(&first), Some(&other)));
    assert!(!Binding::same(None, Some(&first)));
    drop(owner);
    assert_eq!(first.allows(9, 10), Err(ReadError::Unavailable));
    assert_eq!(second.allows(9, 10), Err(ReadError::Unavailable));
}
