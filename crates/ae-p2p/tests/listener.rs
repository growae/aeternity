use ae_p2p::listener::{Config, Error, Listener};
use serde_json::Value;

#[test]
fn pinned_ranch_connection_and_acceptor_traces_match_every_snapshot() {
    let data: Value =
        serde_json::from_str(include_str!("fixtures/erlang_ranch_listener.json")).unwrap();
    let mut snapshots = 0;
    for case in data["cases"].as_array().unwrap() {
        let mut listener = Listener::<u64>::new(Config {
            acceptors: case["acceptors"].as_u64().unwrap() as usize,
            maximum_connections: case["max_connections"].as_u64().unwrap().into(),
        })
        .unwrap();
        for step in case["steps"].as_array().unwrap() {
            let action = &step["action"];
            if let Some(id) = action.get("open") {
                listener
                    .started(
                        action["acceptor"].as_u64().unwrap() as usize - 1,
                        id.as_u64().unwrap(),
                    )
                    .unwrap();
            } else if let Some(id) = action.get("stop") {
                assert!(listener.closed(&id.as_u64().unwrap()));
            } else if let Some(maximum) = action.get("limit") {
                listener.set_maximum(maximum.as_u64().unwrap() as usize);
            }
            assert_eq!(
                listener.active(),
                step["active"].as_u64().unwrap() as usize,
                "{case} {step}"
            );
            assert_eq!(
                listener.config().maximum_connections,
                step["max_connections"].as_u64().unwrap() as usize
            );
            let sleeping: Vec<_> = listener.sleeping().iter().rev().map(|n| n + 1).collect();
            assert_eq!(
                serde_json::to_value(sleeping).unwrap(),
                step["sleeping_acceptors"]
            );
            assert_eq!(
                listener.active(),
                step["children"].as_u64().unwrap() as usize
            );
            snapshots += 1;
        }
    }
    assert_eq!(snapshots, 33);
}

#[test]
fn stale_closes_and_invalid_starts_never_refund_an_acceptor() {
    assert!(matches!(
        Listener::<u64>::new(Config {
            acceptors: 65_537,
            ..Default::default()
        }),
        Err(Error::Configuration)
    ));
    let mut empty = Listener::<u64>::new(Config {
        acceptors: 0,
        maximum_connections: 0.into(),
    })
    .unwrap();
    assert_eq!(empty.available(), None);
    assert_eq!(empty.started(0, 1), Err(Error::Acceptor));
    let mut listener = Listener::new(Config {
        acceptors: 2,
        maximum_connections: 1.into(),
    })
    .unwrap();
    listener.started(0, 1).unwrap();
    assert_eq!(listener.started(0, 2), Err(Error::Paused));
    assert_eq!(listener.started(1, 1), Err(Error::Duplicate));
    assert_eq!(listener.active(), 1);
    assert_eq!(listener.available(), Some(1));
    assert!(!listener.closed(&99));
    assert!(listener.closed(&1));
    assert!(!listener.closed(&1));
    assert!(listener.sleeping().is_empty());
    listener.started(0, 2).unwrap();
    listener.started(1, 3).unwrap();
    listener.set_maximum(0);
    assert!(listener.closed(&2) && listener.closed(&3));
    assert_eq!(listener.available(), None);
    listener.set_maximum(1);
    assert_eq!(listener.available(), Some(0));
}

#[test]
fn typed_thresholds_preserve_ranch_pause_and_old_count_wake_comparisons() {
    use ae_p2p::registry::limit::{Limit, Value as Native};
    use std::cmp::Ordering;
    for (number, paused_at, wakes) in [
        (1.0, 1, true),
        (1.5, 2, false),
        (2.0, 2, true),
        (-0.5, 1, false),
    ] {
        let maximum = Limit::new(Native::Float(f64::to_bits(number))).unwrap();
        let mut listener = Listener::new(Config {
            acceptors: 1,
            maximum_connections: maximum,
        });
        let listener = listener.as_mut().unwrap();
        for n in 1..=paused_at {
            listener.started(0, n).unwrap();
        }
        assert_eq!(listener.available(), None);
        assert!(listener.closed(&paused_at));
        assert_eq!(listener.available(), if wakes { Some(0) } else { None });
        listener.set_maximum(3);
        assert_eq!(listener.available(), Some(0));
    }
    for value in [
        Native::Atom("infinity".into()),
        Native::Atom("undefined".into()),
        Native::Binary(b"infinity".to_vec()),
        Native::List(vec![]),
        Native::Tuple(vec![]),
        Native::Map(vec![]),
        Native::Improper(
            vec![Native::Integer(1.into())],
            Box::new(Native::Atom("tail".into())),
        ),
        Native::Bits {
            bytes: vec![128],
            length: 1,
        },
        Native::ExternalFun {
            module: "erlang".into(),
            function: "length".into(),
            arity: 1,
        },
    ] {
        let maximum = Limit::new(value).unwrap();
        let mut listener = Listener::new(Config {
            acceptors: 1,
            maximum_connections: maximum.clone(),
        })
        .unwrap();
        for n in 0..3 {
            listener.started(0, n).unwrap();
        }
        assert_eq!(listener.available(), Some(0));
        assert_eq!(listener.config().maximum_connections, maximum);
        listener.set_maximum(1);
        listener.started(0, 3).unwrap();
        assert_eq!(listener.available(), None);
    }
    let wide = usize::try_from(9_007_199_254_740_993u64).unwrap();
    let float = Limit::new(Native::Float(9_007_199_254_740_992.0f64.to_bits())).unwrap();
    assert_eq!(float.compare_count(wide), Ordering::Greater);
    assert_eq!(float.compare_count(wide - 1), Ordering::Equal);
    assert_eq!(
        Limit::new(Native::Integer((u128::from(u64::MAX) + 1).into()))
            .unwrap()
            .compare_count(usize::MAX),
        Ordering::Less
    );
}

#[test]
fn additive_listener_terms_retain_representation_bounds() {
    use ae_p2p::registry::{
        Error as LimitError,
        limit::{Limit, MAX_NODES, Value as Native},
    };
    assert_eq!(
        Limit::new(Native::Float(f64::INFINITY.to_bits())),
        Err(LimitError::Configuration)
    );
    assert_eq!(
        Limit::new(Native::Bits {
            bytes: vec![1],
            length: 1
        }),
        Err(LimitError::Configuration)
    );
    assert_eq!(
        Limit::new(Native::Improper(
            vec![Native::Atom("x".into()); MAX_NODES],
            Box::new(Native::Atom("tail".into()))
        )),
        Err(LimitError::ResourceLimit)
    );
    let value = Limit::new(Native::Bits {
        bytes: vec![128],
        length: 1,
    })
    .unwrap();
    assert!(value.allows(usize::MAX));
    assert!(matches!(
        Listener::<u64>::new(Config {
            acceptors: 65_537,
            maximum_connections: value
        }),
        Err(Error::Configuration)
    ));
}
