use super::*;

#[test]
fn command_candidate_and_datapoint_admission_precede_registry_operations() {
    let script = Script::default();
    let mut query = Queries::new(
        Default::default(),
        Limits {
            commands: 1,
            input_bytes: 2,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(query.values(&script, &[b"*", b"*"]), Err(Error::Limit));
    assert_eq!(query.values(&script, &[b"***"]), Err(Error::Limit));
    assert!(script.events.borrow().is_empty());
    let present = entry("present", true);
    let limits = Limits {
        parser: routing::Limits {
            metrics: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut query = Queries::new(Default::default(), limits).unwrap();
    assert_eq!(
        query.filter(&script, &[present.clone(), present.clone()], &[]),
        Err(Error::Limit)
    );
    assert!(script.events.borrow().is_empty());
    let script = Script::catalogs([vec![present.clone(), present]]);
    assert_eq!(query.values(&script, &[b"*"]), Err(Error::Limit));
    assert_eq!(*script.events.borrow(), vec![Event::Select(0)]);
    let script = Script::default();
    let mut query = queries();
    let points = format!("*/{}", vec!["value"; 65].join(","));
    assert_eq!(
        query.values(&script, &[points.as_bytes()]),
        Err(Error::Parse {
            command: 0,
            source: routing::Error::Limit
        })
    );
    assert!(script.events.borrow().is_empty());
    for limits in [
        Limits {
            commands: 0,
            ..Default::default()
        },
        Limits {
            input_bytes: usize::MAX,
            ..Default::default()
        },
        Limits {
            result_bytes: 0,
            ..Default::default()
        },
        Limits {
            rows: usize::MAX,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            Queries::new(Default::default(), limits),
            Err(Error::Configuration)
        ));
    }
}

#[test]
fn aggregate_limits_charge_duplicate_rows_empty_group_metadata_and_raw_reads() {
    let present = entry("present", true);
    let script = Script::catalogs(vec![vec![present.clone()]; 2]);
    let mut query = Queries::new(
        Default::default(),
        Limits {
            rows: 1,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(query.values(&script, &[b"*", b"*"]), Err(Error::Limit));
    assert_eq!(
        *script.events.borrow(),
        vec![Event::Select(0), Event::Select(1)]
    );
    let script = Script::catalogs([vec![present.clone(), present.clone()]]);
    assert_eq!(query.values(&script, &[b"*"]), Err(Error::Limit));
    assert_eq!(*script.events.borrow(), vec![Event::Select(0)]);
    let script = Script::default();
    let mut query = Queries::new(
        Default::default(),
        Limits {
            result_bytes: 100,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        query.values(&script, &[b"ae.epoch.no_match/value"]),
        Err(Error::Limit)
    );
    assert!(script.events.borrow().is_empty());
    let script = Script::catalogs([vec![present.clone(), present.clone()]]);
    *script.readings.borrow_mut() = VecDeque::from([
        Read::Returned(Ok(Reading::Values(vec![(
            Part::atom("value"),
            Value::Binary(vec![0; 4096]),
        )]))),
        Read::Returned(Ok(value(2))),
    ]);
    let mut query = Queries::new(
        Default::default(),
        Limits {
            result_bytes: 2048,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(query.values(&script, &[b"*/value"]), Err(Error::Limit));
    assert_eq!(script.events.borrow().len(), 2);
    assert_eq!(script.readings.borrow().len(), 1);
}

#[test]
fn failed_atom_count_and_retained_byte_limits_do_not_accumulate_context() {
    let atoms = routing::standard_atoms();
    let context_bytes = 32 + atoms.iter().map(|a| 32 + a.len()).sum::<usize>();
    for parser in [
        routing::Limits {
            atoms: atoms.len(),
            ..Default::default()
        },
        routing::Limits {
            bytes: context_bytes,
            ..Default::default()
        },
    ] {
        let script = Script::catalogs([vec![]]);
        let mut query = Queries::new(
            Default::default(),
            Limits {
                parser,
                ..Default::default()
            },
        )
        .unwrap();
        for i in 0..64 {
            let command = format!("ae.epoch.a_new_atom_{i}");
            assert_eq!(
                query.values(&script, &[command.as_bytes()]),
                Err(Error::Parse {
                    command: 0,
                    source: routing::Error::Limit
                })
            );
        }
        assert!(script.events.borrow().is_empty());
        assert_eq!(
            query.values(&script, &[b"*/a_new_atom_0"]),
            Err(Error::Parse {
                command: 0,
                source: routing::Error::InvalidRule
            })
        );
        assert_eq!(query.values(&script, &[b"*/value"]).unwrap(), vec![vec![]]);
        assert_eq!(*script.events.borrow(), vec![Event::Select(0)]);
        let oversized = Entry {
            name: vec![Part::Binary(vec![0; context_bytes])],
            kind: "gauge".into(),
            enabled: true,
        };
        if parser.bytes == context_bytes {
            assert_eq!(query.filter(&script, &[oversized], &[]), Err(Error::Limit));
            assert_eq!(*script.events.borrow(), vec![Event::Select(0)]);
        }
    }
}

#[test]
fn constructor_normalizes_known_atom_capacity_without_changing_query_behavior() {
    let names = ["capacity_kind", "capacity_point"];
    let supplied = names
        .iter()
        .map(|name| {
            let mut atom = String::with_capacity(128 << 10);
            atom.push_str(name);
            assert!(atom.capacity() >= 128 << 10);
            atom
        })
        .collect();
    let limits = Limits {
        parser: routing::Limits {
            bytes: 4096,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut query = Queries::new(supplied, limits).unwrap();
    let mut normal = Queries::new(names.iter().map(|s| (*s).to_owned()).collect(), limits).unwrap();
    let expected = normal
        .context
        .atom_capacities()
        .map(|(name, _)| name.to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        query
            .context
            .atom_capacities()
            .map(|(name, _)| name.to_owned())
            .collect::<Vec<_>>(),
        expected
    );
    assert!(
        query
            .context
            .atom_capacities()
            .all(|(name, capacity)| capacity == name.len())
    );
    assert!(
        query
            .context
            .atom_capacities()
            .map(|(_, capacity)| capacity + 32)
            .sum::<usize>()
            + 32
            <= limits.parser.bytes
    );
    let mut present = entry("present", true);
    present.kind = "capacity_kind".into();
    let script = Script::catalogs([vec![present.clone()]]);
    let control = Script::catalogs([vec![present]]);
    let commands: &[&[u8]] = &[b"*/type=capacity_kind/capacity_point"];
    let actual = query
        .find(&script, commands, Status::Enabled, &mut Budget::new(limits))
        .unwrap();
    let expected = normal
        .find(
            &control,
            commands,
            Status::Enabled,
            &mut Budget::new(limits),
        )
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual[0].entries.len(), 1);
    assert_eq!(
        actual[0].datapoints,
        Some(vec![Part::atom("capacity_point")])
    );
    assert_eq!(*script.events.borrow(), *control.events.borrow());
}
