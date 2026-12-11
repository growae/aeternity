use super::*;
use crate::{observe::registry::Value, routing::Part};
use std::{cell::RefCell, collections::VecDeque};

mod corpus;
mod limits;
mod native;
mod store;

fn entry(label: &str, enabled: bool) -> Entry {
    Entry {
        name: vec![Part::atom("ae"), Part::atom("epoch"), Part::atom(label)],
        kind: "gauge".into(),
        enabled,
    }
}
fn queries() -> Queries {
    Queries::new(Default::default(), Default::default()).unwrap()
}
fn value(n: i64) -> Reading {
    Reading::Values(vec![(Part::atom("value"), Value::Integer(n.into()))])
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Select(usize),
    Exists(Name),
    Read(Name, Points),
}
enum Read {
    Returned(Result<Reading, ReadError>),
    Abort,
}
#[derive(Default)]
struct Script {
    catalogs: RefCell<VecDeque<Result<Vec<Entry>, ReadError>>>,
    presence: RefCell<VecDeque<(Name, Result<bool, ReadError>)>>,
    readings: RefCell<VecDeque<Read>>,
    events: RefCell<Vec<Event>>,
}
impl Script {
    fn catalogs(entries: impl IntoIterator<Item = Vec<Entry>>) -> Self {
        Self {
            catalogs: RefCell::new(entries.into_iter().map(Ok).collect()),
            ..Default::default()
        }
    }
}
impl Backend for Script {
    fn select(
        &self,
        command: &Command,
        index: usize,
        budget: &mut Budget,
    ) -> Result<Vec<Entry>, Error> {
        self.events.borrow_mut().push(Event::Select(index));
        let entries = self
            .catalogs
            .borrow_mut()
            .pop_front()
            .expect("scripted select")
            .map_err(|source| Error::Registry {
                phase: Phase::Select,
                index,
                source,
            })?;
        if entries.len() > budget.limits.parser.metrics {
            return Err(Error::Limit);
        }
        select_entries(command, entries.iter(), budget)
    }
    fn exists(&self, name: &Name) -> Result<bool, ReadError> {
        self.events.borrow_mut().push(Event::Exists(name.clone()));
        let (expected, result) = self
            .presence
            .borrow_mut()
            .pop_front()
            .expect("scripted presence");
        assert_eq!(&expected, name);
        result
    }
    fn read(&self, name: &Name, points: &Points) -> Result<Reading, ReadError> {
        self.events
            .borrow_mut()
            .push(Event::Read(name.clone(), points.clone()));
        match self
            .readings
            .borrow_mut()
            .pop_front()
            .expect("scripted read")
        {
            Read::Returned(result) => result,
            Read::Abort => panic!("scripted callback abort"),
        }
    }
}

#[test]
fn grouped_queries_keep_initial_status_overrides_and_live_selection_order() {
    let enabled = entry("enabled_metric", true);
    let disabled = entry("disabled_metric", false);
    let duplicate = Script::catalogs(vec![vec![enabled.clone()]; 2]);
    let result = queries()
        .find(
            &duplicate,
            &[b"*", b"*"],
            Status::Enabled,
            &mut Budget::new(Default::default()),
        )
        .unwrap();
    assert_eq!(result.len(), 2);
    assert_eq!(result[0], result[1]);
    for (status, expected) in [
        (Status::Enabled, vec![enabled.clone()]),
        (Status::Disabled, vec![disabled.clone()]),
        (Status::Any, vec![enabled.clone(), disabled.clone()]),
    ] {
        let script = Script::catalogs([
            vec![enabled.clone(), disabled.clone()],
            vec![disabled.clone()],
            vec![],
        ]);
        let result = queries()
            .find(
                &script,
                &[b"*", b"*/status=enabled/status=disabled", b"*"],
                status,
                &mut Budget::new(Default::default()),
            )
            .unwrap();
        assert_eq!(
            result.iter().map(|g| g.entries.clone()).collect::<Vec<_>>(),
            vec![expected, vec![disabled.clone()], vec![]]
        );
        assert!(result.iter().all(|g| g.datapoints.is_none()));
        assert_eq!(
            *script.events.borrow(),
            vec![Event::Select(0), Event::Select(1), Event::Select(2)]
        );
    }
}

#[test]
fn filtering_checks_presence_once_keeps_supplied_triples_and_empty_argument_effects() {
    let mut supplied = entry("present", true);
    supplied.kind = "counter".into();
    let absent = entry("absent", true);
    let disabled = entry("disabled", false);
    let candidates = vec![supplied.clone(), disabled, absent.clone(), supplied.clone()];
    for commands in [
        vec![],
        vec![
            b"*".as_slice(),
            b"*/status=disabled".as_slice(),
            b"*".as_slice(),
        ],
    ] {
        let script = Script::default();
        *script.presence.borrow_mut() = VecDeque::from([
            (supplied.name.clone(), Ok(true)),
            (absent.name.clone(), Ok(false)),
            (supplied.name.clone(), Ok(true)),
        ]);
        let result = queries().filter(&script, &candidates, &commands).unwrap();
        assert_eq!(
            *script.events.borrow(),
            vec![
                Event::Exists(supplied.name.clone()),
                Event::Exists(absent.name.clone()),
                Event::Exists(supplied.name.clone())
            ]
        );
        if commands.is_empty() {
            assert!(result.is_empty());
        } else {
            assert_eq!(result[0].entries, vec![supplied.clone(), supplied.clone()]);
            assert!(result[1].entries.is_empty());
            assert_eq!(result[2], result[0]);
        }
        assert!(script.catalogs.borrow().is_empty());
    }
    let script = Script::default();
    script
        .presence
        .borrow_mut()
        .push_back((supplied.name.clone(), Err(ReadError::Closed)));
    assert_eq!(
        queries().filter(&script, &[supplied.clone()], &[b"*/status=invalid"]),
        Err(Error::Registry {
            phase: Phase::Exists,
            index: 0,
            source: ReadError::Closed
        })
    );
    assert_eq!(*script.events.borrow(), vec![Event::Exists(supplied.name)]);
}

#[test]
fn all_selections_precede_reads_and_disabled_missing_and_returned_errors_stay_distinct() {
    let enabled = entry("enabled", true);
    let disabled = entry("disabled", false);
    let script = Script::catalogs([
        vec![enabled.clone(), disabled.clone()],
        vec![enabled.clone(), enabled.clone(), enabled.clone()],
    ]);
    *script.readings.borrow_mut() = VecDeque::from([
        Read::Returned(Ok(Reading::Disabled)),
        Read::Returned(Err(ReadError::NotFound)),
        Read::Returned(Err(ReadError::Busy)),
        Read::Returned(Ok(value(9))),
    ]);
    let rows = queries()
        .values(&script, &[b"*/status=*", b"*/value"])
        .unwrap();
    assert_eq!(
        rows[0],
        vec![
            Row {
                entry: enabled.clone(),
                value: Ok(Reading::Disabled)
            },
            Row {
                entry: disabled,
                value: Ok(Reading::Values(vec![]))
            },
        ]
    );
    assert_eq!(
        rows[1].iter().map(|r| r.value.clone()).collect::<Vec<_>>(),
        vec![Err(ReadError::NotFound), Err(ReadError::Busy), Ok(value(9))]
    );
    assert!(rows[1].iter().all(|r| r.entry == enabled));
    assert_eq!(
        *script.events.borrow(),
        vec![
            Event::Select(0),
            Event::Select(1),
            Event::Read(enabled.name.clone(), Points::default_points()),
            Event::Read(
                enabled.name.clone(),
                Points::Many(vec![Part::atom("value")])
            ),
            Event::Read(
                enabled.name.clone(),
                Points::Many(vec![Part::atom("value")])
            ),
            Event::Read(enabled.name, Points::Many(vec![Part::atom("value")])),
        ]
    );
}

#[test]
fn parse_or_catalog_failure_prevents_all_reads_and_callback_abort_stops_later_rows() {
    let present = entry("present", true);
    let script = Script::catalogs([vec![present.clone()]]);
    assert_eq!(
        queries().values(&script, &[b"*", b"*/status=invalid"]),
        Err(Error::Parse {
            command: 1,
            source: routing::Error::InvalidRule
        })
    );
    assert_eq!(*script.events.borrow(), vec![Event::Select(0)]);
    let script = Script::catalogs([vec![present.clone()]]);
    script
        .catalogs
        .borrow_mut()
        .push_back(Err(ReadError::Closed));
    assert_eq!(
        queries().values(&script, &[b"*", b"*"]),
        Err(Error::Registry {
            phase: Phase::Select,
            index: 1,
            source: ReadError::Closed
        })
    );
    assert_eq!(
        *script.events.borrow(),
        vec![Event::Select(0), Event::Select(1)]
    );
    let script = Script::catalogs([vec![present.clone(), present.clone(), present.clone()]]);
    *script.readings.borrow_mut() = VecDeque::from([
        Read::Returned(Ok(value(1))),
        Read::Abort,
        Read::Returned(Ok(value(3))),
    ]);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || queries().values(&script, &[b"*"])
        ))
        .is_err()
    );
    assert_eq!(script.events.borrow().len(), 3);
    assert_eq!(script.readings.borrow().len(), 1);
}

#[test]
fn omitted_default_explicit_list_and_duplicate_datapoints_are_forwarded_exactly() {
    let present = entry("present", true);
    let script = Script::catalogs(vec![vec![present.clone()]; 4]);
    *script.readings.borrow_mut() = (0..4).map(|_| Read::Returned(Ok(value(0)))).collect();
    queries()
        .values(
            &script,
            &[
                b"*",
                b"*/default",
                b"*/value,value/95,value,-1",
                b"*/0,-0,+0",
            ],
        )
        .unwrap();
    let points = script
        .events
        .borrow()
        .iter()
        .filter_map(|e| match e {
            Event::Read(_, p) => Some(p.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        points,
        vec![
            Points::default_points(),
            Points::Many(vec![Part::atom("default")]),
            Points::Many(vec![
                Part::atom("value"),
                Part::atom("value"),
                Part::Integer(95.into()),
                Part::Integer((-1).into())
            ]),
            Points::Many(vec![Part::Integer(0.into()); 3]),
        ]
    );
}

#[test]
fn successful_name_atoms_survive_later_failures_without_inventing_datapoint_atoms() {
    let mut query = queries();
    let script = Script::catalogs(vec![vec![]; 3]);
    assert_eq!(
        query.values(
            &script,
            &[
                b"ae.epoch.command_created_atom",
                b"*/unknown_query_datapoint"
            ]
        ),
        Err(Error::Parse {
            command: 1,
            source: routing::Error::InvalidRule
        })
    );
    let groups = query
        .find(
            &script,
            &[b"*/command_created_atom"],
            Status::Enabled,
            &mut Budget::new(Default::default()),
        )
        .unwrap();
    assert_eq!(
        groups[0].datapoints,
        Some(vec![Part::atom("command_created_atom")])
    );
    assert_eq!(
        query.values(&script, &[b"*/unknown_query_datapoint"]),
        Err(Error::Parse {
            command: 0,
            source: routing::Error::InvalidRule
        })
    );
    assert_eq!(
        *script.events.borrow(),
        vec![Event::Select(0), Event::Select(0)]
    );
}
