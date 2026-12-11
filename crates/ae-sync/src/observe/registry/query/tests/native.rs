use super::*;
use crate::observe::{
    registry::Kind,
    reporter::{self, Clock, Time},
};
use serde_json::{Value as Json, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Instant,
};

fn fixture() -> Json {
    let bytes = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_metrics_queries.json"
    ));
    assert!(bytes.len() <= 4 << 20);
    let value: Json = serde_json::from_str(bytes).unwrap();
    assert_eq!(value["schema"], 1);
    assert_eq!(
        value["source_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    value
}
fn part(v: &Json) -> Part {
    if let Some(s) = v["atom"].as_str() {
        return Part::atom(s);
    }
    if let Some(s) = v["integer"].as_str() {
        return Part::Integer(s.parse().unwrap());
    }
    if let Some(s) = v["binary"].as_str() {
        return Part::Binary(hex::decode(s).unwrap());
    }
    if let Some(v) = v["tuple"].as_array() {
        return Part::Tuple(v.iter().map(part).collect());
    }
    Part::List(
        v["list"]
            .as_array()
            .expect("supported proper metric term")
            .iter()
            .map(part)
            .collect(),
    )
}
fn part_json(v: &Part) -> Json {
    match v {
        Part::Atom(s) => json!({"atom":s}),
        Part::Integer(n) => json!({"integer":n.to_string()}),
        Part::Binary(b) => json!({"binary":hex::encode(b)}),
        Part::Tuple(v) => json!({"tuple":v.iter().map(part_json).collect::<Vec<_>>()}),
        Part::List(v) => json!({"list":v.iter().map(part_json).collect::<Vec<_>>()}),
    }
}
fn raw_value(v: &Json) -> Value {
    if let Some(s) = v["atom"].as_str() {
        return Value::Atom(s.into());
    }
    if let Some(s) = v["integer"].as_str() {
        return Value::Integer(s.parse().unwrap());
    }
    if let Some(n) = v["float"].as_f64() {
        assert!(n.is_finite());
        return Value::Float(n);
    }
    if let Some(s) = v["binary"].as_str() {
        return Value::Binary(hex::decode(s).unwrap());
    }
    if let Some(v) = v["tuple"].as_array() {
        return Value::Tuple(v.iter().map(raw_value).collect());
    }
    Value::List(
        v["list"]
            .as_array()
            .expect("supported proper gauge term")
            .iter()
            .map(raw_value)
            .collect(),
    )
}
fn value_json(v: &Value) -> Json {
    match v {
        Value::Atom(s) => json!({"atom":s}),
        Value::Integer(n) => json!({"integer":n.to_string()}),
        Value::Float(n) => json!({"float":n}),
        Value::Binary(b) => json!({"binary":hex::encode(b)}),
        Value::Tuple(v) => json!({"tuple":v.iter().map(value_json).collect::<Vec<_>>()}),
        Value::List(v) => json!({"list":v.iter().map(value_json).collect::<Vec<_>>()}),
    }
}
fn name(v: &Json) -> Name {
    v.as_array().unwrap().iter().map(part).collect()
}
fn name_json(v: &Name) -> Json {
    json!(v.iter().map(part_json).collect::<Vec<_>>())
}
fn decode_entry(v: &Json) -> Entry {
    Entry {
        name: name(&v["name"]),
        kind: v["kind"].as_str().unwrap().into(),
        enabled: v["enabled"].as_bool().unwrap(),
    }
}
fn entry_json(e: &Entry) -> Json {
    json!({"name":name_json(&e.name),"kind":e.kind,"enabled":e.enabled})
}
fn entries(v: &Json) -> Vec<Entry> {
    v.as_array().unwrap().iter().map(decode_entry).collect()
}
fn points_json(points: &Points) -> Json {
    match points {
        Points::One(p) => part_json(p),
        Points::Many(p) => json!({"list":p.iter().map(part_json).collect::<Vec<_>>()}),
    }
}
fn read_value(outcome: &Json) -> Result<Reading, ReadError> {
    assert!(
        outcome.get("exception").is_none(),
        "native callback exception is outside the typed replay"
    );
    if let Some(error) = outcome.get("error") {
        assert_eq!(*error, json!({"atom":"not_found"}));
        return Err(ReadError::NotFound);
    }
    let ok = &outcome["ok"];
    if ok == &json!({"atom":"disabled"}) {
        return Ok(Reading::Disabled);
    }
    Ok(Reading::Values(
        ok["list"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                let pair = v["tuple"].as_array().unwrap();
                assert_eq!(pair.len(), 2);
                (part(&pair[0]), raw_value(&pair[1]))
            })
            .collect(),
    ))
}
fn row_value(value: &Result<Reading, ReadError>) -> Json {
    match value {
        Ok(Reading::Disabled) => json!({"disabled":true}),
        Ok(Reading::Values(v)) => {
            json!({"values":v.iter().map(|(p,v)| json!({"point":part_json(p),"value":value_json(v)})).collect::<Vec<_>>()})
        }
        Err(ReadError::NotFound) => json!({"error":{"atom":"not_found"}}),
        Err(error) => panic!("unmapped registry error {error:?}"),
    }
}
fn returned(value: &Result<Reading, ReadError>) -> Json {
    match value {
        Err(ReadError::NotFound) => json!({"tuple":[{"atom":"error"},{"atom":"not_found"}]}),
        Ok(Reading::Disabled) => json!({"tuple":[{"atom":"ok"},{"atom":"disabled"}]}),
        Ok(Reading::Values(v)) => {
            json!({"tuple":[{"atom":"ok"},{"list":v.iter().map(|(p,v)| json!({"tuple":[part_json(p),value_json(v)]})).collect::<Vec<_>>()}]})
        }
        Err(error) => panic!("unmapped registry error {error:?}"),
    }
}
fn query(row: &Json) -> Queries {
    Queries::new(
        row["known_atoms"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect(),
        Default::default(),
    )
    .unwrap()
}
fn run(query: &mut Queries, backend: &impl Backend, input: &Json) -> Result<Json, Error> {
    let commands = input["commands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            let command = hex::decode(v["hex"].as_str().unwrap()).unwrap();
            match v["encoding"].as_str().unwrap() {
                "binary" => (),
                // These captured charlists have the same ASCII byte input. This
                // does not add arbitrary Erlang character terms to the Rust API.
                "charlist" => assert!(command.is_ascii()),
                _ => panic!("command encoding"),
            }
            command
        })
        .collect::<Vec<_>>();
    let commands = commands.iter().map(Vec::as_slice).collect::<Vec<_>>();
    query.limits.admit(&commands)?;
    if input["operation"] == "get_values" {
        return query.values(backend, &commands).map(|groups| json!(groups.iter().map(|rows| rows.iter().map(|row| json!({"entry":entry_json(&row.entry),"value":row_value(&row.value)})).collect::<Vec<_>>()).collect::<Vec<_>>()));
    }
    let found = match input["operation"].as_str().unwrap() {
        "filter" => query.filter(backend, &entries(&input["candidates"]), &commands),
        "find" => query.find(
            backend,
            &commands,
            Status::Enabled,
            &mut Budget::new(query.limits),
        ),
        "find_status" => {
            let status = match input["initial_status"].as_str().unwrap() {
                "enabled" => Status::Enabled,
                "disabled" => Status::Disabled,
                "any" => Status::Any,
                _ => panic!("initial status"),
            };
            query.find(backend, &commands, status, &mut Budget::new(query.limits))
        }
        _ => panic!("query operation"),
    }?;
    Ok(json!(found.iter().map(|group| json!({"entries":group.entries.iter().map(entry_json).collect::<Vec<_>>(),"datapoints":group.datapoints.as_ref().map(|v|v.iter().map(part_json).collect::<Vec<_>>())})).collect::<Vec<_>>()))
}

// Only recorded inputs configure this backend. Captured expected results and
// match-spec output are never supplied to the Rust parser/matcher.
struct NativeBoundary {
    current: RefCell<Vec<Entry>>,
    select: RefCell<VecDeque<Json>>,
    exists: RefCell<VecDeque<Json>>,
    reads: RefCell<VecDeque<Json>>,
    trace: RefCell<Vec<Json>>,
}
impl NativeBoundary {
    fn new(input: &Json) -> Self {
        let steps = |key| {
            input["script"][key]
                .as_array()
                .map(|v| v.iter().cloned().collect())
                .unwrap_or_default()
        };
        Self {
            current: RefCell::new(entries(&input["entries"])),
            select: RefCell::new(steps("select")),
            exists: RefCell::new(steps("exists")),
            reads: RefCell::new(steps("reads")),
            trace: RefCell::new(vec![]),
        }
    }
}
impl Backend for NativeBoundary {
    fn select(
        &self,
        command: &Command,
        _index: usize,
        budget: &mut Budget,
    ) -> Result<Vec<Entry>, Error> {
        if let Some(step) = self.select.borrow_mut().pop_front() {
            assert!(
                step.get("exception").is_none(),
                "native selection throw is not a Rust typed result"
            );
            *self.current.borrow_mut() = entries(&step["entries"]);
        }
        let current = self.current.borrow();
        if current.len() > budget.limits.parser.metrics {
            return Err(Error::Limit);
        }
        // Native boundary uses a real ordered_set whose first tuple field is
        // the name. Preserve its uniqueness/order independently of input order.
        let ordered = current
            .iter()
            .map(|e| (e.name.clone(), e))
            .collect::<BTreeMap<_, _>>();
        let selected = select_entries(command, ordered.into_values(), budget)?;
        self.trace.borrow_mut().push(json!({"operation":"select","entries":current.iter().map(entry_json).collect::<Vec<_>>(),"selected":selected.iter().map(entry_json).collect::<Vec<_>>()}));
        Ok(selected)
    }
    fn exists(&self, requested: &Name) -> Result<bool, ReadError> {
        let present = if let Some(step) = self.exists.borrow_mut().pop_front() {
            assert_eq!(name(&step["name"]), *requested);
            step["present"].as_bool().unwrap()
        } else {
            self.current.borrow().iter().any(|e| e.name == *requested)
        };
        self.trace
            .borrow_mut()
            .push(json!({"operation":"exists","name":name_json(requested),"present":present}));
        Ok(present)
    }
    fn read(&self, requested: &Name, points: &Points) -> Result<Reading, ReadError> {
        let step = self
            .reads
            .borrow_mut()
            .pop_front()
            .expect("recorded read input");
        assert_eq!(name(&step["name"]), *requested);
        assert_eq!(step["points"], points_json(points));
        let result = read_value(&step["outcome"]);
        self.trace.borrow_mut().push(json!({"operation":"read","name":name_json(requested),"points":points_json(points),"returned":returned(&result)}));
        result
    }
}
fn check_result(row: &Json, actual: Result<Json, Error>) {
    if let Some(expected) = row["expected"].get("ok") {
        assert_eq!(actual.unwrap(), *expected, "{}", row["id"]);
    } else {
        // Native error classes/reasons stay in the capture. The public Rust
        // grammar normalizes these supported parse failures to InvalidRule.
        let index = match row["id"].as_str().unwrap() {
            "invalid_status_no_select"
            | "unknown_datapoint_no_select"
            | "real_unknown_datapoint" => 0,
            "later_parse_failure_zero_reads" => 1,
            _ => panic!("unclassified native exception: {}", row["id"]),
        };
        assert_eq!(
            row["expected"]["exception"],
            row["input"]["expect_exception"]
        );
        assert_eq!(
            actual,
            Err(Error::Parse {
                command: index,
                source: routing::Error::InvalidRule
            })
        );
    }
}
fn known_after(row: &Json, query: &Queries) {
    if row["expected"].get("ok").is_none() {
        return;
    }
    let domain = row["input"]["atom_candidates"].as_array().unwrap();
    let known = query
        .context
        .atom_capacities()
        .map(|(name, _)| name)
        .collect::<BTreeSet<_>>();
    let actual = domain
        .iter()
        .filter(|v| known.contains(v.as_str().unwrap()))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(
        json!(actual),
        row["known_atoms_after"],
        "atom domain: {}",
        row["id"]
    );
}

#[test]
fn captured_grouped_metrics_results_and_supported_callback_traces_match() {
    let fixture = fixture();
    let rows = fixture["boundary"].as_array().unwrap();
    assert_eq!(rows.len(), 42);
    let mut represented = 0;
    let mut native_only = Vec::new();
    for row in rows {
        let id = row["id"].as_str().unwrap();
        if matches!(
            id,
            "later_selection_throw_zero_reads" | "thrown_read_aborts_later_rows"
        ) {
            // These native observations remain explicit, not recast as typed
            // Store errors or invented Rust exception-class equivalence.
            assert_eq!(
                row["expected"]["exception"],
                row["input"]["expect_exception"]
            );
            assert_eq!(
                row["trace"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v["operation"].clone())
                    .collect::<Vec<_>>(),
                *row["input"]["expect_operations"].as_array().unwrap()
            );
            native_only.push(id);
            continue;
        }
        let backend = NativeBoundary::new(&row["input"]);
        let mut query = query(row);
        check_result(row, run(&mut query, &backend, &row["input"]));
        known_after(row, &query);
        // The compact fixture intentionally projects out native_patterns:
        // Rust has no ETS match-spec wire representation. All represented
        // operation order, arguments, selected rows and returns compare exactly.
        assert_eq!(json!(*backend.trace.borrow()), row["trace"], "trace: {id}");
        represented += 1;
    }
    assert_eq!(represented, 40);
    assert_eq!(
        native_only,
        [
            "later_selection_throw_zero_reads",
            "thrown_read_aborts_later_rows"
        ]
    );
}

struct ReplayClock {
    at: Instant,
    elapsed: AtomicI64,
}
impl Clock for ReplayClock {
    fn now(&self) -> Time {
        Time {
            monotonic: self.at,
            unix_microseconds: 1_258_000_000_000_000
                + i128::from(self.elapsed.load(Ordering::Relaxed)) * 1000,
        }
    }
}
fn replace_time(groups: &mut Json, bound: &Json, expected_ms: i64) {
    let mut occurrences = 0;
    for group in groups.as_array_mut().unwrap() {
        for row in group.as_array_mut().unwrap() {
            if row["entry"]["name"] != bound["name"] {
                continue;
            }
            for value in row["value"]["values"].as_array_mut().unwrap() {
                if value["point"] == bound["point"] {
                    assert_eq!(
                        value["value"]["integer"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap(),
                        expected_ms
                    );
                    value["value"] = json!({"measured_elapsed_ms":true});
                    occurrences += 1;
                }
            }
        }
    }
    assert_eq!(occurrences, 1);
}

#[test]
fn captured_real_scalar_registry_queries_match_with_measured_elapsed_time() {
    let fixture = fixture();
    let rows = fixture["real_registry"].as_array().unwrap();
    assert_eq!(rows.len(), 14);
    let mut measured = 0;
    for row in rows {
        assert!(row["trace"].is_null());
        let clock = Arc::new(ReplayClock {
            at: Instant::now(),
            elapsed: AtomicI64::new(0),
        });
        let store = Store::with_clock(reporter::Limits::default(), clock.clone()).unwrap();
        for input in row["input"]["entries"].as_array().unwrap() {
            let entry = decode_entry(input);
            let kind = match entry.kind.as_str() {
                "counter" => Kind::Counter,
                "gauge" => Kind::Gauge,
                _ => panic!("real scalar kind"),
            };
            store.create(&entry.name, kind, true).unwrap();
            store
                .update(&entry.name, &raw_value(&input["value"]))
                .unwrap();
            if !entry.enabled {
                store.set_enabled(&entry.name, false).unwrap();
            }
        }
        clock.elapsed.store(17, Ordering::Relaxed);
        let mut query = query(row);
        let actual = run(&mut query, &store, &row["input"]);
        known_after(row, &query);
        let bounds = row["time_bounds"].as_array().unwrap();
        if bounds.is_empty() {
            check_result(row, actual);
        } else {
            assert_eq!(row["id"], "real_default_timing");
            assert_eq!(bounds.len(), 1);
            let mut actual = actual.unwrap();
            let mut expected = row["expected"]["ok"].clone();
            for bound in bounds {
                let integer = |key| bound[key].as_str().unwrap().parse::<i64>().unwrap();
                let observed = integer("observed_ms");
                assert!(integer("lower_ms") <= observed && observed <= integer("upper_ms"));
                assert_eq!(bound["point"], json!({"atom":"ms_since_reset"}));
                replace_time(&mut expected, bound, observed);
                replace_time(&mut actual, bound, 17);
                measured += 1;
            }
            assert_eq!(actual, expected);
        }
        let state = store.lock();
        assert!(
            !state.owned
                && !state.chain_events_owned
                && !state.pool_probe_owned
                && !state.runtime_probe_owned
        );
        assert!(state.cache.is_empty());
    }
    assert_eq!(measured, 1);
}
