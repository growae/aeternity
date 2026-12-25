use super::*;
use serde_json::{Value, json};
use std::sync::LazyLock;

static NATIVE: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_window_queries.json"
    ))
    .unwrap()
});

#[test]
fn native_search_replacement_prefix_and_next_rotation_match() {
    assert_eq!(Window::<usize>::default().keep(), 10);
    let rows = NATIVE["operations"].as_array().unwrap();
    assert_eq!(rows.len(), 220);
    for input in rows {
        let field = |i: usize| input[i].as_u64().unwrap() as usize;
        let mut log = Window::new(field(0)).unwrap();
        for i in 1..=field(1) {
            log.add(i)
        }
        for _ in 0..field(2) {
            log.pop();
        }
        log.change_keep(field(3)).unwrap();
        let key = field(4);
        let matches = |id: &usize| id % 4 == key;
        let contents = |w: &Window<usize>| json!(w.iter().copied().collect::<Vec<_>>());
        assert_eq!(contents(&log), input[5]);
        let first = log.iter().copied().find(matches);
        assert_eq!(first.map_or(-1, |i| i as i64), input[6]);
        assert_eq!(log.iter().any(matches), first.is_some());
        let mut changed = log.clone();
        assert_eq!(changed.replace_first(matches, 100), first);
        assert_eq!(contents(&changed), input[7]);
        let visited = log.fold_until(Vec::new(), |mut seen, item| {
            seen.push(*item);
            if seen.len() == key + 1 {
                ControlFlow::Break(seen)
            } else {
                ControlFlow::Continue(seen)
            }
        });
        assert_eq!(json!(visited), input[11]);
        let taken = log
            .take_before(matches)
            .map_or_else(|| json!([-1]), |ids| json!(ids));
        assert_eq!(taken, input[8]);
        assert_eq!(contents(&log), input[9]);
        log.add(101);
        log.add(102);
        assert_eq!(contents(&log), input[10]);
    }
}

#[test]
fn native_info_lookup_and_selection_distinguish_missing_fields_and_non_maps() {
    use crate::options::Value as Term;
    let missing = Term::atom("undefined");
    let x = Term::atom("x");
    let y = Term::atom("y");
    let x1 = (x.clone(), Term::integer(1));
    let x2 = (x.clone(), Term::integer(2));
    let y2 = (y.clone(), Term::integer(2));
    let conditions: &[&[_]] = &[
        &[],
        &[x1.clone()],
        &[x2.clone()],
        &[(x, missing.clone())],
        &[(y.clone(), missing.clone())],
        &[x1.clone(), y2.clone()],
        &[x1.clone(), x2.clone()],
        &[x1.clone(), x1.clone()],
        &[(Term::atom("z"), missing.clone())],
    ];
    fn fields(row: &(usize, Vec<Term>)) -> Option<&BTreeMap<Term, Term>> {
        if let Some(Term::Map(m)) = row.1.first() {
            Some(m)
        } else {
            None
        }
    }
    let mut log = Window::new(4).unwrap();
    let cases = NATIVE["maps"].as_array().unwrap();
    assert_eq!(cases.len(), 19);
    for (id, results) in cases.iter().enumerate() {
        if id > 0 {
            let info = match id % 6 {
                0 => vec![Term::Map([x1.clone(), y2.clone()].into())],
                1 => vec![Term::Map([x1.clone()].into())],
                2 => vec![Term::Map([x2.clone(), (y.clone(), missing.clone())].into())],
                3 => vec![Term::Map([y2.clone()].into())],
                4 => vec![Term::atom("not_a_map")],
                _ => vec![],
            };
            log.add((id, info));
        }
        assert_eq!(results.as_array().unwrap().len(), conditions.len());
        for (i, query) in conditions.iter().enumerate() {
            let found = match log.info_find(fields, query, &missing) {
                Ok(Some((n, _))) => *n as i64,
                Ok(None) => -1,
                Err(MissingInfo) => -2,
            };
            let ids = log
                .info_select(fields, query, &missing)
                .into_iter()
                .map(|row| row.0)
                .collect::<Vec<_>>();
            assert_eq!(json!([found, ids]), results[i], "{id}/{i}");
        }
    }
}
