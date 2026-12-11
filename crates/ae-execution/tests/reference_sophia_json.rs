use ae_execution::contracts::sophia_json::{self, Class, Failure, Profile, Term};
use ae_vm_fate::{
    Error, Limits,
    maps::{
        Traversal,
        order::{Mixing, WordSize},
    },
};
use serde_json::{Value as J, json};
use std::{borrow::Cow, collections::BTreeMap, sync::LazyLock};

static FIXTURE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_sophia_json.json")).unwrap()
});
static RAW_MAPS: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_raw_map_terms.json")).unwrap()
});
fn term(v: &J, reverse_maps: bool) -> Term<'static> {
    if let Some(v) = v.get("integer") {
        return Term::Integer(Cow::Owned(v.as_str().unwrap().parse().unwrap()));
    }
    if let Some(v) = v.get("atom") {
        return Term::Atom(Cow::Owned(v.as_str().unwrap().to_owned()));
    }
    if let Some(v) = v.get("binary") {
        return Term::Binary(Cow::Owned(hex::decode(v.as_str().unwrap()).unwrap()));
    }
    if let Some(v) = v.get("float_bits") {
        return Term::FloatBits(u64::from_be_bytes(
            hex::decode(v.as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        ));
    }
    if let Some(n) = v.get("bits") {
        return Term::Bitstring {
            bytes: Cow::Owned(hex::decode(v["padded"].as_str().unwrap()).unwrap()),
            tail_bits: (n.as_u64().unwrap() % 8) as u8,
        };
    }
    if let Some(v) = v.get("improper") {
        return Term::Improper(
            vec![term(&v[0], reverse_maps)],
            Box::new(term(&v[1], reverse_maps)),
        );
    }
    if let Some(v) = v.get("tuple") {
        return Term::Tuple(
            v.as_array()
                .unwrap()
                .iter()
                .map(|t| term(t, reverse_maps))
                .collect(),
        );
    }
    if let Some(v) = v.get("list") {
        return Term::List(
            v.as_array()
                .unwrap()
                .iter()
                .map(|t| term(t, reverse_maps))
                .collect(),
        );
    }
    if let Some(v) = v.get("map") {
        let mut pairs: Vec<_> = v
            .as_array()
            .unwrap()
            .iter()
            .map(|p| (term(&p[0], reverse_maps), term(&p[1], reverse_maps)))
            .collect();
        if reverse_maps {
            pairs.reverse();
        }
        return Term::Map(pairs);
    }
    panic!("unknown term {v}")
}
fn encoded(v: &Term<'_>) -> J {
    match v {
        Term::Integer(v) => json!({"integer":v.to_string()}),
        Term::Atom(v) => json!({"atom":v}),
        Term::Binary(v) => json!({"binary":hex::encode_upper(v)}),
        Term::FloatBits(v) => json!({"float_bits":hex::encode_upper(v.to_be_bytes())}),
        Term::Bitstring { bytes, tail_bits } => {
            json!({"bits":(bytes.len()-1)*8+usize::from(*tail_bits),"padded":hex::encode_upper(bytes)})
        }
        Term::Tuple(v) => json!({"tuple":v.iter().map(encoded).collect::<Vec<_>>()}),
        Term::List(v) => json!({"list":v.iter().map(encoded).collect::<Vec<_>>()}),
        Term::Improper(v, t) => v.iter().rev().fold(
            encoded(t),
            |tail, head| json!({"improper":[encoded(head),tail]}),
        ),
        Term::Map(v) => {
            let mut pairs: Vec<_> = v
                .iter()
                .map(|(k, v)| json!([encoded(k), encoded(v)]))
                .collect();
            // Map field order is not observable; converted map *lists* retain
            // their exact order. Do not sort any list or native traversal.
            pairs.sort_by_key(|p| p[0].to_string());
            json!({"map":pairs})
        }
    }
}
fn expected(v: &J) -> J {
    if v["kind"] == "ok" {
        json!({"kind":"ok","value":encoded(&term(&v["value"],false))})
    } else {
        json!({"kind":"exception","class":v["class"],"reason":encoded(&term(&v["reason"],false))})
    }
}
fn result(v: Result<Term<'_>, Failure<'_>>) -> J {
    match v {
        Ok(v) => json!({"kind":"ok","value":encoded(&v)}),
        Err(Failure::Native { class, reason }) => {
            json!({"kind":"exception","class":match class {Class::Error=>"error",Class::Throw=>"throw"},"reason":encoded(&reason)})
        }
        Err(Failure::Operational(e)) => panic!("operational failure: {e:?}"),
    }
}
fn profile() -> Profile {
    profile_for(&FIXTURE)
}
fn profile_for(fixture: &J) -> Profile {
    let p = &fixture["ordering_profile"];
    assert_eq!(p["word_size"], 64);
    let atoms: BTreeMap<_, _> = p["atoms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r[0].as_str().unwrap().to_owned(),
                r[1].as_u64().unwrap() as u32,
            )
        })
        .collect();
    let zero = Term::Integer(Cow::Owned(0.into()));
    let mut profiles: Vec<_> = [Mixing::Jenkins, Mixing::Crc32c]
        .into_iter()
        .map(|m| Profile::new(WordSize::Bits64, m, atoms.clone()).unwrap())
        .filter(|p0| {
            u64::from(p0.hash(&zero, Limits::default()).unwrap())
                == p["hash_zero"].as_u64().unwrap()
        })
        .collect();
    assert_eq!(profiles.len(), 1);
    profiles.pop().unwrap()
}
#[test]
fn raw_float_bitstring_and_cons_keys_match_original_hashes_and_exact_order() {
    let p = profile_for(&RAW_MAPS);
    let rows = RAW_MAPS["terms"].as_array().unwrap();
    assert_eq!(rows.len(), 45);
    let terms: Vec<_> = rows.iter().map(|r| term(&r["term"], true)).collect();
    for (i, a) in terms.iter().enumerate() {
        assert_eq!(
            u64::from(p.hash(a, Limits::default()).unwrap()),
            rows[i]["hash"].as_u64().unwrap(),
            "term {i}: {a:?}"
        );
        for (j, b) in terms.iter().enumerate() {
            let cmp = RAW_MAPS["comparisons"][i][j].as_i64().unwrap();
            let actual = p.indices(&[a, b], Traversal::TermSorted, Limits::default());
            if cmp == 0 {
                assert_eq!(
                    actual.unwrap_err(),
                    Error::InvalidMapKey,
                    "equal pair {i}/{j}"
                );
            } else {
                assert_eq!(
                    actual.unwrap().0,
                    if cmp < 0 { vec![0, 1] } else { vec![1, 0] },
                    "pair {i}/{j}"
                );
            }
        }
    }
    let rows = RAW_MAPS["map_observations"].as_array().unwrap();
    assert_eq!(rows.len(), 55);
    for row in rows {
        let keys: Vec<_> = row["sorted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| term(v, true))
            .collect();
        for (key, hash) in keys.iter().zip(row["hashes"].as_array().unwrap()) {
            assert_eq!(
                u64::from(p.hash(key, Limits::default()).unwrap()),
                hash.as_u64().unwrap(),
                "{} {key:?}",
                row["id"]
            );
        }
        let refs: Vec<_> = keys.iter().rev().collect();
        for (mode, field) in [
            (Traversal::TermSorted, "sorted"),
            (Traversal::ToList, "to_list"),
            (Traversal::Fold, "fold"),
        ] {
            let indices = p.indices(&refs, mode, Limits::default()).unwrap().0;
            let actual: Vec<_> = indices.iter().map(|&i| encoded(refs[i])).collect();
            let expected: Vec<_> = row[field]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| encoded(&term(v, false)))
                .collect();
            assert_eq!(actual, expected, "{} {mode:?}", row["id"]);
        }
    }
}
#[test]
fn raw_map_keys_preserve_original_sophia_validation_errors() {
    let p = profile_for(&RAW_MAPS);
    let rows = RAW_MAPS["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 55);
    for row in rows {
        for reverse in [false, true] {
            let t = term(&row["type"], reverse);
            let v = term(&row["input"], reverse);
            assert_eq!(
                result(sophia_json::prepare_for_json(&t, &v, &p, Limits::default())),
                expected(&row["result"]),
                "{} reverse={reverse}",
                row["id"]
            );
        }
    }
}
#[test]
fn raw_cons_normalization_and_ordering_limits_preserve_input() {
    let p = profile_for(&RAW_MAPS);
    let int = |n: i64| Term::Integer(Cow::Owned(n.into()));
    let tail = Term::Atom(Cow::Borrowed("tail"));
    let forms = [
        (
            Term::Improper(vec![int(1)], Box::new(Term::List(vec![int(2)]))),
            Term::List(vec![int(1), int(2)]),
        ),
        (Term::Improper(vec![], Box::new(int(1))), int(1)),
        (
            Term::Improper(
                vec![int(1)],
                Box::new(Term::Improper(vec![int(2)], Box::new(tail.clone()))),
            ),
            Term::Improper(vec![int(1), int(2)], Box::new(tail)),
        ),
    ];
    for (a, b) in &forms {
        assert_eq!(p.hash(a, Limits::default()), p.hash(b, Limits::default()));
        assert_eq!(
            p.indices(&[a, b], Traversal::TermSorted, Limits::default())
                .unwrap_err(),
            Error::InvalidMapKey
        );
    }
    let keys: Vec<_> = RAW_MAPS["terms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| term(&r["term"], true))
        .collect();
    let before = keys.clone();
    for key in &keys {
        for limits in [
            Limits {
                max_nodes: 0,
                ..Limits::default()
            },
            Limits {
                max_bytes: 0,
                ..Limits::default()
            },
        ] {
            // Payload-free terms can fit a zero-byte logical budget; every
            // term consumes a node. Exercise byte limits on the new variants.
            if limits.max_nodes == 0
                || matches!(
                    key,
                    Term::FloatBits(_) | Term::Bitstring { .. } | Term::Improper(..)
                )
            {
                assert_eq!(p.hash(key, limits), Err(Error::ResourceLimit));
            }
        }
        assert!(p.hash(key, Limits::default()).is_ok());
    }
    assert_eq!(keys, before);
}
#[test]
fn sophia_result_terms_and_native_validation_errors_match_original() {
    let p = profile();
    let rows = FIXTURE["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 102);
    let mut counts = [0; 3];
    for row in rows {
        let t = term(&row["type"], true);
        let v = term(&row["input"], true);
        let actual = sophia_json::prepare_for_json(&t, &v, &p, Limits::default());
        counts[match &actual {
            Ok(_) => 0,
            Err(Failure::Native {
                class: Class::Throw,
                ..
            }) => 1,
            _ => 2,
        }] += 1;
        assert_eq!(result(actual), expected(&row["result"]), "{}", row["id"]);
    }
    assert_eq!(counts, [70, 23, 9]);
}
#[test]
fn raw_sophia_map_hashes_and_traversal_match_original_runtime() {
    let p = profile();
    let rows = FIXTURE["map_observations"].as_array().unwrap();
    assert_eq!(rows.len(), 38);
    for row in rows {
        let keys: Vec<_> = row["sorted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| term(v, true))
            .collect();
        for (key, expected) in keys.iter().zip(row["hashes"].as_array().unwrap()) {
            assert_eq!(
                u64::from(p.hash(key, Limits::default()).unwrap()),
                expected.as_u64().unwrap(),
                "{} {key:?}",
                row["id"]
            );
        }
        let refs: Vec<_> = keys.iter().rev().collect();
        for (mode, field) in [
            (Traversal::ToList, "to_list"),
            (Traversal::TermSorted, "sorted"),
        ] {
            let (indices, _) = p.indices(&refs, mode, Limits::default()).unwrap();
            let actual: Vec<_> = indices.into_iter().map(|i| encoded(refs[i])).collect();
            let expected: Vec<_> = row[field]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| encoded(&term(v, false)))
                .collect();
            assert_eq!(actual, expected, "{} {mode:?}", row["id"]);
        }
    }
}
#[test]
fn conversion_resource_stops_preserve_inputs_and_retry_to_native_results() {
    let p = profile();
    for id in [
        "{integer_map,80}",
        "nested_map",
        "long_error",
        "some_word",
        "list_improper",
    ] {
        let row = FIXTURE["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == id)
            .unwrap();
        let t = term(&row["type"], true);
        let v = term(&row["input"], true);
        let before = (t.clone(), v.clone());
        for dimension in 0..3 {
            let mut stopped = false;
            let mut passed = false;
            for allowance in [
                0,
                1,
                4,
                16,
                64,
                256,
                1024,
                4096,
                16384,
                65536,
                262144,
                1_000_000,
                64 * 1024 * 1024,
            ] {
                let mut limits = Limits::default();
                match dimension {
                    0 => limits.max_nodes = allowance,
                    1 => limits.max_bytes = allowance,
                    _ => limits.max_depth = allowance.min(256),
                }
                let got = sophia_json::prepare_for_json(&t, &v, &p, limits);
                if matches!(got, Err(Failure::Operational(Error::ResourceLimit))) {
                    stopped = true;
                } else {
                    assert_eq!(
                        result(got),
                        expected(&row["result"]),
                        "{id} dimension {dimension}"
                    );
                    passed = true;
                    break;
                }
                assert_eq!((&t, &v), (&before.0, &before.1));
            }
            assert!(stopped && passed, "{id} dimension {dimension}");
        }
        assert_eq!((&t, &v), (&before.0, &before.1));
    }
}
#[test]
fn partial_bitstring_and_improper_list_diagnostics_match_otp() {
    use ae_vm_fate::diagnostic::{self, Style};
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/erlang_raw_term_diagnostics.json")).unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 672);
    for (i, row) in rows.iter().enumerate() {
        let value = term(&row["term"], false);
        let style = if row["kind"] == "pretty" {
            Style::Pretty
        } else {
            Style::Write
        };
        let (actual, _) = diagnostic::format(
            &value,
            style,
            row["depth"].as_i64().unwrap() as i32,
            row["column"].as_u64().unwrap() as usize,
            Limits::default(),
        )
        .unwrap();
        assert_eq!(
            actual,
            hex::decode(row["output"].as_str().unwrap()).unwrap(),
            "row {i}: {row}"
        );
    }
}
