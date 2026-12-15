use ae_codec::uri::{BadScheme, Scheme, encode, scheme_validation_fun};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/erlang_uri.json")).unwrap()
}

#[test]
fn original_binary_and_list_path_parts_keep_unreserved_elements() {
    let data = fixture();
    let binaries: Vec<(Vec<u8>, Vec<u8>)> =
        serde_json::from_value(data["binaries"].clone()).unwrap();
    let lists: Vec<(Vec<u32>, Vec<u32>)> = serde_json::from_value(data["lists"].clone()).unwrap();
    assert_eq!((binaries.len(), lists.len()), (6, 8));
    assert!(
        binaries
            .iter()
            .any(|(input, _)| input.iter().copied().eq(0..=255))
    );
    assert!(lists.iter().any(|(input, _)| input.contains(&0x10ffff)));
    for (input, expected) in binaries {
        assert_eq!(encode(&input).unwrap(), expected, "{input:?}");
    }
    for (input, expected) in lists {
        assert_eq!(encode(&input).unwrap(), expected, "{input:?}");
    }
}

fn decode(term: &Value) -> (u64, String) {
    let points: Vec<u32> = serde_json::from_value(term[1].clone()).unwrap();
    let text = points
        .into_iter()
        .map(|cp| char::from_u32(cp).unwrap())
        .collect();
    (term[0].as_u64().unwrap(), text)
}

fn scheme(term: &(u64, String)) -> Scheme<'_> {
    match term.0 {
        0 => Scheme::List(&term.1),
        1 => Scheme::Binary(&term.1),
        _ => panic!("unexpected scheme representation"),
    }
}

#[test]
fn original_scheme_validation_preserves_case_mapping_type_and_rejected_input() {
    let data = fixture();
    let rows = data["schemes"].as_array().unwrap();
    assert_eq!(rows.len(), 18);
    for row in rows {
        let terms: Vec<_> = row[0].as_array().unwrap().iter().map(decode).collect();
        let allowed: Vec<_> = terms.iter().map(scheme).collect();
        let input = decode(&row[1]);
        let check = scheme_validation_fun(&allowed);
        let expected = match row[2].as_u64().unwrap() {
            1 => Ok(()),
            0 => Err(BadScheme(scheme(&input))),
            _ => panic!("unexpected scheme result"),
        };
        assert_eq!(check(scheme(&input)), expected, "{row}");
    }
}
