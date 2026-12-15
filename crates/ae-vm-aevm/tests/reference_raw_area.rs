use ae_vm_aevm::{
    execution::Stop,
    memory::Memory,
    raw_area::{Words, get_area, write_area},
};
use num_bigint::{BigInt, BigUint};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/erlang_raw_areas.json")).unwrap()
}

fn words(value: &Value) -> Words {
    value
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.parse().unwrap(), v.as_str().unwrap().parse().unwrap()))
        .collect()
}

fn input(row: &Value) -> (BigInt, Vec<u8>) {
    let address = row["from"].as_str().unwrap().parse().unwrap();
    let bytes = hex::decode(row["bytes"].as_str().unwrap()).unwrap();
    (address, bytes)
}

#[test]
fn raw_area_reads_and_writes_match_original_integer_maps() {
    let cases = fixture();
    let rows = cases["areas"].as_array().unwrap();
    assert_eq!(rows.len(), 55);
    for row in rows {
        let (from, bytes) = input(row);
        let mut map = words(&row["initial"]);
        // Include one byte on each side to check partial-word preservation.
        let start = &from - 1u8;
        let size = bytes.len() + 2;
        let before = get_area(&start, size, &map, size).unwrap();
        assert_eq!(
            hex::encode(before),
            row["before"].as_str().unwrap(),
            "{row}"
        );
        write_area(&from, &bytes, &mut map, bytes.len()).unwrap();
        assert_eq!(map, words(&row["written"]), "{row}");
        let after = get_area(&start, size, &map, size).unwrap();
        assert_eq!(hex::encode(after), row["after"].as_str().unwrap(), "{row}");
        assert_eq!(
            get_area(&from, bytes.len(), &map, bytes.len()).unwrap(),
            bytes,
            "{row}"
        );
    }
}

#[test]
fn raw_area_limits_reject_before_writing_and_retry_matches_original() {
    let cases = fixture();
    for row in cases["areas"].as_array().unwrap() {
        let (from, bytes) = input(row);
        let Some(limit) = bytes.len().checked_sub(1) else {
            continue;
        };
        let original = words(&row["initial"]);
        let mut map = original.clone();
        assert_eq!(
            get_area(&from, bytes.len(), &map, limit),
            Err(Stop::ResourceLimit)
        );
        assert_eq!(
            write_area(&from, &bytes, &mut map, limit),
            Err(Stop::ResourceLimit)
        );
        assert_eq!(map, original, "{row}");
        write_area(&from, &bytes, &mut map, bytes.len()).unwrap();
        assert_eq!(map, words(&row["written"]), "{row}");
    }
    assert_eq!(
        get_area(&0.into(), usize::MAX, &Words::new(), usize::MAX),
        Err(Stop::ResourceLimit)
    );
}

#[test]
fn raw_area_and_vm_memory_have_distinct_size_tracking() {
    let cases = fixture();
    let rows = cases["sizes"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    for row in rows {
        let (from, bytes) = input(row);
        let address = from.to_biguint().unwrap();
        let size: BigUint = row["vm_size"].as_str().unwrap().parse().unwrap();
        let mut map = Words::new();
        let mut reads = Memory::default();
        let mut writes = Memory::default();
        assert_eq!(
            reads.area(&address, bytes.len(), bytes.len()).unwrap(),
            get_area(&from, bytes.len(), &map, bytes.len()).unwrap()
        );
        assert_eq!(reads.size_in_words(), &size);
        assert!(reads.words().is_empty());
        write_area(&from, &bytes, &mut map, bytes.len()).unwrap();
        assert_eq!(map, words(&row["written"]), "{row}");
        writes.write_area(&address, &bytes);
        assert_eq!(writes.size_in_words(), &size);
        let actual: Words = writes
            .words()
            .iter()
            .map(|(address, word)| (address.clone().into(), word.unsigned().into()))
            .collect();
        assert_eq!(actual, map, "{row}");
    }
}
