use super::*;

const RECORDS: &str = include_str!("../../tests/fixtures/mnesia_node_records.json");
const FROM: &str = "nonode@nohost";
const TO: &str = "aeternity@localhost";

#[test]
fn captured_schema_and_transaction_records_preserve_unrelated_bytes() {
    let rows: Vec<serde_json::Value> = serde_json::from_str(RECORDS).unwrap();
    assert_eq!(rows.len(), 5);
    for row in rows {
        let input = hex::decode(row["record"].as_str().unwrap()).unwrap();
        let offsets = row["offsets"].as_array().unwrap();
        let mut expected = input.clone();
        // Offsets identify specific fields, excluding the node inside both TIDs.
        for offset in offsets.iter().rev() {
            let i = offset.as_u64().unwrap() as usize;
            assert_eq!(&input[i..i + 15], b"w\rnonode@nohost");
            expected.splice(i..i + 15, *b"w\x13aeternity@localhost");
        }
        let out = rename_node_in_record(&input, FROM, TO).unwrap();
        assert_eq!(out.replacements, offsets.len(), "{}", row["kind"]);
        assert_eq!(out.bytes, expected, "{}", row["kind"]);
        assert_eq!(
            rename_node_in_record(&out.bytes, FROM, TO)
                .unwrap()
                .replacements,
            0
        );
        assert_eq!(
            rename_node_in_record(&out.bytes, TO, FROM).unwrap().bytes,
            input
        );
        for end in 0..input.len() {
            assert!(rename_node_in_record(&input[..end], FROM, TO).is_err());
        }
    }
}

#[test]
fn table_copy_version_and_cookie_follow_the_original_field_shapes() {
    let input = b"\x83h\x03w\x06schemaw\x01xl\0\0\0\x05\
        h\x02w\x0erocksdb_copiesl\0\0\0\x01d\0\x01xj\
        h\x02w\x06cookieh\x02w\x01xv\0\x01x\
        h\x02w\x07versionh\x02a\x02h\x02s\x01xw\x01x\
        h\x02w\x0bram_optionsl\0\0\0\x02w\x01xw\x01yj\
        h\x02w\x04datam\0\0\0\x03w\x01xj";
    let out = rename_node_in_record(input, "x", "zz").unwrap();
    assert_eq!(out.replacements, 3);
    assert_eq!(
        out.bytes,
        b"\x83h\x03w\x06schemaw\x01xl\0\0\0\x05\
        h\x02w\x0erocksdb_copiesl\0\0\0\x01d\0\x02zzj\
        h\x02w\x06cookieh\x02w\x01xv\0\x02zz\
        h\x02w\x07versionh\x02a\x02h\x02s\x02zzw\x01x\
        h\x02w\x0bram_optionsl\0\0\0\x02w\x01xw\x01yj\
        h\x02w\x04datam\0\0\0\x03w\x01xj"
    );
}

#[test]
fn commits_scope_schema_ops_and_copy_lists_to_the_matching_node() {
    let input = b"\x83h\x08w\x06commitw\x01xw\x0epresume_commit\
        l\0\0\0\x01w\x01xjl\0\0\0\x01w\x01xjl\0\0\0\x01w\x01xjw\x01x\
        l\0\0\0\x02h\x04w\x02opw\x01xl\0\0\0\x01h\x02w\x01xl\0\0\0\x01w\x01xjjw\x01x\
        h\x02w\x02opw\x01xj";
    let out = rename_node_in_record(input, "x", "y").unwrap();
    assert_eq!(out.replacements, 3);
    assert_eq!(
        out.bytes,
        b"\x83h\x08w\x06commitw\x01yw\x0epresume_commit\
        l\0\0\0\x01w\x01xjl\0\0\0\x01w\x01yjl\0\0\0\x01w\x01xjw\x01x\
        l\0\0\0\x02h\x04w\x02opw\x01xl\0\0\0\x01h\x02w\x01xl\0\0\0\x01w\x01yjjw\x01x\
        h\x02w\x02opw\x01xj"
    );
    assert_eq!(
        rename_node_in_record(&out.bytes, "x", "z").unwrap().bytes,
        out.bytes
    );
}

#[test]
fn ambiguous_or_unsupported_records_return_no_partial_result() {
    let duplicate = b"\x83h\x03w\x06schemaw\x01xl\0\0\0\x02\
        h\x02w\x01al\0\0\0\x01w\x01xjh\x02w\x01ajj";
    assert_eq!(
        rename_node_in_record(duplicate, "x", "y"),
        Err(Error::DuplicateProperty)
    );
    let decision = b"\x83h\x05w\x08decisionjjl\0\0\0\x01w\x01xjj";
    assert_eq!(
        rename_node_in_record(decision, "a", "b"),
        Err(Error::UnexpectedDiscNodes)
    );
    let mut extra = decision.to_vec();
    extra.push(106);
    assert_eq!(
        rename_node_in_record(&extra, "x", "y"),
        Err(Error::Malformed)
    );
    assert_eq!(
        rename_node_in_record(decision, "x", &"y".repeat(256)),
        Err(Error::InvalidName)
    );
    for invalid in [&b"\x83P\0\0\0\x01"[..], b"\x83j", b"\x83h\x01w\x01\xff"] {
        assert!(rename_node_in_record(invalid, "a", "b").is_err());
    }
    for oversized in [
        b"\x83l\xff\xff\xff\xff".to_vec(),
        vec![0; MAX_BYTES + 1],
        [vec![131], b"h\x01".repeat(MAX_DEPTH + 2), vec![106]].concat(),
    ] {
        assert_eq!(
            rename_node_in_record(&oversized, "a", "b"),
            Err(Error::Limit)
        );
    }
}
