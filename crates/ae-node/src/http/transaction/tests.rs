use super::*;
use ae_tx::{CanonicalTransaction, GaMeta, Spend, TransactionLeaf};
use ae_types::{AccountPublicKey, IdTag};
use serde_json::json;

fn input(row: &Value) -> Result<SignedTransaction<Transaction>, ae_tx::Error> {
    let wire = hex::decode(row["wire"].as_str().unwrap()).unwrap();
    if row["kind"] == "signed" {
        return SignedTransaction::decode(&wire);
    }
    let tx = Transaction::decode(&wire)?;
    let mut one = Signature([0; 64]);
    one.0[63] = 1;
    let mut two = Signature([0; 64]);
    two.0[63] = 2;
    Ok(SignedTransaction::new(
        tx,
        if row["kind"] == "pair" {
            vec![two, one, two]
        } else {
            vec![]
        },
    ))
}
#[test]
fn original_transaction_clients_cover_all_types_versions_and_signed_views() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_transaction_client.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    let rejections = fixture["rejections"].as_array().unwrap();
    assert_eq!(rows.len(), 1699);
    assert_eq!(rejections.len(), 243);
    let mut types = std::collections::BTreeSet::new();
    let mut versions = std::collections::BTreeSet::new();
    let (_, block) = api::decode(fixture["mined"]["block"].as_str().unwrap()).unwrap();
    let location = Location::Mined {
        height: fixture["mined"]["height"].as_u64().unwrap(),
        block: Hash256(block.try_into().unwrap()),
    };
    for row in rows {
        let id = row["id"].as_str().unwrap();
        let tx = input(row).unwrap_or_else(|e| panic!("{id}: {e:?}"));
        assert_eq!(
            tx.encode(),
            hex::decode(row["canonical"].as_str().unwrap()).unwrap(),
            "{id}"
        );
        assert_eq!(
            tx.hash().as_ref(),
            hex::decode(row["hash"].as_str().unwrap()).unwrap(),
            "{id}"
        );
        assert_eq!(
            unsigned(tx.transaction().view(), Limits::default()).unwrap(),
            row["inner"]["tx"],
            "unsigned {id}"
        );
        assert_eq!(
            signed(&tx, Location::Inner, Limits::default()).unwrap(),
            row["inner"],
            "inner {id}"
        );
        let mut expected = row["inner"].clone();
        expected["hash"] = row["metadata"]["hash"].clone();
        expected["encoded_tx"] = row["metadata"]["encoded_tx"].clone();
        expected["block_height"] = json!(-1);
        expected["block_hash"] = json!("none");
        assert_eq!(
            signed(&tx, Location::Pending, Limits::default()).unwrap(),
            expected,
            "pending {id}"
        );
        expected["block_height"] = fixture["mined"]["height"].clone();
        expected["block_hash"] = fixture["mined"]["block"].clone();
        assert_eq!(
            signed(&tx, location, Limits::default()).unwrap(),
            expected,
            "mined {id}"
        );
        types.insert(row["inner"]["tx"]["type"].as_str().unwrap());
        versions.insert((
            row["inner"]["tx"]["type"].as_str().unwrap(),
            row["inner"]["tx"]["version"].as_u64().unwrap(),
        ));
    }
    assert_eq!(types.len(), 27);
    assert_eq!(versions.len(), 31);
    for row in rejections {
        assert!(input(row).is_err(), "native rejection {}", row["id"]);
    }
}

#[test]
fn transaction_client_limits_reject_without_changing_canonical_data() {
    let mut spend =
        Spend::new(AccountPublicKey([1; 32]), Id::new(IdTag::Account, [2; 32])).unwrap();
    spend.set_amount(
        Unsigned::from_decimal("1606938044258990275541962092341162602522202993782792835301376")
            .unwrap(),
    );
    spend.set_payload(vec![0xff; 4096]);
    let mut tx = Transaction::new(TransactionLeaf::Spend(spend));
    let wrapper = Wrapper::GaMeta(GaMeta {
        account: AccountPublicKey([3; 32]),
        auth_data: vec![0; 16],
        abi_version: 3.into(),
        fee: 4.into(),
        gas: 5.into(),
        gas_price: 6.into(),
        ttl: None,
    });
    for _ in 0..8 {
        tx = tx.wrap(wrapper.clone(), vec![]);
    }
    let tx = SignedTransaction::new(tx, vec![]);
    let canonical = tx.encode();
    for limits in [
        Limits {
            layers: 7,
            ..Limits::default()
        },
        Limits {
            json_bytes: 1,
            ..Limits::default()
        },
        Limits {
            work_bytes: 1,
            ..Limits::default()
        },
    ] {
        assert_eq!(
            signed(&tx, Location::Pending, limits),
            Err(Error::ResourceLimit)
        );
    }
    let output = signed(&tx, Location::Pending, Limits::default()).unwrap();
    assert!(!output.as_object().unwrap().contains_key("signatures"));
    assert_eq!(canonical, tx.encode());
    let encoded = serde_json::to_vec(&output).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&encoded).unwrap(), output);
}

#[test]
fn pending_lists_budget_both_payload_and_encoded_transaction_as_base64() {
    let limits = Limits {
        json_bytes: 8 << 20,
        work_bytes: 64 << 20,
        ..Default::default()
    };
    let txs: Vec<_> = (1..=24u64)
        .map(|nonce| {
            let mut spend =
                Spend::new(AccountPublicKey([1; 32]), Id::new(IdTag::Account, [2; 32])).unwrap();
            spend.set_nonce(nonce.into());
            spend.set_payload(vec![b'Q'; 128 << 10]);
            SignedTransaction::new(Transaction::new(TransactionLeaf::Spend(spend)), vec![])
        })
        .collect();
    let page = list(&txs[..16], Location::Pending, limits).unwrap();
    let rows = page["transactions"].as_array().unwrap();
    assert_eq!(rows.len(), 16);
    assert_eq!(
        rows[15],
        signed(&txs[15], Location::Pending, limits).unwrap()
    );
    assert!(serde_json::to_vec(&page).unwrap().len() <= limits.json_bytes);
    // At 24 entries the two Base64 strings alone exceed 8 MiB with padding.
    assert_eq!(
        list(&txs, Location::Pending, limits),
        Err(Error::ResourceLimit)
    );
}

#[test]
fn mined_list_shares_only_block_metadata_and_preserves_limits() {
    let make = |sender| {
        let mut spend = Spend::new(
            AccountPublicKey([sender; 32]),
            Id::new(IdTag::Account, [9; 32]),
        )
        .unwrap();
        spend.set_amount(u64::from(sender).into());
        SignedTransaction::new(Transaction::new(TransactionLeaf::Spend(spend)), vec![])
    };
    let txs = [make(1), make(2), make(1)];
    let location = Location::Mined {
        height: u64::MAX,
        block: Hash256([7; 32]),
    };
    let limits = Limits::default();
    let expected: Vec<_> = txs
        .iter()
        .map(|tx| signed(tx, location, limits).unwrap())
        .collect();
    assert_eq!(
        list(&txs, location, limits).unwrap(),
        json!({"transactions": expected}),
    );
    // Compare the cumulative credits to rendering each item independently.
    let budget = Budget::strict(limits.json_bytes, limits.work_bytes);
    let mut object = Object::new(&budget).unwrap();
    let items = budget
        .array(&txs, |tx| {
            budget.input(tx.transaction().view(), limits)?;
            signed_with(tx, location, &budget, None)
        })
        .unwrap();
    object.insert("transactions", items).unwrap();
    let exact = Limits {
        json_bytes: limits.json_bytes - budget.json.get(),
        work_bytes: limits.work_bytes - budget.work.get(),
        ..limits
    };
    assert_eq!(list(&txs, location, exact).unwrap(), object.finish());
    for short in [
        Limits {
            json_bytes: exact.json_bytes - 1,
            ..exact
        },
        Limits {
            work_bytes: exact.work_bytes - 1,
            ..exact
        },
    ] {
        assert_eq!(list(&txs, location, short), Err(Error::ResourceLimit));
    }
}

#[test]
fn numeric_fields_keep_unsigned_precision_and_exact_resource_costs() {
    let mut values = vec![0, 1, u64::MAX];
    for bytes in 1..8 {
        let boundary = 1u64 << (8 * bytes);
        values.extend([boundary - 1, boundary]);
    }
    for value in values {
        let field = Unsigned::from(value);
        let width = field.as_bytes().len();
        // Object, one field key ("n"), then the canonical integer width.
        let json = 64 + (64 + 6) + (64 + 3 * width);
        let work = width * width;
        for small in [true, false] {
            let render = |bytes, units| {
                let budget = Budget::strict(bytes, units);
                let mut object = Object::new(&budget)?;
                if small {
                    object.small("n", value)?;
                } else {
                    object.number("n", &field)?;
                }
                Ok(object.finish())
            };
            assert_eq!(
                render(json, work).unwrap().to_string(),
                format!(r#"{{"n":{value}}}"#)
            );
            assert_eq!(render(json - 1, work), Err(Error::ResourceLimit));
            assert_eq!(render(json, work - 1), Err(Error::ResourceLimit));
        }
    }
    for decimal in [
        "18446744073709551616",
        "340282366920938463463374607431768211456",
    ] {
        let field = Unsigned::from_decimal(decimal).unwrap();
        let width = field.as_bytes().len();
        let budget = Budget::strict(64 + 3 * width, width * width);
        assert_eq!(budget.number(&field).unwrap().to_string(), decimal);
        assert_eq!((budget.json.get(), budget.work.get()), (0, 0));
    }
}

#[test]
fn pending_oracle_text_charges_normalized_json_before_emission() {
    for raw in [
        (0..=255u8).collect::<Vec<_>>(),
        "é𐀀\u{2028}\u{2029}\r\n\t\u{8}\u{c}\"\\\0"
            .as_bytes()
            .repeat(10),
        [0xed, 0xa0, b'x', 0xc0, 0x80, b'\n', 0xff].repeat(120),
    ] {
        let expected = super::super::text::binary(&raw);
        let encoded =
            super::super::response::escape_separators(serde_json::to_string(&expected).unwrap());
        let width = encoded.len() - 2 + 64;
        let work = 2 * raw.len();
        let render = |bytes, work| {
            let budget = Budget::strict(bytes, work);
            budget.string(&raw)
        };
        assert_eq!(render(width, work).unwrap(), Value::String(expected));
        assert_eq!(render(width - 1, work), Err(Error::ResourceLimit));
        assert_eq!(render(width, work - 1), Err(Error::ResourceLimit));
    }
}

#[test]
fn pending_list_shares_only_unused_reservation_after_work() {
    let spend = Spend::new(AccountPublicKey([1; 32]), Id::new(IdTag::Account, [2; 32])).unwrap();
    let txs = [SignedTransaction::new(
        Transaction::new(TransactionLeaf::Spend(spend)),
        vec![],
    )];
    let limits = Limits::default();
    let budget = Budget::strict(limits.json_bytes, limits.work_bytes);
    let expected = list_with(&txs, Location::Pending, limits, &budget).unwrap();
    let json = limits.json_bytes - budget.json.get();
    let work = limits.work_bytes - budget.work.get();
    let original = Limits {
        json_bytes: json,
        work_bytes: work,
        ..limits
    };
    // A previously accepted request can still use every byte of both credits.
    assert_eq!(pending_list(&txs, original).unwrap().body, expected);
    let short = Limits {
        work_bytes: work - 1,
        ..limits
    };
    assert_eq!(pending_list(&txs, short), Err(Error::ResourceLimit));

    // One less JSON credit requires both tree growth and the fixed output buffer to fit.
    let base = json - 1;
    let pooled = Limits {
        json_bytes: base,
        work_bytes: work + 3 * json - 2 * base,
        ..limits
    };
    assert_eq!(
        list(&txs, Location::Pending, pooled),
        Err(Error::ResourceLimit)
    );
    assert_eq!(pending_list(&txs, pooled).unwrap().body, expected);
    let short = Limits {
        work_bytes: pooled.work_bytes - 1,
        ..pooled
    };
    assert_eq!(pending_list(&txs, short), Err(Error::ResourceLimit));
}

#[test]
fn pending_oracle_text_releases_unused_capacity_only_once() {
    for raw in [vec![b'Q'; 4096], vec![0; 4096], vec![0xff; 4096]] {
        let (text, extra) = super::super::text::json_widths(&raw);
        let work = 2 * raw.len();
        let charge = 2 * (text + 64) + work;
        let render = |reserved| Budget {
            pending: Some(super::PendingBudget {
                remaining: std::cell::Cell::new(reserved),
                ..Default::default()
            }),
            ..Budget::strict(text + 64, work)
        };
        assert_eq!(render(charge - 1).string(&raw), Err(Error::ResourceLimit));
        let budget = render(charge);
        let Value::String(value) = budget.string(&raw).unwrap() else {
            panic!()
        };
        let p = budget.pending.unwrap();
        assert_eq!(
            p.remaining.get(),
            (2 * text).saturating_sub(value.capacity())
        );
        assert_eq!(p.escape_bytes.get(), extra);
        assert_eq!(
            (p.unused_growth.get(), budget.json.get(), budget.work.get()),
            (0, 0, 0)
        );
    }
}
