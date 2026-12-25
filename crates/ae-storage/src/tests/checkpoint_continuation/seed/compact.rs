use super::*;
use ae_codec::api::{ApiType, decode_as};
use serde_json::json;

mod payment_history;

// Compact Roma windows share all unchanged roots, account preimages and
// the last key's cumulative work. A block's hash also appears in the next
// block's parent field. The test supplies the final key hash independently.
// The first compact fixture supplies history for the registered windows.
macro_rules! capture_pins {
    ($(($height:literal, $test:ident, $tip:literal, $digest:literal),)+) => {
        const CAPTURES:&[(u64,&str,&str)]=&[
            (11285,
             "f731fb6762b759c26dda81c539545f785e4ea42c805b52bf6922959e75616a81",
             "2853648c48e022fa0a7a1915af217f128ac3b655976c84bf6c99bb66ea8b4f29"),
            $(($height,$tip,$digest),)+
        ];
    };
}
super::compact_windows!(capture_pins);

// Later captures store a single original account leaf in place of
// three copies of its fields. Unpack the Roma v1 tuple independently
// of the account decoder used to read the recovered state.
fn account_image(value: J) -> J {
    use ae_codec::rlp::{self, Rlp};
    use num_bigint::BigUint;
    if !value.is_string() {
        assert!(value.is_null() || value.is_object());
        return value;
    }
    let raw = bytes(&value);
    let Rlp::List(fields) = rlp::decode(&raw).unwrap() else {
        panic!("account tuple")
    };
    let [
        Rlp::Bytes(tag),
        Rlp::Bytes(version),
        Rlp::Bytes(nonce),
        Rlp::Bytes(balance),
    ] = fields.as_slice()
    else {
        panic!("Roma account leaf")
    };
    assert_eq!((*tag, *version), (&[10u8][..], &[1u8][..]));
    json!({"bytes":value,
           "nonce":BigUint::from_bytes_be(nonce).to_string(),
           "balance":BigUint::from_bytes_be(balance).to_string()})
}

// The first debit of an account can depend on a payment from an earlier
// checkpoint. Join the two signed spends across the intervening account
// deltas, including the opening key of the new window.
fn check_prior_credit(previous: &[J], rows: &[J], sample: &J) {
    use ae_tx::TransactionLeaf::Spend;
    let field = |key: &str| usize::try_from(sample[key].as_u64().unwrap()).unwrap();
    let debit = field("debit_row") - 1;
    let credit = previous.len() + debit - field("unchanged") - 1;
    let Block::Micro(incoming) = block(&previous[credit]) else {
        panic!()
    };
    let Block::Micro(outgoing) = block(&rows[debit]) else {
        panic!()
    };
    let signed = &incoming.transactions[field("credit_position")];
    assert_eq!(signed.hash(), hash(&sample["credit_hash"]));
    let Spend(funding) = signed.transaction().leaf() else {
        panic!()
    };
    let [payment] = outgoing.transactions.as_slice() else {
        panic!()
    };
    let Spend(spend) = payment.transaction().leaf() else {
        panic!()
    };
    assert_eq!(funding.recipient().value, spend.sender().0);
    let key = hex::encode(spend.sender().0);
    let intervening = previous[credit + 1..].iter().chain(&rows[..debit]);
    for row in intervening {
        assert!(
            row["accounts"]
                .as_array()
                .unwrap()
                .iter()
                .all(|a| a["key"] != key)
        );
    }
    let deposit = previous[credit]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["key"] == key)
        .unwrap();
    let withdrawal = rows[debit]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["key"] == key)
        .unwrap();
    assert_eq!(deposit["after_state"], withdrawal["before"]);
    let before = number(&deposit["before"]["balance"]);
    let funded = number(&deposit["after_state"]["balance"]);
    let cost = spend.amount().add(spend.fee());
    assert_eq!(before.add(funding.amount()), funded);
    assert!(before < cost);
    assert_eq!(
        funded.checked_sub(&cost).unwrap(),
        number(&withdrawal["after_state"]["balance"])
    );
    assert_eq!(deposit["before"]["nonce"], "0");
    assert_eq!(withdrawal["before"]["nonce"], "0");
    assert_eq!(spend.nonce(), &1u64.into());
    assert_eq!(withdrawal["after_state"]["nonce"], "1");
}

impl Checked {
    pub(in super::super) fn compact_cases() -> impl Iterator<Item = (u64, &'static str)> {
        CAPTURES.iter().skip(1).map(|&(end, tip, _)| (end, tip))
    }

    // Recover the opening account tree from consecutive deltas. Keep
    // the two extra channels at 11285 once, then fold subsequent events
    // in transaction order. from_6998 checks links, work and context, and
    // materialize reconstructs and checks every opening root from leaves.
    pub(in super::super) fn compact_case(end: u64) -> (Self, J, J) {
        let (mut rows, mut trees) = Self::through_10774();
        let mut channels = BTreeMap::from_iter(continuation::pairs(&trees["channels"]));
        let mut contracts = BTreeMap::from_iter(continuation::pairs(&trees["contracts"]));
        let mut names = BTreeMap::from_iter(continuation::pairs(&trees["names"]));
        let mut expiry = BTreeMap::from_iter(continuation::pairs(&trees["name_expiry"]));
        let (first, tip, _) = CAPTURES[0];
        let mut initial = Self::compact_window(rows.last().unwrap(), first, tip);
        rows.append(initial["rows"].as_array_mut().unwrap());
        let mut start = (first, tip);
        for (h, tip) in Self::compact_cases() {
            let opening = rows.last().unwrap();
            assert_eq!(opening["height"], start.0);
            assert_eq!(opening["hash"], start.1);
            let mut fixture = Self::compact_window(opening, h, tip);
            if start.0 == first {
                for (key, value) in continuation::pairs(&fixture["layout"]["added"]) {
                    assert!(channels.insert(key, value).is_none());
                }
            }
            if h == end {
                if let Some(sample) = fixture["payments"].get("account_trace") {
                    payment_history::check(&rows, fixture["rows"].as_array().unwrap(), sample);
                }
                if let Some(sample) = fixture["payments"].get("prior_credit") {
                    check_prior_credit(&rows, fixture["rows"].as_array().unwrap(), sample);
                }
                let opening = opening.clone();
                let layout = &mut fixture["layout"];
                for (tree, leaves) in [
                    ("channels", channels),
                    ("contracts", contracts),
                    ("names", names),
                    ("name_expiry", expiry),
                ] {
                    trees[tree] = J::Array(
                        leaves.into_iter()
                        .map(|(key, raw)| json!({"key":hex::encode(key),"value":hex::encode(raw)}))
                        .collect(),
                    );
                }
                let checked = Self::from_6998(
                    Layout {
                        height: start.0,
                        hash: start.1,
                        counts: serde_json::from_value(layout["counts"].take()).unwrap(),
                        microblocks: serde_json::from_value(layout["micros"].take()).unwrap(),
                    },
                    trees,
                    rows,
                    serde_json::from_value(layout["expected"].take()).unwrap(),
                );
                return (checked, opening, fixture);
            }
            for row in fixture["payments"]["events"].as_array().unwrap() {
                if let Some(receipt) = row.get("contract") {
                    Self::apply_contract_changes(&mut contracts, receipt);
                }
                for event in row["channels"].as_array().unwrap() {
                    Self::apply_channel_change(&mut channels, event);
                }
            }
            if let Some(updates) = fixture["payments"]["revocations"].as_array() {
                for update in updates {
                    Self::apply_revocation(&mut names, &mut expiry, update);
                }
            }
            if let Some(history) = fixture["payments"].get("oracle") {
                // Keep both raw tries as input for the next checkpoint.
                let last = history["steps"].as_array().unwrap().last().unwrap();
                trees["oracles"] = last["tree"].clone();
                trees["oracle_expiry"] = last["cache"].clone();
            }
            if let Some(history) = fixture["payments"].get("naming") {
                // Rebuild both tries from the signed operations. The expiry
                // index still contains deadlines for consumed commitments.
                let mut projected = naming::History::new(&names, &expiry);
                for row in fixture["rows"].as_array().unwrap() {
                    projected.apply(&block(row), row);
                }
                (names, expiry) = projected.finish(history);
            }
            rows.append(fixture["rows"].as_array_mut().unwrap());
            start = (h, tip);
        }
        panic!("unknown compact capture {end}")
    }

    // A claimed name remains in the tree during the Roma protection
    // period. Only its status, deadline and matching cache key change.
    pub(in super::super) fn apply_revocation(
        names: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        expiry: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        update: &J,
    ) {
        let key = hash(&update["key"]).0;
        let before = bytes(&update["before"]);
        let after = bytes(&update["after"]);
        let mut name = ae_state::names::Name::deserialize(key, &before).unwrap();
        assert_eq!(name.status.as_slice(), b"claimed");
        assert_eq!(
            name.expires_by.add(&1u64.into()),
            update["height"].as_u64().unwrap().into()
        );
        name.expires_by = name.expires_by.add(&2016u64.into());
        name.status = b"revoked".to_vec();
        assert_eq!(name.serialize().unwrap(), after);
        assert_eq!(names.insert(key.to_vec(), after), Some(before));
        assert_eq!(expiry.remove(&bytes(&update["removed"])), Some(vec![0]));
        assert!(expiry.insert(bytes(&update["added"]), vec![0]).is_none());
    }

    // A deployment adds the contract, marker and storage slots. Later
    // calls can update individual slots while retaining the other bytes.
    pub(in super::super) fn apply_contract_changes(
        contracts: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        receipt: &J,
    ) {
        let prefix = bytes(&receipt["key"]);
        for change in receipt["changes"].as_array().unwrap() {
            let key = bytes(&change["key"]);
            assert!(key.starts_with(&prefix));
            let before = &change["before"];
            assert_eq!(
                contracts.insert(key, bytes(&change["after"])),
                (!before.is_null()).then(|| bytes(before))
            );
        }
    }

    pub(in super::super) fn apply_channel_change(
        leaves: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        event: &J,
    ) {
        let key = bytes(&event["key"]);
        let before = &event["before"];
        assert_eq!(
            leaves.remove(&key),
            (!before.is_null()).then(|| bytes(before))
        );
        if !event["after"].is_null() {
            leaves.insert(key, bytes(&event["after"]));
        }
    }

    pub(in super::super) fn compact_window(opening: &J, end: u64, tip: &str) -> J {
        let pos = CAPTURES
            .iter()
            .position(|&(h, t, _)| h == end && t == tip)
            .unwrap();
        assert_eq!(
            opening["height"],
            if pos == 0 { 10774 } else { CAPTURES[pos - 1].0 }
        );
        let digest = CAPTURES[pos].2;
        let mut fixture = checked_json(
            &format!("tests/fixtures/mainnet_checkpoint_{end}.json"),
            digest,
        );
        let mut accounts = fixture["initial"].take();
        for entry in accounts.as_array_mut().unwrap() {
            let raw = entry[1].take();
            entry[1] = account_image(raw);
        }
        let mut roots = opening["roots"].clone();
        let mut work = opening["cumulative_work"].clone();
        let mut rows = Vec::<J>::new();
        for row in fixture["rows"].as_array_mut().unwrap() {
            let encoded = decode_as(ApiType::Bytearray, row["block"].as_str().unwrap()).unwrap();
            let block = Block::decode(&encoded, Default::default()).unwrap();
            let header = block.header();
            let common = header.common();
            let parent = hex::encode(common.previous_hash);
            if let Some(last) = rows.last_mut() {
                last["hash"] = parent.into();
            } else {
                assert_eq!(opening["hash"], parent);
            }
            let kind = if matches!(block, Block::Key(_)) {
                work = row["work"].take();
                assert!(work.is_string());
                "key"
            } else {
                assert!(row.get("work").is_none());
                "micro"
            };
            roots[0] = row["accounts_root"].take();
            // An explicit empty root marks pruning at the next key.
            if let Some(calls) = row.get("calls_root") {
                roots[1] = calls.clone();
            }
            if let Some(channels) = row.get("channels_root") {
                roots[2] = channels.clone();
            }
            if let Some(contracts) = row.get("contracts_root") {
                roots[3] = contracts.clone();
            }
            if let Some(names) = row.get("names_root") {
                roots[4] = names.clone();
                roots[6] = row["name_expiry_root"].clone();
            }
            if let Some(oracles) = row.get("oracles_root") {
                roots[5] = oracles.clone();
                roots[7] = row["oracle_expiry_root"].clone();
            }
            let mut changes = Vec::new();
            for delta in row["changes"].as_array_mut().unwrap() {
                let index = usize::try_from(delta[0].as_u64().unwrap()).unwrap();
                let entry = &mut accounts[index];
                let before = std::mem::replace(&mut entry[1], account_image(delta[1].take()));
                changes.push(json!({"key":entry[0],"before":before,"after_state":entry[1]}));
            }
            rows.push(json!({
                "kind":kind,"height":common.height,"block":hex::encode(encoded),
                "state":hex::encode(common.state_hash),"roots":roots,
                "cumulative_work":work,"fees":row["fees"],"accounts":changes,
                "single_branch_fork_id":opening["single_branch_fork_id"],"fraud":false
            }));
        }
        rows.last_mut().unwrap()["hash"] = tip.into();
        fixture["rows"] = J::Array(rows);
        fixture
    }
}
