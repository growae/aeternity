use super::*;
use crate::client::{Kind, Message};
use serde_json::{Value as J, json};
use std::{cell::Cell, sync::LazyLock};
static NATIVE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_client_signing.json"
    ))
    .unwrap()
});
fn signed(row: &J) -> Signed {
    Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap()
}
fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}

#[test]
fn original_signature_presence_matches_all_protocols_and_wrapper_boundaries() {
    let rows = NATIVE["presence"].as_array().unwrap();
    assert_eq!(rows.len(), 240);
    for row in rows {
        let me = AccountPublicKey(
            hex::decode(row["account"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let protocol = Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        assert_eq!(
            has_my_signature(me, &signed(row), &NetworkProfile::mainnet(), protocol, None).unwrap(),
            row["present"].as_bool().unwrap(),
            "{row}"
        );
    }
}

#[test]
fn original_signing_requests_disposition_envelopes_operation_and_defer_order_match() {
    let rows = NATIVE["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 480);
    let me = AccountPublicKey(
        hex::decode(NATIVE["presence"][0]["account"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    );
    for row in rows {
        let source = if row["source"] == "unsigned" {
            Source::Unsigned
        } else {
            Source::Signed
        };
        let tx = signed(row);
        let called = Cell::new(false);
        let decision = decide(
            source,
            row["connected"].as_bool().unwrap(),
            row["has_handler"].as_bool().unwrap(),
            || {
                called.set(true);
                has_my_signature(me, &tx, &NetworkProfile::mainnet(), Protocol::Salus, None)
            },
        );
        let expected_call = !(row["has_handler"].as_bool().unwrap()
            || source == Source::Unsigned && row["connected"] == false);
        assert_eq!(called.get(), expected_call);
        let expected = &row["result"];
        if expected.get("error").is_some() {
            assert_eq!(decision, Err(Error::ClientDisconnected));
            continue;
        }
        let decision = decision.unwrap();
        let tag = Tag::ALL
            .into_iter()
            .find(|t| t.name() == row["tag"].as_str().unwrap())
            .unwrap();
        let updates: Vec<_> = row["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| Update::decode(&hex::decode(v.as_str().unwrap()).unwrap()).unwrap())
            .collect();
        let request = Request::new(tag, &tx, &updates, key(4)).unwrap();
        let message = Message::signing(
            tag.name().into(),
            request.clone(),
            row["channel"].as_bool().unwrap().then_some(key(3)),
        );
        assert_eq!(message.kind, Kind::Sign);
        assert!(message.fsm_id.is_none());
        let mut wire = json!({"type":"sign","tag":message.tag,"signed":hex::encode(request.signed_bytes()),"updates":updates.iter().map(|u| hex::encode(u.encode())).collect::<Vec<_>>()});
        if let Some(channel) = message.channel {
            wire["channel"] = json!(hex::encode(channel));
        }
        let mut before = vec![];
        let mut after = vec![];
        if decision == Action::Deliver {
            if row["mode"] == "send" {
                before.push(wire.clone());
            } else {
                after.push(wire.clone());
            }
        }
        assert_eq!(json!(before), expected["before"]);
        assert_eq!(json!(after), expected["after_send"]);
        assert_eq!(json!(decision == Action::Automatic), expected["automatic"]);
        assert_eq!(
            json!([{"operation":"req","tag":"sign","message":wire}]),
            expected["log"]
        );
        assert_eq!(
            json!(hex::encode(request.signed_bytes())),
            expected["op_signed"]
        );
        assert_eq!(
            json!(hex::encode(request.block_hash())),
            expected["op_hash"]
        );
        assert_eq!(row["updates"], expected["op_updates"]);
    }
}

#[test]
fn signing_resource_bounds_and_cancelled_checks_do_not_authorize_requests() {
    let tx = signed(&NATIVE["presence"][0]);
    assert!(matches!(
        Request::new(
            Tag::Update,
            &tx,
            &[Update::Meta {
                data: vec![0; MAX_BYTES]
            }],
            key(4)
        ),
        Err(Error::Capacity)
    ));
    let me = AccountPublicKey([0; 32]);
    let control = Control::new(|| true);
    assert_eq!(
        has_my_signature(
            me,
            &tx,
            &NetworkProfile::mainnet(),
            Protocol::Roma,
            Some(&control)
        ),
        Err(Error::Cancelled)
    );
    assert_eq!(
        decide(Source::Unsigned, false, true, || panic!(
            "must not inspect authentication"
        )),
        Err(Error::ClientDisconnected)
    );
    assert_eq!(
        decide(Source::Signed, false, true, || panic!(
            "connected PID short-circuit"
        )),
        Ok(Action::Deliver)
    );
}
