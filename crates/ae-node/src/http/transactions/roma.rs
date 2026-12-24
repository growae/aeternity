use super::*;
use ae_chain::{
    contract, repository as repo,
    transaction_info::{self as info, repository::Reader},
};
use ae_codec::api;
use ae_protocol::Protocol;
use ae_state::contracts::{Contracts, store::Contents};
use ae_sync::chain::query::transactions::read;
use ae_tx::TransactionKind;
use ae_types::{Hash256, Unsigned};

mod history;
use history::{Case, History};

fn bytes(v: &Value) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn hash(v: &Value) -> Hash256 {
    Hash256(bytes(v).try_into().unwrap())
}
fn number(v: &Value) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
fn contents(contract: &Value) -> Contents {
    contract["store"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (bytes(&r["key"]), bytes(&r["value"])))
        .collect()
}

fn contract_at(history: &History, case: &Case, kind: TransactionKind) {
    let expected = &case.receipt["contract"];
    let key = hash(&expected["pubkey"]).0;
    let query = |block, operation| {
        let view = history.view(block, 0);
        contract::Reader::new(&view, Default::default())
            .unwrap()
            .query(key, operation)
    };
    let contract::Reply::Metadata(metadata) = query(case.block, contract::Kind::Metadata).unwrap()
    else {
        panic!()
    };
    assert_eq!(metadata.serialize().unwrap(), bytes(&expected["encoded"]));
    assert!(metadata.active && metadata.version.is_aevm());
    assert_eq!((metadata.version.vm, metadata.version.abi), (1, 1));
    assert!(metadata.version.can_create(Protocol::Roma));
    assert!(!metadata.version.can_create(Protocol::Minerva));
    assert!(
        metadata.version.can_call(Protocol::Roma) && metadata.version.can_call(Protocol::Minerva)
    );
    assert_eq!(metadata.deposit, 4u64.into());
    assert_eq!(
        query(case.block, contract::Kind::Code).unwrap(),
        contract::Reply::Code(bytes(&expected["code"]))
    );
    let prior = query(case.parent, contract::Kind::Metadata);
    // A call may follow deployment in the very same microblock.
    if case.created_in_block {
        assert_eq!(prior, Err(contract::Error::NotPresent));
    } else {
        assert_eq!(kind, TransactionKind::ContractCall);
        assert_eq!(prior, Ok(contract::Reply::Metadata(metadata.clone())));
    }
    assert_eq!(
        query(case.next_key, contract::Kind::Metadata).unwrap(),
        contract::Reply::Metadata(metadata)
    );
    let view = history.view(case.block, 0);
    let root = view
        .require_record(case.block)
        .unwrap()
        .roots
        .state
        .contracts;
    let tree = Contracts::from_root(root, view.source().clone()).unwrap();
    let store = tree.read_store(key).unwrap().contents().unwrap();
    assert_eq!(store, contents(expected));
    if case.receipt["public"]["height"] == 7622 {
        let nonce = case.receipt["public"]["caller_nonce"].as_u64().unwrap();
        if nonce >= 28 {
            assert_eq!(store[&[1u8][..]].len(), 1184);
            assert_eq!(
                store[&[0u8][..]].len(),
                match nonce {
                    28 => 128,
                    29 | 30 => 512,
                    31 => 896,
                    _ => panic!(),
                }
            );
        }
    }
}

fn query(history: &History, op: &Operation, floor: u64) -> Reply {
    let view = history.view(history.tip, floor);
    read(view, op.request().unwrap()).unwrap()
}

fn response_body(response: Response, status: u16) -> Value {
    assert_eq!(response.status, status);
    serde_json::from_slice(&response.body).unwrap()
}

#[test]
fn historical_contract_receipts_match_public_json() {
    let (history, cases) = History::load();
    let old = history::fixture(
        "roma_call_info",
        "37048b7c7a5e98c91171507c33a761f17359338a67639f0f772e6f8afffdee44",
    );
    let old = old.as_array().unwrap();
    assert_eq!((old.len(), cases.len()), (7, 24));
    let view = history.view(history.tip, 0);
    let mut counts = [0; 2];
    let mut observed = Vec::new();
    for (index, case) in cases.iter().enumerate() {
        let client = &case.receipt["public"];
        let expected = json!({"call_info": client});
        let height = client["height"].as_u64().unwrap();
        let encoded = api::encode(ApiType::TxHash, &case.tx.0);
        let op = route(&[b"transactions", encoded.as_bytes(), b"info"]).unwrap();
        assert_eq!(op.request().unwrap(), Request::Info(case.tx));
        let reply = query(&history, &op, 0);
        let Reply::Info {
            kind,
            info: Ok(info::Info::Call(call)),
        } = &reply
        else {
            panic!("receipt missing at height {height}")
        };
        match *kind {
            TransactionKind::ContractCreate => counts[0] += 1,
            TransactionKind::ContractCall => counts[1] += 1,
            other => panic!("unexpected transaction {other:?}"),
        }
        let signed = view.transaction(case.tx).unwrap().unwrap();
        assert_eq!(view.client_location(case.tx).unwrap(), Some(case.block));
        assert_eq!(call.id, hash(&case.receipt["id"]).0);
        assert_eq!(call.serialize().unwrap(), bytes(&case.receipt["encoded"]));
        assert_eq!(call.height, height.into());
        assert_eq!(
            call.gas_used.to_u64().unwrap(),
            client["gas_used"].as_u64().unwrap()
        );
        observed.push((
            height,
            call.nonce.to_u64().unwrap(),
            call.gas_used.to_u64().unwrap(),
        ));
        contract_at(&history, case, *kind);
        if let Some(original) = old.get(index) {
            assert_eq!(original["transaction"]["hash"], encoded);
            assert_eq!(original["call_id"], case.receipt["id"]);
            assert_eq!(original["call"], case.receipt["encoded"]);
            assert_eq!(original["info"], expected);
        }
        for v3 in [false, true] {
            assert_eq!(
                response_body(render(&op, reply.clone(), v3, false), 200),
                expected
            );
        }
        let mut strings = expected.clone();
        for key in ["height", "caller_nonce", "gas_price", "gas_used"] {
            strings["call_info"][key] = Value::String(client[key].as_u64().unwrap().to_string());
        }
        assert_eq!(
            response_body(render(&op, reply.clone(), true, true), 200),
            strings
        );

        // A receipt is absent in the parent and after settlement, while
        // lookup by mined transaction hash still selects the original root.
        let mut reader = Reader::new(&view, Default::default()).unwrap();
        for block in [case.parent, case.next_key, history.tip] {
            assert_eq!(
                info::select(&signed, block, &mut reader, Default::default()),
                Err(info::Error::CallNotFound)
            );
        }
        assert_eq!(query(&history, &op, height), reply);
        let expired = query(&history, &op, height + 1);
        assert_eq!(
            expired,
            Reply::Info {
                kind: *kind,
                info: Err(info::Error::GarbageCollected)
            }
        );
        assert_eq!(
            response_body(render(&op, expired.clone(), true, false), 410),
            json!({"reason":"State data at the requested height has been garbage-collected"})
        );
        let v2 = render(&op, expired, false, false);
        assert!(v2.status == 500 && v2.body.is_empty());
    }
    assert_eq!(counts, [9, 15]);
    independent_counters(&history, &cases[20..]);
    assert_eq!(
        observed,
        [
            (4187, 1, 193),
            (7012, 18, 193),
            (7012, 19, 192),
            (7048, 1, 193),
            (7125, 2, 1383),
            (7132, 3, 1383),
            (7139, 4, 2463),
            (7599, 20, 1094),
            (7599, 21, 1283),
            (7599, 22, 853),
            (7599, 23, 865),
            (7599, 24, 1221),
            (7599, 25, 1221),
            (7622, 26, 865),
            (7622, 27, 865),
            (7622, 28, 1212),
            (7622, 29, 1374),
            (7622, 30, 23185),
            (7622, 31, 1413),
            (7660, 5, 1335),
            (17146, 32, 288),
            (17147, 33, 270),
            (17147, 34, 288),
            (17147, 35, 270),
        ]
    );
}

// The same owner deployed the same program twice. Each call increments
// its own counter, even when a preclaim follows in the same microblock.
fn independent_counters(history: &History, cases: &[Case]) {
    let [first, increment, second, mixed] = cases else {
        panic!("Roma counter sequence")
    };
    let key = |c: &Case| hash(&c.receipt["contract"]["pubkey"]).0;
    let a = key(first);
    let b = key(second);
    assert_ne!(a, b);
    assert_eq!(key(increment), a);
    assert_eq!(key(mixed), b);
    assert_eq!(
        first.receipt["contract"]["code"],
        second.receipt["contract"]["code"]
    );
    assert_eq!(
        first.receipt["public"]["caller_id"],
        second.receipt["public"]["caller_id"]
    );
    let at = |tip, id| {
        let view = history.view(tip, 0);
        let root = view.require_record(tip).unwrap().roots.state.contracts;
        let tree = Contracts::from_root(root, view.source().clone()).unwrap();
        tree.read_store(id).unwrap().contents().unwrap()
    };
    let zero = at(first.block, a);
    let one = at(increment.block, a);
    let mut value = vec![0; 64];
    value[31] = 32;
    assert_eq!(zero.len(), 2);
    assert_eq!(zero[&[0u8][..]], value);
    value[63] = 1;
    assert_eq!(one[&[0u8][..]], value);
    assert_eq!(zero[&[1u8][..]], one[&[1u8][..]]);
    assert_eq!(at(second.block, a), one);
    assert_eq!(at(second.block, b), zero);
    for tip in [mixed.block, mixed.next_key, history.tip] {
        assert_eq!(at(tip, a), one);
        assert_eq!(at(tip, b), one);
    }
}
