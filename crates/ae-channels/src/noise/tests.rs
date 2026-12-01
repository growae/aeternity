use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_noise.json"
    ))
    .unwrap()
}
fn bytes(v: &Value) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn pair(row: &Value) -> (Handshake, Handshake) {
    let p = bytes(&row["prologue"]);
    let ei = bytes(&row["initiator_ephemeral"]);
    let er = bytes(&row["responder_ephemeral"]);
    (
        Handshake::build(
            Handshake::builder(&p)
                .unwrap()
                .fixed_ephemeral_key_for_testing_only(&ei),
            Role::Initiator,
        )
        .unwrap(),
        Handshake::build(
            Handshake::builder(&p)
                .unwrap()
                .fixed_ephemeral_key_for_testing_only(&er),
            Role::Responder,
        )
        .unwrap(),
    )
}
fn complete(row: &Value) -> (Transport, Transport) {
    let (mut i, mut r) = pair(row);
    let p1 = bytes(&row["first_payload"]);
    let p2 = bytes(&row["second_payload"]);
    let m1 = i.write(&p1).unwrap();
    assert_eq!(m1, bytes(&row["messages"][0]));
    assert_eq!(*r.read(&m1).unwrap(), p1);
    let m2 = r.write(&p2).unwrap();
    assert_eq!(m2, bytes(&row["messages"][1]));
    assert_eq!(*i.read(&m2).unwrap(), p2);
    assert!(i.is_finished() && r.is_finished());
    assert!(!i.is_my_turn() && !r.is_my_turn());
    assert_eq!(i.write(&[]), Err(Error::WrongStep));
    assert_eq!(r.read(&m1), Err(Error::WrongStep));
    assert_eq!(row["no_static_peer"], true);
    let i = i.finish().unwrap();
    let r = r.finish().unwrap();
    assert_eq!(i.handshake_hash().as_slice(), bytes(&row["handshake_hash"]));
    assert_eq!(i.handshake_hash(), r.handshake_hash());
    (i, r)
}

#[test]
fn original_nn_transcripts_payloads_hashes_and_maximum_cipher_records_match() {
    let f = fixture();
    assert_eq!(f["sessions"].as_array().unwrap().len(), 6);
    for row in f["sessions"].as_array().unwrap() {
        let (mut i, mut r) = complete(row);
        for direction in ["initiator_to_responder", "responder_to_initiator"] {
            let (tx, rx) = if direction == "initiator_to_responder" {
                (&mut i, &mut r)
            } else {
                (&mut r, &mut i)
            };
            for v in row[direction].as_array().unwrap() {
                let plain = bytes(&v["plain"]);
                let cipher = tx.seal(&plain).unwrap();
                assert_eq!(cipher, bytes(&v["cipher"]));
                let mut packet = (cipher.len() as u16).to_be_bytes().to_vec();
                packet.extend(&cipher);
                assert_eq!(packet, bytes(&v["packet"]));
                assert_eq!(*rx.open(&cipher).unwrap(), plain);
            }
        }
    }
}

#[test]
fn nn_failure_timing_matches_native_and_failed_crypto_cannot_be_reused() {
    let f = fixture();
    let mut framed_limit_cases = 0;
    for row in f["sessions"].as_array().unwrap() {
        let p1 = bytes(&row["first_payload"]);
        let p2 = bytes(&row["second_payload"]);
        for failure in row["first_failures"].as_array().unwrap() {
            let (mut i, mut r) = pair(row);
            i.write(&p1).unwrap();
            let data = bytes(&failure["bytes"]);
            let result = r.read(&data);
            if data.len() > MAX_RECORD {
                assert!(result.is_err() && r.is_closed());
                framed_limit_cases += 1;
                continue;
            }
            let expected = &failure["result"];
            assert_eq!(result.is_ok(), expected["read"].as_bool().unwrap());
            if let Ok(payload) = result {
                assert_eq!(*payload, bytes(&expected["payload"]));
                let reply = r.write(&p2);
                assert_eq!(reply.is_ok(), expected["reply"].as_bool().unwrap());
                if let Ok(reply) = reply {
                    let ok = i.read(&reply).is_ok();
                    assert_eq!(ok, expected["complete"].as_bool().unwrap());
                    if !ok {
                        assert!(i.is_closed());
                    }
                } else {
                    assert!(r.is_closed());
                }
            } else {
                assert!(r.is_closed());
                assert_eq!(r.read(&bytes(&row["messages"][0])), Err(Error::Closed));
            }
        }
        for failure in row["second_failures"].as_array().unwrap() {
            let (mut i, _) = pair(row);
            i.write(&p1).unwrap();
            let data = bytes(&failure["bytes"]);
            let result = i.read(&data);
            assert_eq!(result.is_err(), failure["rejected"].as_bool().unwrap());
            assert!(i.is_closed());
        }
        let (mut i, _) = pair(row);
        let m = i.write(&p1).unwrap();
        let mut p = bytes(&row["prologue"]);
        p.push(0);
        let er = bytes(&row["responder_ephemeral"]);
        let mut wrong = Handshake::build(
            Handshake::builder(&p)
                .unwrap()
                .fixed_ephemeral_key_for_testing_only(&er),
            Role::Responder,
        )
        .unwrap();
        assert_eq!(row["wrong_prologue"]["read"], true);
        assert_eq!(row["wrong_prologue"]["reply"], true);
        assert_eq!(row["wrong_prologue"]["complete"], false);
        assert!(wrong.read(&m).is_ok());
        assert!(i.read(&wrong.write(&p2).unwrap()).is_err());
        assert!(i.is_closed());
        assert_eq!(row["early_finalize"], true);
        assert!(matches!(pair(row).0.finish(), Err(Error::Incomplete)));
    }
    assert_eq!(framed_limit_cases, 1);
}

#[test]
fn low_order_keys_local_limits_tampering_replay_and_close_are_enforced() {
    use snow::{params::DHChoice, resolvers::CryptoResolver};
    let f = fixture();
    for v in f["low_order"].as_array().unwrap() {
        let mut dh = resolver::Resolver
            .resolve_dh(&DHChoice::Curve25519)
            .unwrap();
        dh.set(&[7; 32]);
        let mut shared = [0; 32];
        assert_eq!(v["rejected"], true);
        assert!(dh.dh(&bytes(&v["public"]), &mut shared).is_err());
    }
    let row = &f["sessions"][0];
    let (mut i, _) = pair(row);
    assert_eq!(
        i.write(&vec![0; MAX_RECORD - 31]),
        Err(Error::ResourceLimit)
    );
    assert!(i.is_my_turn());
    assert_eq!(i.write(&[]).unwrap(), bytes(&row["messages"][0]));
    assert!(matches!(
        Handshake::new(Role::Initiator, &vec![0; MAX_PROLOGUE + 1]),
        Err(Error::ResourceLimit)
    ));
    assert!(Handshake::new(Role::Initiator, &vec![0; MAX_PROLOGUE]).is_ok());
    let (mut tx, mut rx) = complete(row);
    assert_eq!(
        tx.seal(&vec![0; MAX_PLAINTEXT + 1]),
        Err(Error::ResourceLimit)
    );
    assert!(!tx.is_closed());
    let first = tx.seal(&[]).unwrap();
    assert_eq!(first, bytes(&row["initiator_to_responder"][0]["cipher"]));
    rx.open(&first).unwrap();
    assert!(rx.open(&first).is_err());
    assert!(rx.is_closed());
    assert_eq!(rx.open(&first), Err(Error::Closed));
    let (_, mut rx) = complete(row);
    let mut bad = first.clone();
    bad[0] ^= 1;
    assert_eq!(rx.open(&bad), Err(Error::Crypto));
    assert!(rx.is_closed());
    let (_, mut rx) = complete(row);
    assert_eq!(rx.open(&[0; 15]), Err(Error::InvalidRecord));
    assert!(rx.is_closed());
    let (_, mut rx) = complete(row);
    assert_eq!(rx.open(&vec![0; MAX_RECORD + 1]), Err(Error::InvalidRecord));
    assert!(rx.is_closed());
    tx.close();
    assert_eq!(tx.seal(&[]), Err(Error::Closed));
}
