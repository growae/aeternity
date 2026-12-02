use ae_channels::codec::{self, *};
use num_bigint::BigInt;
use serde_json::Value;
use std::collections::BTreeSet;

const LIMITS: Limits = Limits {
    message_bytes: 2 * 1024 * 1024,
    updates: 200_000,
};

#[path = "support/codec.rs"]
mod fixture;
use fixture::{Body, unpack};

fn check_encode(m: &Message<'_>, native: &Value, label: &str) {
    if let Some(bytes) = native.get("ok") {
        let expected = hex::decode(bytes.as_str().unwrap()).unwrap();
        assert_eq!(m.encoded_len(LIMITS).unwrap(), expected.len(), "{label}");
        assert_eq!(m.encode(LIMITS).unwrap(), expected, "{label}");
        let owned = OwnedMessage::capture(m, LIMITS, 16 << 20).unwrap();
        assert_eq!(owned.message(), *m, "logical capture: {label}");
        assert_eq!(
            owned.message().encode(LIMITS).unwrap(),
            expected,
            "owned wire: {label}"
        );
        assert!(OwnedMessage::capture(m, LIMITS, owned.retained_bytes() - 1).is_err());
        assert_eq!(
            OwnedMessage::capture(m, LIMITS, owned.retained_bytes())
                .unwrap()
                .message(),
            *m
        );
    } else {
        let expected = if native["reason"] == "max_length_exceeded" {
            match native["field"].as_str().unwrap() {
                "from" => Error::InbandFromTooLong,
                "to" => Error::InbandToTooLong,
                "msg" => Error::InbandMessageTooLong,
                _ => panic!("unknown native error"),
            }
        } else {
            assert_eq!(native["reason"], "badarg", "{label}");
            Error::IdentifierTooShort
        };
        assert_eq!(m.encoded_len(LIMITS), Err(expected), "{label}");
        assert_eq!(m.encode(LIMITS), Err(expected), "{label}");
    }
}

fn check_decode(bytes: &[u8], native: &Value, label: &str) {
    if let Some(expected) = native.get("ok") {
        let body = Body::new(&expected["message"]);
        let m = codec::decode(bytes, LIMITS).unwrap_or_else(|e| panic!("{label}: {e:?}"));
        assert_eq!(
            m,
            body.message(expected["kind"].as_str().unwrap()),
            "{label}"
        );
        check_encode(&m, &native["reencoded"], label);
    } else {
        assert!(
            matches!(
                native["reason"].as_str(),
                Some("function_clause" | "badmatch")
            ),
            "{label}: {native}"
        );
        assert_eq!(
            codec::decode(bytes, LIMITS),
            Err(Error::Malformed),
            "{label}"
        );
    }
}

#[test]
fn all_native_peer_messages_encoding_decoding_and_canonicalization() {
    let packed: Value =
        serde_json::from_str(include_str!("fixtures/erlang_channel_codec.json")).unwrap();
    let f = unpack(&packed["root"], packed["values"].as_array().unwrap());
    let inputs = &f["inputs"];
    let native = &f["native"];
    assert_eq!(native["max_inband_msg_size"], MAX_INBAND_MESSAGE);
    let enc = inputs["encodings"].as_array().unwrap();
    let results = native["encodings"].as_array().unwrap();
    assert_eq!(enc.len(), 298);
    assert_eq!(enc.len(), results.len());
    assert_eq!(
        enc.iter()
            .map(|r| r["kind"].as_str().unwrap())
            .collect::<BTreeSet<_>>()
            .len(),
        25
    );
    for (i, (row, result)) in enc.iter().zip(results).enumerate() {
        let body = Body::new(&row["message"]);
        let m = body.message(row["kind"].as_str().unwrap());
        assert_eq!(m.name(), row["kind"].as_str().unwrap());
        let label = format!("encoding {i} {}", row["kind"]);
        check_encode(&m, result, &label);
        if let Some(bytes) = result.get("ok") {
            check_decode(
                &hex::decode(bytes.as_str().unwrap()).unwrap(),
                &result["decoded"],
                &label,
            );
        }
    }
    let dec = inputs["decodings"].as_array().unwrap();
    let decoded = native["decodings"].as_array().unwrap();
    assert_eq!(dec.len(), 4716);
    assert_eq!(dec.len(), decoded.len());
    for (i, (recipe, result)) in dec.iter().zip(decoded).enumerate() {
        let bytes = if let Some(raw) = recipe.get("raw") {
            hex::decode(raw.as_str().unwrap()).unwrap()
        } else {
            let mut bytes = hex::decode(
                results[recipe["base"].as_u64().unwrap() as usize]["ok"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
            if let Some(take) = recipe.get("take") {
                bytes.truncate(take.as_u64().unwrap() as usize);
            }
            if let Some(patch) = recipe.get("patch") {
                bytes[patch[0].as_u64().unwrap() as usize] = patch[1].as_u64().unwrap() as u8;
            }
            if let Some(append) = recipe.get("append") {
                bytes.extend(hex::decode(append.as_str().unwrap()).unwrap());
            }
            bytes
        };
        check_decode(&bytes, result, &format!("decoding {i}"));
    }
    println!(
        "{} native encoding inputs; {} native decode inputs; all 25 message kinds",
        enc.len(),
        dec.len()
    );
}

#[test]
fn resource_bounds_are_separate_from_wire_validity_and_payloads_stay_borrowed() {
    let id = [3; 32];
    let payload = vec![7; 65_535];
    let m = Message::Update(Created {
        channel_id: &id,
        block_hash: &id,
        tx: &payload,
        updates: vec![&[], &payload],
    });
    let encoded = m.encode(LIMITS).unwrap();
    let exact = Limits {
        message_bytes: encoded.len(),
        updates: 2,
    };
    assert_eq!(m.encoded_len(exact), Ok(encoded.len()));
    for limit in [
        Limits {
            message_bytes: encoded.len() - 1,
            ..exact
        },
        Limits {
            updates: 1,
            ..exact
        },
    ] {
        assert_eq!(m.encode(limit), Err(Error::ResourceLimit));
        assert_eq!(codec::decode(&encoded, limit), Err(Error::ResourceLimit));
    }
    let Message::Update(decoded) = codec::decode(&encoded, exact).unwrap() else {
        panic!("update")
    };
    assert_eq!(decoded.tx, payload);
    assert_eq!(decoded.updates, vec![&[][..], payload.as_slice()]);
    let start = encoded.as_ptr() as usize;
    let end = start + encoded.len();
    for b in [decoded.tx, decoded.updates[1]] {
        assert!((start..end).contains(&(b.as_ptr() as usize)));
    }
    let mut many = vec![8];
    many.extend_from_slice(&id);
    many.extend_from_slice(&id);
    many.extend(std::iter::repeat_n(0, 2 * (16_385 + 1)));
    assert_eq!(
        codec::decode(&many, Limits::default()),
        Err(Error::ResourceLimit)
    );
    assert!(codec::decode(&many, LIMITS).is_ok());
}

#[test]
fn enormous_integer_prefix_work_is_bounded_and_decoder_only_inband_range_is_preserved() {
    let id = [3; 32];
    let m = Message::UpdateError(Rejected {
        channel_id: &id,
        round: (BigInt::from(1) << 1_000_000usize) + 0x1020304u32,
        error_code: -BigInt::from(257u32),
    });
    let bytes = m.encode(Limits::default()).unwrap();
    assert_eq!(&bytes[33..], &[1, 2, 3, 4, 254, 255]);
    let mut wire = vec![96];
    wire.extend_from_slice(&id);
    wire.extend_from_slice(&id);
    wire.extend_from_slice(&id);
    wire.extend_from_slice(&65535u16.to_be_bytes());
    wire.resize(wire.len() + 65535, 9);
    let m = codec::decode(&wire, Limits::default()).unwrap();
    assert_eq!(
        m.encode(Limits::default()),
        Err(Error::InbandMessageTooLong)
    );
}

#[test]
fn owned_logical_fields_outlive_inputs_and_retention_is_independent_of_wire_size() {
    let retained = {
        let id = vec![3; 4096];
        let message = Message::UpdateError(Rejected {
            channel_id: &id,
            round: -(BigInt::from(1) << 100_000usize) - 17,
            error_code: 65537u32.into(),
        });
        assert_eq!(message.encoded_len(LIMITS).unwrap(), 39);
        assert_eq!(
            OwnedMessage::capture(&message, LIMITS, 4096),
            Err(Error::ResourceLimit)
        );
        let owned = OwnedMessage::capture(&message, LIMITS, 32 << 10).unwrap();
        assert_eq!(owned.message(), message);
        owned
    };
    let Message::UpdateError(message) = retained.message() else {
        panic!("rejection");
    };
    assert_eq!(message.channel_id, vec![3; 4096]);
    assert_eq!(message.round, -(BigInt::from(1) << 100_000usize) - 17);
    assert_eq!(message.error_code, 65537u32.into());
    let wire = retained.message().encode(LIMITS).unwrap();
    assert_ne!(codec::decode(&wire, LIMITS).unwrap(), retained.message());

    let id = [1; 32];
    let empty_updates = Message::Update(Created {
        channel_id: &id,
        block_hash: &id,
        tx: &[],
        updates: vec![&[]; 4096],
    });
    assert!(empty_updates.encoded_len(LIMITS).unwrap() < 16 << 10);
    assert_eq!(
        OwnedMessage::capture(&empty_updates, LIMITS, 16 << 10),
        Err(Error::ResourceLimit)
    );
    let owned = OwnedMessage::capture(&empty_updates, LIMITS, 1 << 20).unwrap();
    assert_eq!(owned.message(), empty_updates);
    assert!(owned.retained_bytes() > 4096 * std::mem::size_of::<&[u8]>());

    let accept = Message::ChannelAccept(Accept {
        chain_hash: &id,
        temporary_channel_id: &id,
        minimum_depth: 1.into(),
        minimum_depth_strategy: Some(MinimumDepthStrategy::Other("x".repeat(16384))),
        initiator_amount: 1.into(),
        responder_amount: 1.into(),
        channel_reserve: 1.into(),
        initiator: &id,
        responder: &id,
    });
    assert!(accept.encoded_len(LIMITS).unwrap() < 256);
    assert_eq!(
        OwnedMessage::capture(&accept, LIMITS, 16384),
        Err(Error::ResourceLimit)
    );
    let owned = OwnedMessage::capture(&accept, LIMITS, 32768).unwrap();
    assert_eq!(owned.message(), accept);
    assert_ne!(
        codec::decode(&accept.encode(LIMITS).unwrap(), LIMITS).unwrap(),
        owned.message()
    );
}
