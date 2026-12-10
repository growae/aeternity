use ae_codec::headers::{Header, HeaderMode};
use ae_crypto::Ed25519SecretKey;
use ae_hyperchain::signing::{self, Keys};
use ae_sync::preset_keys::{Client, Config, Error, Ticket, Worker};
use ae_types::AccountPublicKey;
use serde_json::{Value, json};
use std::time::Duration;

fn secret(n: u8) -> Ed25519SecretKey {
    let mut seed = [0; 32];
    seed[31] = n;
    Ed25519SecretKey::from_seed(&seed)
}

fn public(n: u8) -> AccountPublicKey {
    secret(n).public_key()
}

fn result<T: Clone>(ticket: Result<Ticket<T>, Error>) -> Result<T, Error> {
    ticket
        .unwrap()
        .wait_timeout(Duration::from_secs(5))
        .expect("preset-key reply")
}

fn state(client: &Client) -> Value {
    let active = match result(client.active()) {
        Ok(key) => Some(hex::encode(key.0)),
        Err(Error::NoActive) => None,
        other => panic!("unexpected active result {other:?}"),
    };
    let candidate = match result(client.candidate()) {
        Ok(key) => Some(hex::encode(key.0)),
        Err(Error::NoCandidate) => None,
        other => panic!("unexpected candidate result {other:?}"),
    };
    json!({"active":active,"candidate":candidate,"ready":result(client.is_ready()).unwrap()})
}

fn missing(error: Error) {
    assert_eq!(error, Error::Signing(Box::new(signing::Error::MissingKey)));
}

#[test]
fn native_header_signing_preserves_selection_across_historical_formats() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_preset_headers.json")).unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 98);
    let mut calls = 0;
    let mut successes = 0;
    let mut exceptions = 0;
    for row in rows {
        let bytes = hex::decode(row["input"].as_str().unwrap()).unwrap();
        let header = Header::decode(&bytes, HeaderMode::Hyperchain).unwrap();
        assert_eq!(header.encode().unwrap(), bytes);
        let signing_bytes = hex::decode(row["signing_bytes"].as_str().unwrap()).unwrap();
        assert_eq!(header.signature_bytes().unwrap(), signing_bytes);
        for run in row["runs"].as_array().unwrap() {
            let worker =
                Worker::spawn(Keys::new([secret(1), secret(2)]), Config::default()).unwrap();
            let client = worker.client();
            if run["selection"] == 1 {
                result(client.promote_candidate(public(1))).unwrap();
                result(client.set_candidate(public(2))).unwrap();
            }
            let before = result(client.snapshot()).unwrap();
            assert_eq!(state(&client), run["before_state"]);
            for case in run["cases"].as_array().unwrap() {
                let signer = case["signer"].as_u64().unwrap() as u8;
                let expected = &case["result"];
                let signature = match &header {
                    Header::Micro(micro) => {
                        assert_eq!(row["type"], "micro");
                        let by = (signer != 0).then(|| public(signer));
                        let actual = result(client.sign_micro(micro.clone(), by));
                        match expected["kind"].as_str().unwrap() {
                            "micro" => {
                                let signed = actual.unwrap();
                                assert_eq!(hex::encode(signed.signature), expected["signature"]);
                                assert_eq!(
                                    hex::encode(Header::Micro(signed.clone()).encode().unwrap()),
                                    expected["header"]
                                );
                                Some(signed.signature)
                            }
                            "error" => {
                                assert_eq!(signer, 0);
                                assert_eq!(actual.unwrap_err(), Error::NoActive);
                                assert_eq!(
                                    expected["value"],
                                    json!({"tuple":[{"atom":"error"},{"atom":"no_active"}]})
                                );
                                None
                            }
                            "exception" => {
                                // The native public wrapper badmatches a missing-key
                                // reply. The Rust API returns that failure as a value.
                                assert_eq!(signer, 99);
                                assert_eq!(expected["class"], "error");
                                assert_eq!(
                                    expected["reason"],
                                    json!({"tuple":[{"atom":"badmatch"},{"tuple":[{"atom":"error"},{"atom":"not_found"}]}]})
                                );
                                missing(actual.unwrap_err());
                                exceptions += 1;
                                None
                            }
                            other => panic!("unexpected native micro result {other}"),
                        }
                    }
                    Header::Key(key) => {
                        assert_eq!(row["type"], "key");
                        let actual =
                            result(client.key_header_signature(key.clone(), public(signer)));
                        match expected["kind"].as_str().unwrap() {
                            "signature" => {
                                let signature = actual.unwrap().0;
                                assert_eq!(hex::encode(signature), expected["signature"]);
                                Some(signature)
                            }
                            "error" => {
                                assert_eq!(signer, 99);
                                assert_eq!(
                                    expected["value"],
                                    json!({"tuple":[{"atom":"error"},{"atom":"not_found"}]})
                                );
                                missing(actual.unwrap_err());
                                None
                            }
                            other => panic!("unexpected native key result {other}"),
                        }
                    }
                };
                if let Some(signature) = signature {
                    let by = public(if signer == 0 { 1 } else { signer });
                    assert_eq!(
                        result(client.sign_binary(&signing_bytes, by)).unwrap().0,
                        signature
                    );
                    successes += 1;
                }
                assert_eq!(state(&client), case["after_state"]);
                let after = result(client.snapshot()).unwrap();
                assert_eq!(after.selection, before.selection);
                assert_eq!(after.revision(), before.revision());
                calls += 1;
            }
            assert_eq!(run["stopped"], true);
            let exit = worker.retire();
            assert!(exit.joined && !exit.accepting);
            assert_eq!(exit.exit, Some(ae_sync::preset_keys::Exit::Shutdown));
            assert!(matches!(client.is_ready(), Err(Error::Stopped)));
        }
    }
    assert_eq!((calls, successes, exceptions), (652, 424, 64));
    println!(
        "Preset header worker: 98 headers, 652 native calls, 424 signatures, 64 typed wrapper exceptions"
    );
}
