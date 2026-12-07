use super::*;
use ae_codec::{api, object::Value};
use ae_types::{Id, IdTag};
use serde_json::Value as Json;

#[test]
fn original_four_callbacks_match_all_six_declared_signable_types() {
    let fixture: Json = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_signable_callbacks.json"
    ))
    .unwrap();
    assert_eq!(fixture["schema_version"], 1);
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 34);
    let mut forms = BTreeSet::new();
    let mut wrapped = 0;
    for row in rows {
        let context = row["label"].as_str().unwrap();
        forms.insert((
            row["module"].as_str().unwrap(),
            row["version"].as_u64().unwrap(),
        ));
        let raw = hex::decode(row["transaction"].as_str().unwrap()).unwrap();
        let signed =
            Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
        assert_eq!(signed.transaction().view().encode(), raw, "{context}");
        let tx = channel::<MemoryStore, MemoryStore>(&signed).unwrap();
        let expected = &row["callbacks"];
        let public_key = match tx.operation() {
            Operation::Create {
                initiator,
                responder,
                ..
            } => {
                // This is the raw create callback's nonce derivation, not the
                // separate authenticated GA funding channel-ID calculation.
                ae_state::channels::channel_id(
                    *initiator,
                    ae_state::channels::Nonce::Number(tx.nonce()),
                    *responder,
                )
                .0
            }
            operation => operation.channel().unwrap(),
        };
        assert_eq!(
            hex::encode(public_key),
            expected["channel_pubkey"],
            "{context}"
        );
        let id = if matches!(tx.operation(), Operation::Create { .. }) {
            Id::new(IdTag::Channel, public_key)
        } else {
            let wire = ae_tx::WireTransaction::decode(&raw).unwrap();
            let Some((_, Value::Id(id))) =
                wire.fields().iter().find(|(name, _)| name == "channel_id")
            else {
                panic!("stored channel ID: {context}")
            };
            *id
        };
        assert_eq!(id.tag, IdTag::Channel, "{context}");
        assert_eq!(expected["channel_id"]["type"], "channel", "{context}");
        assert_eq!(
            hex::encode(id.value),
            expected["channel_id"]["key"],
            "{context}"
        );
        assert_eq!(
            api::encode_id(id),
            expected["channel_id"]["encoded"],
            "{context}"
        );
        let expected_round = Unsigned::from_decimal(expected["round"].as_str().unwrap()).unwrap();
        let expected_hash = expected["state_hash"].as_str().unwrap();
        assert_eq!(
            round::<MemoryStore, MemoryStore>(&signed).unwrap(),
            expected_round,
            "{context}"
        );
        assert_eq!(
            hex::encode(state_hash::<MemoryStore, MemoryStore>(tx).unwrap()),
            expected_hash,
            "{context}"
        );
        if let Operation::Offchain { updates, .. } = tx.operation() {
            assert_eq!(updates.is_some(), row["version"] == 1, "{context}");
        }
        for wrapper in row["wrappers"].as_array().unwrap() {
            let bytes = hex::decode(wrapper["signed"].as_str().unwrap()).unwrap();
            let decoded = Signed::decode(&bytes);
            assert_eq!(
                decoded.is_ok(),
                wrapper["decode_ok"].as_bool().unwrap(),
                "{context}: {wrapper}"
            );
            let signed = match decoded {
                Ok(signed) => signed,
                Err(error) => {
                    // Constructed sponsorship of offchain values is tested at
                    // the FSM boundary; it is not accepted wire admission.
                    assert!(matches!(
                        error,
                        ae_tx::Error::NotAllowedToPayFor(TransactionKind::ChannelOffchain)
                    ));
                    assert!(matches!(tx.operation(), Operation::Offchain { .. }));
                    continue;
                }
            };
            if wrapper["inner_module"] == "aec_paying_for_tx" {
                assert!(
                    matches!(
                        round::<MemoryStore, MemoryStore>(&signed),
                        Err(Error::Native("not_channel_tx"))
                    ),
                    "{context}"
                );
                assert!(
                    matches!(
                        channel::<MemoryStore, MemoryStore>(&signed),
                        Err(Error::Native("not_channel_tx"))
                    ),
                    "{context}"
                );
            } else {
                assert_eq!(
                    round::<MemoryStore, MemoryStore>(&signed).unwrap(),
                    expected_round,
                    "{context}"
                );
                let tx = channel::<MemoryStore, MemoryStore>(&signed).unwrap();
                assert_eq!(
                    hex::encode(state_hash::<MemoryStore, MemoryStore>(tx).unwrap()),
                    expected_hash,
                    "{context}"
                );
            }
            wrapped += 1;
        }
    }
    assert_eq!(
        forms,
        BTreeSet::from([
            ("aesc_create_tx", 1),
            ("aesc_create_tx", 2),
            ("aesc_deposit_tx", 1),
            ("aesc_withdraw_tx", 1),
            ("aesc_set_delegates_tx", 1),
            ("aesc_force_progress_tx", 1),
            ("aesc_offchain_tx", 1),
            ("aesc_offchain_tx", 2),
        ])
    );
    assert_eq!(wrapped, 150);
}
