use super::*;
use ae_node::channels::{client::HistoryValue, funding_service::Established};
use serde_json::{Value, json};

pub(super) fn check(
    established: &Established,
    role: &str,
    one: &ae_execution::channels::state::Signed,
    both: &ae_execution::channels::state::Signed,
    block_hash: [u8; 32],
) {
    let reference: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_funding_history.json"
    )))
    .unwrap();
    let expected = reference["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["role"] == role)
        .unwrap();
    let channel = established.funding.exchange().channel().unwrap();
    let one = one.encode();
    let both = both.encode();
    let mut actual = vec![];
    for logged in established.reports.history(100, None, None) {
        let entry = &logged.entry;
        let mut row = json!({"operation":entry.operation,"tag":entry.tag});
        match entry.value.as_ref() {
            HistoryValue::Signature { tag, transaction } => {
                let expected_tag = if role == "initiator" {
                    Tag::Create
                } else {
                    Tag::FundingCreated
                };
                assert_eq!(*tag, expected_tag);
                assert_eq!(
                    transaction.as_ref(),
                    if role == "initiator" {
                        &one[..]
                    } else {
                        &both[..]
                    }
                );
                row["signing_tag"] = json!(if role == "initiator" {
                    "create_tx"
                } else {
                    "funding_created"
                });
            }
            HistoryValue::Peer(peer) => match peer.message().unwrap() {
                ae_channels::codec::Message::FundingCreated(message) => {
                    assert_eq!(message.channel_id, [9; 32]);
                    assert_eq!(message.block_hash, block_hash);
                    assert_eq!(message.tx, one);
                    assert!(message.updates.is_empty());
                }
                ae_channels::codec::Message::FundingSigned(message) => {
                    assert_eq!(message.channel_id, [9; 32]);
                    assert_eq!(message.block_hash, block_hash);
                    assert_eq!(message.tx, both);
                }
                ae_channels::codec::Message::FundingLocked {
                    temporary_channel_id,
                    channel_id,
                } => {
                    assert_eq!(temporary_channel_id, [9; 32]);
                    assert_eq!(channel_id, channel);
                }
                _ => continue,
            },
            HistoryValue::Report(report) => match &report.info {
                Payload::Info(info)
                    if report.tag == "info"
                        && matches!(
                            info.as_str(),
                            "funding_created"
                                | "funding_signed"
                                | "own_funding_locked"
                                | "funding_locked"
                        ) =>
                {
                    row["info"] = json!(info);
                }
                Payload::OnChain {
                    info, transaction, ..
                } if matches!(info.as_str(), "funding_created" | "funding_signed") => {
                    assert_eq!(transaction.as_ref(), both);
                    row["info"] = json!(info);
                }
                Payload::Sign(_) if entry.operation == "req" => (),
                _ => continue,
            },
            _ => continue,
        }
        actual.push(row);
    }
    assert_eq!(json!(actual), expected["history"], "{role}");
}
