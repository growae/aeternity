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
    let channel = established.channel.id();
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

pub(super) fn funding_receipt(
    established: &Established,
    database: &ae_storage::Database,
    signed: &ae_execution::channels::state::Signed,
) {
    use ae_codec::api::{ApiType, encode};
    use ae_node::channels::client::HistoryQuery;
    let id = established.channel.id();
    let tx = signed.hash();
    let view = database.view().unwrap();
    let micro = view.location(tx).unwrap().unwrap();
    let channel = ae_chain::channel::Reader::new(&view, Default::default())
        .unwrap()
        .query_at(id, micro)
        .unwrap();
    let entries = established.reports.history(100, None, None);
    let mut matching = entries
        .iter()
        .enumerate()
        .filter(|(_, row)| row.entry.operation == "rcv" && row.entry.tag == "channel_changed");
    let (index, receipt) = matching.next().expect("funding change receipt");
    assert!(matching.next().is_none());
    assert_eq!(
        receipt.entry.value.as_ref(),
        &HistoryValue::ChannelChanged {
            channel_id: id,
            channel: channel.serialize().unwrap().into(),
            transaction: signed.encode().into(),
            block: micro,
            transaction_hash: tx,
        }
    );
    let change = entries[index - 1]
        .entry
        .value
        .as_report()
        .expect("funding report");
    assert!(
        matches!(&change.info,Payload::OnChain{info,transaction,transaction_type}
        if info=="channel_changed" && transaction.as_ref()==signed.encode() && transaction_type=="channel_create_tx")
    );
    assert!(
        entries[..index - 1]
            .iter()
            .any(|row| matches!(row.entry.value.as_ref(),
        HistoryValue::Report(r) if r.info==Payload::Info("own_funding_locked".into())))
    );
    // The peer lock is the only later receive before handoff.
    let query = HistoryQuery::from_params(&json!({"n":2,"type":["rcv"]})).unwrap();
    let snapshot = established.reports.history_snapshot(&query).unwrap();
    let json: Value = serde_json::from_slice(&snapshot.json(1 << 20).unwrap()).unwrap();
    assert_eq!(json[0]["tag"], "funding_locked");
    assert_eq!(json[1]["tag"], "channel_changed");
    let twice = |tag, b: &[u8]| encode(tag, encode(tag, b).as_bytes());
    let info = &json[1]["info"];
    assert_eq!(info["chan_id"], twice(ApiType::Channel, &id));
    assert_eq!(info["block_hash"], twice(ApiType::MicroBlockHash, &micro.0));
    assert_eq!(info["tx_hash"], twice(ApiType::TxHash, &tx.0));
    assert_eq!(info["tx"], twice(ApiType::Transaction, &signed.encode()));
    assert_eq!(info["channel"]["id"], encode(ApiType::Channel, &id));
}
