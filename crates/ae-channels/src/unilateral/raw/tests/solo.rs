use super::*;
use crate::unilateral::{self, Kind};

#[test]
fn raw_solo_builders_match_native_bytes_errors_and_nonce_reads_across_protocols() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_solo_raw.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 6144);
    for row in cases {
        let protocol =
            ae_protocol::Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        let initial = fixture["states"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["protocol"] == row["protocol"] && s["kind"] == row["state"])
            .unwrap();
        let state = State::deserialize(
            &hex::decode(initial["bytes"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let before = state.serialize(Default::default()).unwrap();
        let get = |field| {
            row["pricing"]
                .get(field)
                .map(|s| s.as_str().unwrap().parse().unwrap())
        };
        let options = RawOptions {
            pricing: funding::RawOptions {
                nonce: get("nonce"),
                fee: get("fee"),
                gas_price: get("gas_price"),
            },
            ttl: None,
            default_ttl: match row["ttl"].as_str().unwrap() {
                "undefined" => RawTtl::Undefined,
                "0" => RawTtl::Zero,
                s => RawTtl::Integer(s.parse().unwrap()),
            },
        };
        let kind = match row["kind"].as_str().unwrap() {
            "channel_close_solo_tx" => Kind::CloseSolo,
            "channel_snapshot_solo_tx" => Kind::SnapshotSolo,
            "channel_slash_tx" => Kind::Slash,
            "channel_settle_tx" => Kind::Settle,
            _ => panic!(),
        };
        let context = funding::Context {
            current_height: 50.into(),
            pinned_height: 47.into(),
            current_protocol: protocol,
            pinned_protocol: protocol,
            block_hash: key(4).0,
            minimum_miner_gas_price: 2_000_000.into(),
        };
        let round = row["onchain_round"].as_u64().unwrap().into();
        let mut reads = 0u64;
        let result = unilateral::prepare_raw(
            kind,
            unilateral::Input {
                channel: key(9).0,
                account: key(1),
                participants: [key(1), key(2)],
                state: &state,
                onchain_round: Some(&round),
            },
            &options,
            &context,
            |account| {
                assert_eq!(account, key(1));
                reads += 1;
                Ok(funding::NextNonce::Basic(41.into()))
            },
            Default::default(),
        );
        assert_eq!(reads, row["nonce_reads"].as_u64().unwrap(), "{row}");
        match result {
            Ok(prepared) => {
                assert_eq!(
                    hex::encode(prepared.signed.encode()),
                    row["result"]["signed"],
                    "{row}"
                );
                assert_eq!(prepared.block_hash, key(4).0);
            }
            Err(actual) => {
                let actual = match actual {
                    unilateral::Error::Funding(e) => error(e),
                    unilateral::Error::NotOffchain => "not_offchain_tx".into(),
                    unilateral::Error::AlreadyOnchain => "already_onchain".into(),
                    e => panic!("{e:?}: {row}"),
                };
                assert_eq!(actual, expected(&row["result"]["error"]), "{row}");
            }
        }
        assert_eq!(state.serialize(Default::default()).unwrap(), before);
    }
}
