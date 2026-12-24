use super::*;
use ae_codec::api::{ApiType, decode_as};
use serde_json::json;

// Compact Roma windows share all unchanged roots, account preimages and
// the last key's cumulative work. A block's hash also appears in the next
// block's parent field. The test supplies the final key hash independently.
const CAPTURES: &[(u64, u64, &str)] = &[(
    10774,
    11285,
    "2853648c48e022fa0a7a1915af217f128ac3b655976c84bf6c99bb66ea8b4f29",
)];

impl Checked {
    pub(in super::super) fn compact_window(opening: &J, end: u64, tip: &str) -> J {
        let start = opening["height"].as_u64().unwrap();
        let &(_, _, digest) = CAPTURES
            .iter()
            .find(|&&(a, b, _)| (a, b) == (start, end))
            .unwrap();
        let mut fixture = checked_json(
            &format!("tests/fixtures/mainnet_checkpoint_{end}.json"),
            digest,
        );
        let mut accounts = fixture["initial"].take();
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
            if let Some(channels) = row.get("channels_root") {
                roots[2] = channels.clone();
            }
            let mut changes = Vec::new();
            for delta in row["changes"].as_array_mut().unwrap() {
                let index = usize::try_from(delta[0].as_u64().unwrap()).unwrap();
                let entry = &mut accounts[index];
                let before = std::mem::replace(&mut entry[1], delta[1].take());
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
        json!({"rows":rows,"payments":fixture["payments"]})
    }
}
