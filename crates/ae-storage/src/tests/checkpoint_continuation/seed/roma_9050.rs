use super::*;
use serde_json::json;

// Both anchors are reconstructed from fixed, independently checked history.
// Only their last 257 keys and intervening micros become canonical context.
impl Checked {
    pub(in super::super) fn fixture_9050() -> Self {
        Self::from_6998(
            Layout {
                height: 9050,
                hash: "21d3294dc1cdf6f07bae3f3647546d76085cc5756b724e3f11e778506038700c",
                counts: [3362, 0, 1, 34, 9, 0, 18, 0],
                microblocks: 1168,
            },
            continuous::channel_window()["anchor_trees"].take(),
            Vec::new(),
            (6185, 1697, 19_205),
        )
    }

    pub(in super::super) fn fixture_9750() -> (Self, J) {
        let mut initial = continuous::channel_window();
        let mut trees = initial["anchor_trees"].take();
        let channels = trees["channels"].as_array_mut().unwrap();
        channels.push(initial["channel"].take());
        let mut rows = std::mem::take(initial["rows"].as_array_mut().unwrap());
        for (height, digest) in [
            (
                9290,
                "1c9bdc9ebc095abd9dfcd9e876f26c5298a976abce5a4f4cb0d6944f402699f6",
            ),
            (
                9500,
                "27e6f696aece115a50adf68a7f771857179d6c5d740c46b3d51e1effe67fd522",
            ),
            (
                9750,
                "9d8c6909c56c8757cd130f0d19d0cb47bc0ac89c74ca22814e3462d62f525ad4",
            ),
        ] {
            let mut window = checked_json(
                &format!("tests/fixtures/mainnet_checkpoint_{height}.json"),
                digest,
            );
            if let Some(new) = window["channels"].as_array_mut() {
                channels.append(new);
            }
            rows.append(window["rows"].as_array_mut().unwrap());
            assert_eq!(rows.last().unwrap()["height"], height);
        }
        channels.sort_by_key(|leaf| bytes(&leaf["key"]));
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 9750,
                hash: "f7e51cd73dddaf457e775c88e6e4d7084a5ea7d694ca2f22717a5bc1afb43d24",
                counts: [3518, 0, 7, 34, 9, 0, 18, 0],
                microblocks: 65,
            },
            trees,
            rows,
            (7471, 69, 23_055),
        );
        (checked, opening)
    }

    fn from_6998(
        layout: Layout,
        trees: J,
        additional: Vec<J>,
        expected: (usize, usize, usize),
    ) -> Self {
        let prior = checked_json(
            "tests/fixtures/mainnet_checkpoint_6998_anchor.json",
            "a803e286b44c792b00534ace95e08e730296fe3fd37a847a120c86252799daf7",
        );
        let genesis = &prior["context"]["genesis_reference"];
        let mut original = BTreeMap::from([(
            hash(&genesis["hash"]),
            Original {
                row: genesis.clone(),
                block: block(genesis),
                work: number(&genesis["cumulative_work"]),
                node_work: number(&genesis["node_work"]),
            },
        )]);
        let mut balances =
            BTreeMap::from_iter(continuation::pairs(&prior["raw"]["trees"]["accounts"]));
        assert_eq!(balances.len(), 1912);
        let anchor = &prior["context"]["anchor"];
        let mut parent = hash(&anchor["hash"]);
        let mut leader = parent;
        let mut work = number(&anchor["cumulative_work"]);
        let mut records = Vec::new();
        let (mut height, mut changes, mut micros, mut transactions) = (6998, 0, 0, 0);
        for mut row in continuous::after_6998_through_9050().chain(additional) {
            let candidate = block(&row);
            let header = candidate.header();
            assert_eq!(header.common().previous_hash, parent.0);
            assert_eq!(header.common().previous_key_hash, leader.0);
            parent = hash(&row["hash"]);
            let node_work = match &candidate {
                Block::Key(key) => {
                    leader = parent;
                    height += 1;
                    Target(key.target).difficulty().unwrap()
                }
                Block::Micro(micro) => {
                    micros += 1;
                    if height >= layout.first_key() {
                        transactions += micro.transactions.len();
                    }
                    0.into()
                }
            };
            assert_eq!(row["height"], height);
            work = work.add(&node_work);
            assert_eq!(work, number(&row["cumulative_work"]));
            changes += continuation::advance_accounts(&mut balances, &row);
            if height < layout.first_key() - 1 {
                continue;
            }
            assert!(
                original
                    .insert(
                        parent,
                        Original {
                            row: row.clone(),
                            block: candidate,
                            work: work.clone(),
                            node_work: node_work.clone(),
                        }
                    )
                    .is_none()
            );
            row["header"] = hex::encode(header.encode().unwrap()).into();
            row["node_work"] = node_work.to_u64().unwrap().to_string().into();
            row["previous_hash"] = hex::encode(header.common().previous_hash).into();
            row["previous_key_hash"] = hex::encode(header.common().previous_key_hash).into();
            records.push(row);
        }
        assert_eq!(height, layout.height);
        assert_eq!((micros, transactions, changes), expected);
        assert_eq!(balances.len(), layout.counts[0]);
        assert_eq!(records.len(), 258 + layout.microblocks);
        let boundary = records.remove(0);
        let anchor = records.last().unwrap();
        let mut raw = anchor.clone();
        raw["trees"] = trees;
        raw["trees"]["accounts"] = J::Array(
            balances
                .into_iter()
                .map(|(key, value)| json!({"key":hex::encode(key), "value":hex::encode(value)}))
                .collect(),
        );
        let context = json!({
            "anchor": anchor,
            "records": records,
            "genesis_reference": genesis,
            "lower_boundary_previous_block": boundary,
        });
        Self::materialize(context, raw, original, layout, block(&boundary))
    }
}
