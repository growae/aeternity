use super::*;
use serde_json::json;

// The anchors are reconstructed from fixed, independently checked history.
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

    fn through_9750() -> (Vec<J>, J) {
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
        (rows, trees)
    }

    pub(in super::super) fn fixture_9750() -> (Self, J) {
        let (rows, trees) = Self::through_9750();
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

    pub(in super::super) fn channel_9994() -> (Vec<u8>, Vec<u8>) {
        (
        hex::decode("98101c7f37cb19ef8ca00820642cef57d529df5ddde1a4e34d2ff403f4771342").unwrap(),
        hex::decode("f8773a01a101c54301722d5d070b3e8e0034ec47ab453f49b82fb0bb3b4896592d4e97f58244a1018dd9d4d4c32c3c7d0c6864844c97f31b05aac0d1b2925ea21e97778cad7fbb068207d08203e88203e881c8c0a0eb50059a291b43705d3cf9986c85e4794c551c43acb2a122aacf48c63e84deba01000a00").unwrap()
    )
    }

    fn through_10000() -> (Vec<J>, J) {
        let (mut rows, mut trees) = Self::through_9750();
        for (height, digest) in [
            (
                9760,
                "4e04c949d9cffcaac296fbd6e12cd36ec7cd9fda69b45e599d4bd5e0f6129ef3",
            ),
            (
                9851,
                "bbc6cb93c1e5e0abc3939c7d439511b535f30fd2169dc8fa2ab00e8ffc1be25c",
            ),
            (
                10000,
                "a9682f373ab9637880105789ee01dd1d08455c0df41d2519de37451a20f1595b",
            ),
        ] {
            let mut window = checked_json(
                &format!("tests/fixtures/mainnet_checkpoint_{height}.json"),
                digest,
            );
            rows.append(window["rows"].as_array_mut().unwrap());
            assert_eq!(rows.last().unwrap()["height"], height);
        }
        // The eighth channel is the only nonaccount change in these
        // three windows. Share the exact raw entry with its creation test.
        let (key, value) = Self::channel_9994();
        let channels = trees["channels"].as_array_mut().unwrap();
        channels.push(json!({"key":hex::encode(key),"value":hex::encode(value)}));
        channels.sort_by_key(|leaf| bytes(&leaf["key"]));
        (rows, trees)
    }

    pub(in super::super) fn fixture_10000() -> (Self, J) {
        let (rows, trees) = Self::through_10000();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10000,
                hash: "e0c95af831a4891b72289286d16b8e798101e1c20c49ba3827aa94b4c7d38b14",
                counts: [3742, 0, 8, 34, 9, 0, 18, 0],
                microblocks: 912,
            },
            trees,
            rows,
            (8383, 2029, 26_411),
        );
        (checked, opening)
    }

    pub(in super::super) fn payments_10235() -> J {
        checked_json(
            "tests/fixtures/mainnet_checkpoint_10235.json",
            "c3176b728b69d3df3ecf1a698344c501f8db5b98875b446b808069e8f7d28c54",
        )
    }

    fn through_10235() -> (Vec<J>, J) {
        let (mut rows, trees) = Self::through_10000();
        rows.append(Self::payments_10235()["rows"].as_array_mut().unwrap());
        (rows, trees)
    }

    pub(in super::super) fn fixture_10235() -> (Self, J) {
        let (rows, trees) = Self::through_10235();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10235,
                hash: "20f76fc9a881fb8953ec3c067ddf5f1a21ba54c93da537d987e4698c2362a47b",
                counts: [3765, 0, 8, 34, 9, 0, 18, 0],
                microblocks: 328,
            },
            trees,
            rows,
            (8704, 368, 27_351),
        );
        (checked, opening)
    }

    pub(in super::super) fn payments_10243() -> J {
        checked_json(
            "tests/fixtures/mainnet_checkpoint_10243.json",
            "86f7310d7ffbf894d0df8f2a59d8c58d3636ee06aa6582c5968500853c052b97",
        )
    }

    fn through_10243() -> (Vec<J>, J) {
        let (mut rows, trees) = Self::through_10235();
        rows.append(Self::payments_10243()["rows"].as_array_mut().unwrap());
        (rows, trees)
    }

    pub(in super::super) fn fixture_10243() -> (Self, J) {
        let (rows, trees) = Self::through_10243();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10243,
                hash: "a5b14cc40b47de3f3b3a6f66546ebc99cfc169dfae304e40a4e5c6265bee23b3",
                counts: [3789, 0, 8, 34, 9, 0, 18, 0],
                microblocks: 742,
            },
            trees,
            rows,
            (9121, 957, 28_495),
        );
        (checked, opening)
    }

    pub(in super::super) fn payments_10380() -> J {
        checked_json(
            "tests/fixtures/mainnet_checkpoint_10380.json",
            "0bb1f258003b90d05b1a6a63ac5e57ee8603fc04baf079dc29ddda998d84edda",
        )
    }

    fn through_10380() -> (Vec<J>, J) {
        let (mut rows, trees) = Self::through_10243();
        rows.append(Self::payments_10380()["rows"].as_array_mut().unwrap());
        (rows, trees)
    }

    pub(in super::super) fn fixture_10380() -> (Self, J) {
        let (rows, trees) = Self::through_10380();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10380,
                hash: "66dad307d030ffb2368a201c28b18db203dcc0d333d9de90bf2331e22f71b6ed",
                counts: [3823, 0, 8, 34, 9, 0, 18, 0],
                microblocks: 1073,
            },
            trees,
            rows,
            (9463, 1473, 29_519),
        );
        (checked, opening)
    }

    pub(in super::super) fn payments_10381() -> J {
        checked_json(
            "tests/fixtures/mainnet_checkpoint_10381.json",
            "19dfe29bf2511d9866e4f94d4d80d49a6552160243879c87c5f41238e1374b13",
        )
    }

    fn through_10381() -> (Vec<J>, J) {
        let (mut rows, trees) = Self::through_10380();
        rows.append(Self::payments_10381()["rows"].as_array_mut().unwrap());
        (rows, trees)
    }

    pub(in super::super) fn fixture_10381() -> (Self, J) {
        let (rows, trees) = Self::through_10381();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10381,
                hash: "525df0c76fdeac135a0707b7e4dd8b286f8a05ba0d24f333b0a1e5e75f00f9b0",
                counts: [3823, 0, 8, 34, 9, 0, 18, 0],
                microblocks: 1155,
            },
            trees,
            rows,
            (9545, 1555, 29_684),
        );
        (checked, opening)
    }

    pub(in super::super) const CHANNEL_10452_KEY: &str =
        "de36820342c654d013c814d63a264b6fe0bdc552015871fb57e049ea21b4cc8d";
    pub(in super::super) const CHANNEL_10452_VALUE: &str = "f8773a01a1016ab81dd54d49b84d3b41219cf14eefad27027efe6f1c4996069642142f51d59aa101913952c59fcb575d26f5a39eedf9658d9eb9c657be0b0f6050e18a6ffc253b4f830186a082c35082c3500ac0a03076fd6f6757a2fa16ca10dfd7691524fc1734b096b92ce9c0f06f3056cd8b3401000300";

    pub(in super::super) fn payments_10650() -> J {
        checked_json(
            "tests/fixtures/mainnet_checkpoint_10650.json",
            "221ffc3ae730edefc4dca743c1517c5041dd7e54156da86457708a3616274b34",
        )
    }

    fn through_10650() -> (Vec<J>, J) {
        let (mut rows, mut trees) = Self::through_10381();
        rows.append(Self::payments_10650()["rows"].as_array_mut().unwrap());
        // The original channel closed at 10449. Only the replacement
        // remains in the new anchor, under the creator's next nonce.
        let channels = trees["channels"].as_array_mut().unwrap();
        channels.push(json!({"key":Self::CHANNEL_10452_KEY,"value":Self::CHANNEL_10452_VALUE}));
        channels.sort_by_key(|leaf| bytes(&leaf["key"]));
        (rows, trees)
    }

    pub(in super::super) fn fixture_10650() -> (Self, J) {
        let (rows, trees) = Self::through_10650();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10650,
                hash: "bedd808c5a0d42eb4bf698e31f1813a6d16b65d17287225d4f8d21b548bce9b2",
                counts: [3844, 0, 9, 34, 9, 0, 18, 0],
                microblocks: 118,
            },
            trees,
            rows,
            (9733, 147, 30_467),
        );
        (checked, opening)
    }

    pub(in super::super) fn payments_10774() -> J {
        checked_json(
            "tests/fixtures/mainnet_checkpoint_10774.json",
            "8365c147f3f86dc7c98a17ef88a845dc26ba227ff91ba60afcb9693b3daa5a4f",
        )
    }

    pub(super) fn through_10774() -> (Vec<J>, J) {
        let (mut rows, trees) = Self::through_10650();
        // The deposit channel opened and closed inside this interval.
        // No other channel changed before the closing key.
        rows.append(Self::payments_10774()["rows"].as_array_mut().unwrap());
        (rows, trees)
    }

    pub(in super::super) fn fixture_10774() -> (Self, J) {
        let (rows, trees) = Self::through_10774();
        let opening = rows.last().unwrap().clone();
        let checked = Self::from_6998(
            Layout {
                height: 10774,
                hash: "1ff19c8d5db424bf42916d5429a0a6f2d0214a0928e980498e61dd6b4bdb48af",
                counts: [3895, 0, 9, 34, 9, 0, 18, 0],
                microblocks: 882,
            },
            trees,
            rows,
            (10_592, 1191, 32_639),
        );
        (checked, opening)
    }

    pub(super) fn from_6998(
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
            // Keep only the final predecessor. Generation 9978 ends in
            // two micros, so key 9979 links to the second, not the key.
            if height == layout.first_key() - 1 {
                records.clear();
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
