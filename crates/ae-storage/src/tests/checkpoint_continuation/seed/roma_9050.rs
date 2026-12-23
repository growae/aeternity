use super::*;
use serde_json::json;

// Reconstruct the anchor from the already checked records instead of adding
// another copy of 3,362 account leaves and 1,425 complete context blocks.
// These are fixture reads. The new execution begins at key 9051.
impl Checked {
    pub(in super::super) fn fixture_9050() -> Self {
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
        for mut row in continuous::after_6998_through_9050() {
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
                    if height >= 8794 {
                        transactions += micro.transactions.len();
                    }
                    0.into()
                }
            };
            assert_eq!(row["height"], height);
            work = work.add(&node_work);
            assert_eq!(work, number(&row["cumulative_work"]));
            changes += continuation::advance_accounts(&mut balances, &row);
            if height < 8793 {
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
        assert_eq!((height, micros, transactions), (9050, 6185, 1697));
        assert_eq!((changes, balances.len()), (19_205, 3362));
        assert_eq!(records.len(), 1426);
        let boundary = records.remove(0);
        let anchor = records.last().unwrap();
        let mut raw = anchor.clone();
        raw["trees"] = continuous::channel_window()["anchor_trees"].take();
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
        Self::materialize(
            context,
            raw,
            original,
            Layout {
                height: 9050,
                hash: "21d3294dc1cdf6f07bae3f3647546d76085cc5756b724e3f11e778506038700c",
                counts: [3362, 0, 1, 34, 9, 0, 18, 0],
                microblocks: 1168,
            },
            block(&boundary),
        )
    }
}
