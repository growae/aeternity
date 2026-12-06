// aemon_mon_ttl handle_cast transitions, aeternity fa2a6d7.
use ae_types::{Hash256, Unsigned};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Queue {
    entries: BTreeMap<Hash256, Unsigned>,
    publisher_height: u64,
}
impl Queue {
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    // The size observation precedes insertion, and is emitted only when the
    // publisher height advances. Publishing at height zero emits no sample.
    pub fn insert(&mut self, height: u64, hash: Hash256, ttl: Unsigned) -> Option<usize> {
        let size = if height > self.publisher_height {
            self.publisher_height = height;
            Some(self.entries.len())
        } else {
            None
        };
        self.entries.insert(hash, ttl);
        size
    }
    pub fn confirm(&mut self, hash: &Hash256) -> bool {
        self.entries.remove(hash).is_some()
    }
    pub fn expire(&mut self, height: u64) -> usize {
        let before = self.entries.len();
        self.entries.retain(|_, ttl| *ttl >= Unsigned::from(height));
        before - self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_tx::{SignedTransaction, Transaction, TransactionLeaf};
    use serde_json::{Value, json};
    fn state(queue: &Queue) -> Value {
        json!({"publisher_height":queue.publisher_height,"transactions":queue.entries.iter().map(|(hash,ttl)|json!({"hash":hex::encode(hash.0),"ttl":ttl.to_u64().unwrap()})).collect::<Vec<_>>()})
    }
    #[test]
    fn queue_and_metric_callbacks_match_all_original_monitor_ttl_transitions() {
        // Captured twice from unchanged aemon_mon_ttl callbacks at fa2a6d7;
        // external provenance pins the source, adapters and capture bytes.
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/erlang_monitor_ttl.json"))
                .unwrap();
        let transactions: BTreeMap<_, _> = fixture["transactions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let signed = SignedTransaction::<Transaction>::decode(
                    &hex::decode(row["signed"].as_str().unwrap()).unwrap(),
                )
                .unwrap();
                assert_eq!(hex::encode(signed.hash().0), row["hash"]);
                let TransactionLeaf::Spend(tx) = signed.transaction().leaf() else {
                    panic!("native spend fixture")
                };
                assert_eq!(tx.ttl().to_u64().unwrap(), row["ttl"].as_u64().unwrap());
                (
                    row["id"].as_u64().unwrap(),
                    (signed.hash(), tx.ttl().clone()),
                )
            })
            .collect();
        let mut queue = Queue::default();
        let steps = fixture["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 16);
        for (index, row) in steps.iter().enumerate() {
            assert_eq!(state(&queue), row["before"], "before step {index}");
            let input = &row["input"];
            let mut metrics = Vec::new();
            match input["kind"].as_str().unwrap() {
                "publish"=>{
                    let (hash,ttl)=&transactions[&input["transaction"].as_u64().unwrap()];
                    if let Some(size)=queue.insert(input["height"].as_u64().unwrap(),*hash,ttl.clone()) { metrics.push(json!({"kind":"queue_size","value":size})); }
                }
                "confirm"=>{queue.confirm(&transactions[&input["transaction"].as_u64().unwrap()].0);}
                "height"=>metrics.push(json!({"kind":"ttl_expired","value":queue.expire(input["height"].as_u64().unwrap())})),
                _=>panic!("native action"),
            }
            assert_eq!(state(&queue), row["after"], "after step {index}");
            assert_eq!(
                json!(metrics),
                row["metrics"],
                "metric callbacks step {index}"
            );
        }
    }
}
