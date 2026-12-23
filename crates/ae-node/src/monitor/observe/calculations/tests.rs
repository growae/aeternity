use super::*;
use ae_chain::block::Block;
use ae_tx::{SignedTransaction, Transaction};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::LazyLock};

static NATIVE: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_monitor_generations.json"
    )))
    .unwrap()
});
fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &Value) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn public() -> AccountPublicKey {
    let mut bytes = [0; 32];
    bytes[31] = 1;
    AccountPublicKey(bytes)
}
fn blocks(fixture: &Value) -> BTreeMap<Hash256, Block> {
    for row in fixture["transactions"].as_array().unwrap() {
        let wire = bytes(&row["signed"]);
        let tx = SignedTransaction::<Transaction>::decode(&wire).unwrap();
        assert_eq!(tx.encode(), wire);
        assert_eq!(tx.hash(), hash(&row["hash"]));
        assert_eq!(
            tx.transaction().view().wire_size(),
            row["unsigned_size"].as_u64().unwrap() as usize
        );
        let protocol =
            ae_protocol::Protocol::try_from(fixture["protocol"].as_u64().unwrap() as u32).unwrap();
        assert_eq!(
            tx.transaction()
                .view()
                .gas_limit(&10.into(), protocol)
                .to_string(),
            row["gas"].to_string()
        );
    }
    fixture["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let wire = bytes(&row["wire"]);
            // These original constructed callback inputs are decoded, not admitted
            // as valid ledger blocks; their controlled roots/signatures are retained.
            let block = Block::decode(&wire, Default::default()).unwrap();
            assert_eq!(block.encode().unwrap(), wire);
            let expected = hash(&row["hash"]);
            assert_eq!(block.hash().unwrap(), expected);
            (expected, block)
        })
        .collect()
}
fn micro_block(block: &Block) -> &MicroBlock {
    let Block::Micro(micro) = block else {
        panic!("native micro input")
    };
    micro
}
fn observed(effect: Effect) -> Value {
    match effect {
        Effect::Metric(name, value) => {
            json!({"kind":"metric","name":name,"value":serde_json::from_str::<Value>(&value.to_string()).unwrap()})
        }
        Effect::Confirm(hash) => json!({"kind":"confirm","hash":hex::encode(hash.0)}),
        Effect::Expire(height) => json!({"kind":"expire","height":height}),
        Effect::Failure(error) => panic!("ordinary captured generation failed: {error:?}"),
    }
}
// This is the original aemon_metrics callback-to-effect mapping. It does not
// change sample values to match Rust. The reference callback adapter records
// a fork once; native aemon_metrics expands it into two concrete updates.
fn expected(events: &[Value]) -> Vec<Value> {
    let mut out = vec![];
    for event in events {
        match event["kind"].as_str().unwrap() {
            "ttl_transaction" => out.push(json!({"kind":"confirm","hash":event["hash"]})),
            "ttl_height" => out.push(json!({"kind":"expire","height":event["height"]})),
            "metric" => {
                let name = match event["name"].as_str().unwrap() {
                    "block_tx_total" => "block.tx.total.micro",
                    "block_gas_per_tx" => "block.gas.per_tx.micro",
                    "block_size_per_tx" => "block.size.per_tx.micro",
                    "block_gas_total" => "block.gas.total.micro",
                    "confirmation_delay" => "confirmation.delay",
                    "gen_stats_tx" => "gen_stats.tx.total",
                    "gen_stats_tx_monitoring" => "gen_stats.tx.monitoring",
                    "gen_stats_microblocks" => "gen_stats.microblocks.total",
                    "chain_top_difficulty" => "chain.top.difficulty",
                    "fork_micro" => {
                        out.push(json!({"kind":"metric","name":"forks.micro.count","value":1}));
                        "forks.micro.height"
                    }
                    "block_propagation_time" => {
                        if event["value"].as_i64().unwrap() < 1 {
                            continue;
                        }
                        match event["block_type"].as_str().unwrap() {
                            "key" => "block.propagation_time.key",
                            "micro" => "block.propagation_time.micro",
                            _ => panic!("native block type"),
                        }
                    }
                    "block_time_since_prev" => {
                        if event["value"].as_i64().unwrap() < 1 {
                            continue;
                        }
                        match event["block_type"].as_str().unwrap() {
                            "key" => "block.time_since_prev.key",
                            "micro" => "block.time_since_prev.micro",
                            _ => panic!("native block type"),
                        }
                    }
                    other => panic!("unmapped native metric {other}"),
                };
                out.push(json!({"kind":"metric","name":name,"value":event["value"]}));
            }
            other => panic!("unexpected worker callback event {other}"),
        }
    }
    out
}
fn compare(actual: Vec<Value>, row: &Value) {
    assert_eq!(
        actual,
        expected(row["output"]["events"].as_array().unwrap()),
        "{}",
        row["name"]
    );
}

#[test]
fn original_generation_and_micro_effects_match_shared_production_calculations() {
    let mut counts = (0, 0);
    for group in NATIVE["protocols"].as_array().unwrap() {
        let all = blocks(&group["fixture"]);
        for row in group["cases"].as_array().unwrap() {
            let mut actual = vec![];
            if row["name"].as_str().unwrap().starts_with("micro_") {
                let block = &all[&hash(&row["input"]["hash"])];
                micro(micro_block(block), |effect| actual.push(observed(effect))).unwrap();
                counts.0 += 1;
            } else {
                let micros: Vec<_> = row["input"]["micros"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|h| micro_block(&all[&hash(h)]).clone())
                    .collect();
                generation(
                    row["input"]["height"].as_u64().unwrap(),
                    &micros,
                    public(),
                    |effect| actual.push(observed(effect)),
                );
                counts.1 += 1;
            }
            compare(actual, row);
        }
    }
    assert_eq!(counts, (24, 24));
}

fn payload(height: &str, timestamp: &str) -> Vec<u8> {
    let key = api::encode(api::ApiType::KeyBlockHash, &[1; 32]);
    let micro = api::encode(api::ApiType::MicroBlockHash, &[2; 32]);
    format!("{height}:{key}:{micro}:{timestamp}").into_bytes()
}

#[test]
fn monitor_payload_integers_match_erlang_decimal_fields() {
    for (text, expected) in [
        ("0", 0i128),
        ("+001", 1),
        ("-001", -1),
        ("18446744073709551616", 1i128 << 64),
    ] {
        assert_eq!(
            payload_height(&payload(text, text)),
            Ok(BigInt::from(expected))
        );
    }
    for text in ["0_9", "1_", "1__2", "-1_0", "123_456", "_0", " 10", "+", ""] {
        assert_eq!(
            payload_height(&payload(text, "900")),
            Err(Error::Data("monitor height"))
        );
        assert_eq!(
            payload_height(&payload("8", text)),
            Err(Error::Data("monitor timestamp"))
        );
    }
}

#[test]
fn monitor_decimal_error_stops_confirmations_but_statistics_count_the_generation() {
    let group = &NATIVE["protocols"][0];
    let all = blocks(&group["fixture"]);
    let row = &group["cases"][0];
    assert_eq!(row["name"], "mixed_generation");
    let ids = &row["input"]["micros"];
    let early = micro_block(&all[&hash(&ids[0])]);
    let current = micro_block(&all[&hash(&ids[1])]);
    let TransactionLeaf::Spend(template) = current.transactions[0].transaction().leaf() else {
        panic!()
    };
    for (height, stamp, field) in [
        ("0_9", "900", "monitor height"),
        ("9", "9_00", "monitor timestamp"),
    ] {
        // Synthetic callback input between the fixture's two monitoring payments.
        let mut spend = template.clone();
        spend.set_payload(payload(height, stamp));
        let tx = SignedTransaction::new(Transaction::new(TransactionLeaf::Spend(spend)), vec![]);
        let id = tx.hash();
        let mut second = current.clone();
        second.transactions.insert(0, tx);
        let mut actual = Vec::new();
        generation(10, &[early.clone(), second], public(), |effect| {
            actual.push(effect)
        });
        assert_eq!(
            actual,
            [
                Effect::Confirm(early.transactions[0].hash()),
                metric("confirmation.delay", 2),
                Effect::Confirm(id),
                Effect::Failure(Error::Data(field)),
                metric("gen_stats.tx.total", 4),
                metric("gen_stats.tx.monitoring", 3),
                metric("gen_stats.microblocks.total", 2),
            ]
        );
    }
}

#[test]
fn original_pos_selection_and_duplicate_fork_effects_match_shared_calculations() {
    let group = &NATIVE["extra"];
    let all = blocks(&group["fixture"]);
    let mut counts = (0, 0);
    for row in group["cases"].as_array().unwrap() {
        let name = row["name"].as_str().unwrap();
        let mut actual = vec![];
        match name {
            "pos_last_micro" | "pos_empty" => {
                let header = all[&hash(&row["input"]["key_hash"])].header();
                let micros: Vec<_> = pos_previous_micro(&header)
                    .into_iter()
                    .map(|h| micro_block(&all[&h]).clone())
                    .collect();
                generation(
                    row["input"]["height"].as_u64().unwrap(),
                    &micros,
                    public(),
                    |effect| actual.push(observed(effect)),
                );
                counts.0 += 1;
            }
            "no_micro_fork" | "one_micro_fork" | "repeated_observed_fork" => {
                let seen: Vec<_> = row["input"]["seen"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(hash)
                    .collect();
                let canonical: Vec<_> = row["input"]["canonical"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(hash)
                    .collect();
                for h in &seen {
                    micro(micro_block(&all[h]), |effect| actual.push(observed(effect))).unwrap();
                }
                actual.extend(micro_fork(&seen, &canonical).into_iter().map(observed));
                counts.1 += 1;
            }
            _ => continue,
        }
        compare(actual, row);
    }
    assert_eq!(counts, (2, 3));
}

#[test]
fn original_watcher_local_metric_order_matches_shared_clock_calculation() {
    let group = &NATIVE["extra"];
    let all = blocks(&group["fixture"]);
    let mut compared = 0;
    for row in group["cases"].as_array().unwrap() {
        if !matches!(
            row["name"].as_str().unwrap(),
            "pow_key_height_jump"
                | "pow_micro_height_advance"
                | "pow_micro_same_height"
                | "pos_key"
                | "pos_micro"
        ) {
            continue;
        }
        let block = &all[&hash(&row["input"]["hash"])];
        let header = block.header();
        // The immutable reference aeu_time adapter supplies 100000ms. Runtime
        // passes actual SystemTime to the exact same production calculation.
        let difficulty =
            matches!(block, Block::Key(_)).then(|| BigInt::from(ae_consensus::on_demand::TAG));
        let mut actual = vec![];
        top_metrics(&header, 100_000, difficulty, |effect| {
            actual.push(observed(effect))
        });
        let previous = match block {
            Block::Key(key) => all
                .values()
                .find(|b| matches!(b,Block::Key(k) if k.common.height + 1 == key.common.height))
                .unwrap(),
            Block::Micro(micro) => &all[&Hash256(micro.header.common.previous_hash)],
        };
        previous_time_metric(&header, Some(time(&previous.header())), |effect| {
            actual.push(observed(effect))
        });
        // Compare only watcher-local metric callbacks, not independent worker
        // scheduling or dispatch. The non-key on_chain function_clause remains
        // an explicit lifecycle gap; this test does not turn it into parity.
        let callbacks: Vec<_> = row["output"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["kind"] == "metric")
            .cloned()
            .collect();
        assert_eq!(actual, expected(&callbacks), "{}", row["name"]);
        compared += 1;
    }
    assert_eq!(compared, 5);
}
