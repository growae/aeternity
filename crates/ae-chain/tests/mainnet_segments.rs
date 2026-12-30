use ae_chain::{
    admission::{self, BodyError, PowError, PowRules},
    block::{Block, DecodeConfig, MicroBlock},
};
use ae_codec::headers::{Header, HeaderMode, KeyHeader};
use ae_consensus::headers::{self, Checkpoints, Context, Error};
use ae_protocol::NetworkProfile;
use num_bigint::{BigInt, Sign};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::LazyLock};

static DATA: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(include_str!("fixtures/mainnet_segments.json")).unwrap());

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn header(value: &Value) -> Header {
    Header::decode(&bytes(value), HeaderMode::ProofOfWork).unwrap()
}
fn key(value: &Value) -> KeyHeader {
    let Header::Key(key) = header(value) else {
        panic!("expected key header")
    };
    key
}
fn micro(value: &Value) -> MicroBlock {
    let Block::Micro(block) =
        Block::decode(&bytes(&value["block"]), DecodeConfig::default()).unwrap()
    else {
        panic!("expected microblock")
    };
    block
}
fn rows() -> &'static [Value] {
    DATA["rows"].as_array().unwrap()
}
fn rules(now_ms: u64) -> PowRules {
    PowRules {
        edge_bits: Default::default(),
        now_ms,
        micro_cycle_ms: 3000,
        configured_gas_limit: 6_000_000.into(),
        body_limits: Default::default(),
    }
}
fn result(value: Result<(), PowError>) -> Value {
    let (scope, reason) = match value {
        Ok(()) => return json!("ok"),
        Err(PowError::Header(Error::MicroInterval)) => ("header", "bad_micro_block_interval"),
        Err(PowError::Header(Error::FutureTimestamp)) => ("header", "block_from_the_future"),
        Err(PowError::Header(Error::Protocol(_))) => ("header", "protocol_version_mismatch"),
        Err(PowError::Body(BodyError::TransactionsHash)) => ("block", "malformed_txs_hash"),
        Err(PowError::Body(BodyError::GasLimit)) => ("block", "gas_limit_exceeded"),
        other => panic!("unexpected admission result: {other:?}"),
    };
    json!(["error", [scope, reason]])
}

#[test]
fn mainnet_fork_boundaries_preserve_work_context_and_leader_signatures() {
    let network = NetworkProfile::mainnet();
    let mut protocols = BTreeSet::new();
    let mut heights = BTreeSet::new();
    let mut micros = 0;
    for row in rows() {
        let candidate = key(&row["key"]);
        let previous = header(&row["previous"]);
        let recent: Vec<_> = row["recent"].as_array().unwrap().iter().map(key).collect();
        assert_eq!(recent.len(), 18);
        let context = Context {
            previous: &previous,
            previous_key: recent.last().unwrap(),
            recent_keys: &recent,
        };
        let h = Header::Key(candidate.clone());
        assert_eq!(h.encode().unwrap(), bytes(&row["key"]));
        assert_eq!(h.hash().unwrap().0.as_slice(), bytes(&row["hash"]));
        assert_eq!(u64::from(candidate.target), row["target"].as_u64().unwrap());
        assert_eq!(
            u64::from(candidate.common.version),
            row["protocol"].as_u64().unwrap()
        );
        assert_eq!(candidate.common.height, row["height"].as_u64().unwrap());
        headers::validate_header(&h, &network, candidate.time, &context, &Checkpoints::new())
            .unwrap();
        heights.insert(candidate.common.height);
        for row in row["micros"].as_array().unwrap() {
            let block = micro(row);
            let previous = header(&row["previous"]);
            let context = Context {
                previous: &previous,
                previous_key: &candidate,
                recent_keys: &[],
            };
            let h = Header::Micro(block.header.clone());
            assert_eq!(h.encode().unwrap(), bytes(&row["header"]));
            assert_eq!(h.hash().unwrap().0.as_slice(), bytes(&row["hash"]));
            assert_eq!(row["signature"], "ok");
            headers::validate_header(
                &h,
                &network,
                block.header.time,
                &context,
                &Checkpoints::new(),
            )
            .unwrap();
            let mut bad = block.header;
            bad.signature.fill(0);
            assert_eq!(
                headers::validate_context(&Header::Micro(bad), &context, &Checkpoints::new()),
                Err(Error::MicroSignature)
            );
            assert_eq!(
                row["mutations"]["signature"],
                json!(["error", "signature_verification_failed"])
            );
            protocols.insert(candidate.common.version);
            micros += 1;
        }
    }
    assert_eq!(rows().len(), 17);
    assert_eq!(micros, 24);
    assert_eq!(protocols, (1..=6).collect());
    for fork in [47800, 90800, 161150, 441444, 941700] {
        for height in [fork - 1, fork, fork + 1] {
            assert!(heights.contains(&height));
        }
    }
}

#[test]
fn canonical_mainnet_bodies_roots_and_historical_pricing_match_original() {
    let mut transactions = 0;
    for segment in rows() {
        for row in segment["micros"].as_array().unwrap() {
            let block = micro(row);
            let previous = header(&row["previous"]);
            assert_eq!(
                Block::Micro(block.clone()).encode().unwrap(),
                bytes(&row["block"])
            );
            assert_eq!(admission::gas(&block).unwrap().to_string(), row["gas"]);
            assert_eq!(
                result(admission::validate_pow_micro(
                    &block,
                    &NetworkProfile::mainnet(),
                    Some(&previous),
                    &rules(block.header.time)
                )),
                row["validation"]
            );
            let expected = row["transactions"].as_array().unwrap();
            assert_eq!(block.transactions.len(), expected.len());
            let protocol = block.header.common.version.try_into().unwrap();
            for (signed, row) in block.transactions.iter().zip(expected) {
                assert_eq!(signed.encode(), bytes(&row["signed"]));
                assert_eq!(signed.hash().0.as_slice(), bytes(&row["hash"]));
                let tx = signed.transaction().view();
                let pricing = tx.pricing(&block.header.common.height.into(), protocol);
                let fee = BigInt::from_bytes_be(Sign::Plus, tx.fee().as_bytes());
                assert_eq!(fee.to_string(), row["fee"]);
                assert_eq!(pricing.minimum_fee.to_string(), row["minimum_fee"]);
                assert_eq!(pricing.gas_limit.to_string(), row["gas_limit"]);
                assert_eq!(
                    pricing.minimum_block_gas.to_string(),
                    row["minimum_block_gas"]
                );
                transactions += 1;
            }
        }
    }
    assert_eq!(transactions, 285);
}

#[test]
fn mainnet_body_mutations_preserve_original_admission_errors_and_gas_edges() {
    for segment in rows() {
        for row in segment["micros"].as_array().unwrap() {
            let block = micro(row);
            let previous = header(&row["previous"]);
            let rules = rules(block.header.time);
            let check = |block: &MicroBlock, rules: &PowRules, name: &str| {
                assert_eq!(
                    result(admission::validate_pow_micro(
                        block,
                        &NetworkProfile::mainnet(),
                        Some(&previous),
                        rules
                    )),
                    row["mutations"][name],
                    "height {} mutation {name}",
                    segment["height"]
                );
            };
            let mut bad = block.clone();
            bad.header.transactions_hash.fill(0);
            check(&bad, &rules, "root");
            bad = block.clone();
            bad.header.time = headers::timestamp(&previous)
                + if matches!(previous, Header::Micro(_)) {
                    3000
                } else {
                    1
                }
                - 1;
            check(&bad, &rules, "interval");
            bad = block.clone();
            bad.header.time = rules.now_ms + 540_000;
            check(&bad, &rules, "future");
            bad = block.clone();
            bad.header.common.version = if bad.header.common.version == 1 {
                2
            } else {
                bad.header.common.version - 1
            };
            check(&bad, &rules, "protocol");
            let mut gas_rules = rules;
            gas_rules.configured_gas_limit = admission::gas(&block).unwrap() - 1;
            check(&block, &gas_rules, "gas_below");
            gas_rules.configured_gas_limit += 1;
            check(&block, &gas_rules, "gas_exact");
        }
    }
}

#[path = "mainnet_segments/lima.rs"]
mod lima;

#[path = "mainnet_segments/ceres.rs"]
mod ceres;
#[path = "mainnet_segments/iris.rs"]
mod iris;
#[path = "mainnet_segments/rewards.rs"]
mod reward_cases;

#[path = "mainnet_segments/roma.rs"]
mod roma;

#[path = "mainnet_segments/third_owner.rs"]
mod third_owner;

#[path = "mainnet_segments/oracle_expiry.rs"]
mod oracle_expiry;

#[path = "mainnet_segments/incoming.rs"]
mod incoming;

#[path = "mainnet_segments/reuse.rs"]
mod reuse;

#[path = "mainnet_segments/forwarding.rs"]
mod forwarding;

#[path = "mainnet_segments/expiry.rs"]
mod expiry;

#[path = "mainnet_segments/ring.rs"]
mod ring;
