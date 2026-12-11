use super::*;
use ae_codec::headers::HeaderMode;
use ae_consensus::insertion;
use ae_protocol::ConsensusAlgorithm;
use serde_json::Value;
use std::collections::BTreeMap;

fn decode(row: &Value) -> Header {
    let h = Header::decode(
        &hex::decode(row["hex"].as_str().unwrap()).unwrap(),
        HeaderMode::Hyperchain,
    )
    .unwrap();
    assert_eq!(hex::encode(h.hash().unwrap().0), row["hash"]);
    h
}

#[test]
fn native_hc_target_callbacks_separate_header_rejection_from_finalization_reads() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_hc_context_callbacks.json"
    ))
    .unwrap();
    let (mut immediate, mut stateful) = (0, 0);
    for row in fixture["cases"].as_array().unwrap() {
        let input = &row["input"];
        let Header::Key(candidate) = decode(&input["candidate"]) else {
            continue;
        };
        let database: BTreeMap<_, _> = input["database"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let h = decode(r);
                (h.hash().unwrap(), h)
            })
            .collect();
        let header = Header::Key(candidate.clone());
        let ctx = insertion::build(&header, ConsensusAlgorithm::Hyperchain, 1, |hash| {
            database.get(&hash).cloned().ok_or(hash)
        })
        .unwrap();
        context::<(), (), ()>(
            &Block::Key(candidate.clone()),
            &ctx.previous,
            &ctx.previous_key,
        )
        .unwrap();
        let result = key_target_count::<(), (), ()>(&candidate, &ctx.previous_key);
        if candidate.end_of_epoch && u64::from(candidate.target) == candidate.common.height {
            assert!(result.is_ok());
            // The prefix must defer these ten cases to selected-state
            // finalization. This test does not claim to execute that contract.
            assert_eq!(row["env_calls"], 1);
            assert_eq!(row["state_reads"].as_array().unwrap().len(), 1);
            stateful += 1;
        } else {
            let actual = match result {
                Ok(()) => None,
                Err(Error::WrongTarget) => Some("wrong_number_of_non_holes"),
                Err(Error::InvalidEndOfEpoch) => Some("eoe_invalid"),
                e => panic!("{}: {e:?}", input["id"]),
            };
            assert_eq!(actual, row["result"]["error"].as_str(), "{}", input["id"]);
            assert_eq!(row["env_calls"], 0);
            assert!(row["state_reads"].as_array().unwrap().is_empty());
            immediate += 1;
        }
    }
    assert_eq!((immediate, stateful), (24, 10));
}
