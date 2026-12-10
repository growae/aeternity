use super::*;
use crate::{Contract, ObjectKind, Otp26, Reader, Value, atom, native, normalize, ok, tuple};
use ae_trie::NodeWriter;

const QUERIES: [&str; 10] = [
    "epoch",
    "length",
    "info",
    "validators",
    "pin",
    "pin_reward",
    "finalize",
    "schedule",
    "staking_epoch",
    "epoch_info_epoch",
];

fn query<A: NodeWriter + Clone, C: NodeWriter + Clone, S: chain::Source<A, C>>(
    reader: &Reader<A, C, Otp26, S>,
    env: &RunEnv<A, C>,
    name: &str,
) -> Result<(), chain::Error<A, C>> {
    match name {
        "epoch" => reader.epoch(env).map(|_| ()),
        "length" => reader.epoch_length(env).map(|_| ()),
        "info" => reader.epoch_info(env).map(|_| ()),
        "validators" => reader.validators(env).map(|_| ()),
        "pin" => reader.pin_info(env).map(|_| ()),
        "pin_reward" => reader.pin_reward(env).map(|_| ()),
        "finalize" => reader.finalize_info(env).map(|_| ()),
        "epoch_info_epoch" => reader
            .epoch_info_for_epoch(env, Value::Integer(1.into()))
            .map(|_| ()),
        "staking_epoch" => reader
            .query(env, Contract::Staking, b"get_current_epoch", vec![])
            .map(|_| ()),
        "schedule" => {
            // Match the native captured caller: fetch current validators first.
            let validators = reader
                .validators(env)?
                .into_iter()
                .map(|values| {
                    let Value::Object(ObjectKind::Address, address) = &values[0] else {
                        panic!("captured production validator address")
                    };
                    chain::Staker {
                        address: address.clone(),
                        stake: values[1].clone(),
                    }
                })
                .collect();
            reader
                .validator_schedule(
                    env,
                    crate::key(90).to_vec(),
                    validators,
                    Value::Integer(12.into()),
                )
                .map(|_| ())
        }
        _ => panic!("unknown query {name}"),
    }
}
fn native_error<A: std::fmt::Debug, C: std::fmt::Debug>(error: chain::Error<A, C>) -> J {
    let result = match error {
        chain::Error::ChainTooShort => {
            return ok(tuple(vec![atom("error"), atom("chain_too_short")]));
        }
        chain::Error::Native(error) => return native(error),
        chain::Error::Lookup(LookupError::InvalidHash) => "invalid_hash",
        chain::Error::Lookup(LookupError::StateGarbageCollected) => "state_garbage_collected",
        error => panic!("unexpected error: {error:?}"),
    };
    json!({"kind":"exception", "class":"error", "reason":atom(result)})
}

#[test]
fn every_captured_endpoint_preserves_native_missing_and_unavailable_state_results() {
    let mut count = 0;
    for row in DATA["rows"].as_array().unwrap() {
        let (memory, id) = prepare(row, false);
        let profile = genesis::reader(state(row)).profile;
        let before = memory.entries.clone();
        for case in row["bad"].as_array().unwrap().iter().chain([
            &row["open_generation"],
            &row["empty"],
            &row["pruned"],
        ]) {
            let label = case["label"].as_str().unwrap();
            let mut selected = memory.clone();
            match label {
                "open_generation" => selected.put(
                    repo::STATUS.to_vec(),
                    repo::Status {
                        revision: 4,
                        tip: Some(hash(&row["blocks"][4]["hash"])),
                    }
                    .encode(),
                ),
                "empty" => selected.put(repo::STATUS.to_vec(), repo::Status::default().encode()),
                "pruned" => {
                    selected.remove(&repo::key(repo::RECORDS, hash(&row["blocks"][1]["hash"]).0))
                }
                _ => {}
            }
            let state_before = selected.entries.clone();
            let reader =
                durable::reader(selected.view(), &id, profile.clone(), Default::default()).unwrap();
            for expected in case["queries"].as_array().unwrap() {
                let name = expected["name"].as_str().unwrap();
                let error = query(&reader, &env(case), name).unwrap_err();
                // Pruned state is retryable/unavailable locally, while preserving
                // the original native result. It is never a missing-chain fact.
                assert_eq!(
                    error.is_operational(),
                    label == "pruned",
                    "{label} / {name}"
                );
                assert_eq!(
                    normalize(&native_error(error)),
                    normalize(&expected["result"]),
                    "protocol {} / {label} / {name}",
                    row["protocol"]
                );
                assert_eq!(selected.entries, state_before);
                count += 1;
            }
        }
        assert_eq!(memory.entries, before);
    }
    assert_eq!(count, 216);
}

#[test]
fn every_query_retries_operational_failures_and_retains_explicit_state_without_fallback() {
    for row in DATA["rows"].as_array().unwrap() {
        let (memory, id) = prepare(row, false);
        let profile = genesis::reader(state(row)).profile;
        let reader =
            durable::reader(memory.view(), &id, profile.clone(), Default::default()).unwrap();
        let view = reader.view(&RunEnv::Top).unwrap();
        let roots = view.trees.roots();
        let explicit = RunEnv::View(view);
        let key = hash(&row["blocks"][1]["hash"]);
        let before = memory.entries.clone();
        for failure in [
            repo::key(repo::KEYS, 1u64.to_be_bytes()),
            repo::key(repo::BLOCKS, key.0),
            repo::key(repo::RECORDS, key.0),
            repo::key(repo::NODES, roots.accounts.unwrap().0),
            repo::key(repo::NODES, roots.contracts.unwrap().0),
        ] {
            let mut failed = memory.clone();
            failed.failure = Some(failure);
            let broken =
                durable::reader(failed.view(), &id, profile.clone(), Default::default()).unwrap();
            for name in QUERIES {
                let error = query(&broken, &RunEnv::Top, name).unwrap_err();
                assert!(error.is_operational(), "{name}: {error:?}");
                query(&reader, &RunEnv::Top, name).unwrap();
                // Already acquired immutable state bypasses the failed selector
                // and keeps its own backend, rather than silently recapturing.
                query(&broken, &explicit, name).unwrap();
                assert_eq!(reader.view(&RunEnv::Top).unwrap().trees.roots(), roots);
                assert_eq!(memory.entries, before);
            }
        }
        let mut limited_profile = (*profile).clone();
        limited_profile.maximum_steps = 0;
        let limited = durable::reader(
            memory.view(),
            &id,
            Arc::new(limited_profile),
            Default::default(),
        )
        .unwrap();
        for name in QUERIES {
            assert!(
                query(&limited, &RunEnv::Top, name)
                    .unwrap_err()
                    .is_operational()
            );
            query(&reader, &RunEnv::Top, name).unwrap();
        }
        assert_eq!(memory.entries, before);
    }
}
