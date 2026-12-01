use ae_channels::admission::{Admission, Error, Owner};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Barrier},
};

fn result(r: Result<(), Error>) -> &'static str {
    match r {
        Ok(()) => "ok",
        Err(Error::Exists) => "exists",
        Err(Error::ChannelCountLimitExceeded) => "channel_count_limit_exceeded",
        Err(e) => panic!("unexpected operational failure {e:?}"),
    }
}
#[test]
fn original_admission_process_traces_match_registration_limits_and_death() {
    let f: Value =
        serde_json::from_str(include_str!("fixtures/erlang_channel_admission.json")).unwrap();
    let mut steps = 0;
    for run in f["runs"].as_array().unwrap() {
        let registry = Admission::new(run["initial_limit"].as_u64().unwrap() as usize, 1000);
        let mut owners: BTreeMap<u64, Owner> = BTreeMap::new();
        for row in run["rows"].as_array().unwrap() {
            let got = match row["op"].as_str().unwrap() {
                "limit" => {
                    result(registry.set_new_channel_limit(row["value"].as_u64().unwrap() as usize))
                }
                "kill" => {
                    owners.remove(&row["owner"].as_u64().unwrap());
                    "ok"
                }
                op => {
                    let owner = owners
                        .entry(row["owner"].as_u64().unwrap())
                        .or_insert_with(|| registry.owner().unwrap());
                    result(if op == "new" {
                        owner.allow_new()
                    } else {
                        assert_eq!(op, "returning");
                        owner.register_returning()
                    })
                }
            };
            assert_eq!(
                got,
                row["result"].as_str().unwrap(),
                "seed {} step {steps}: {row}",
                run["seed"]
            );
            assert_eq!(
                registry.admitted().unwrap(),
                row["count"].as_u64().unwrap() as usize
            );
            steps += 1;
        }
        drop(owners);
        assert_eq!(registry.admitted(), Ok(0));
        assert_eq!(run["final_count"], 0);
    }
    assert_eq!(steps, 968);
}

#[test]
fn concurrent_admission_capacity_and_retired_generations_keep_exact_ownership() {
    let registry = Admission::new(3, 8);
    let barrier = Arc::new(Barrier::new(9));
    let mut threads = vec![];
    for _ in 0..8 {
        let r = registry.clone();
        let b = barrier.clone();
        threads.push(std::thread::spawn(move || {
            let o = r.owner().unwrap();
            b.wait();
            let admitted = o.allow_new();
            (o, admitted)
        }));
    }
    barrier.wait();
    let mut owners = vec![];
    let mut allowed = 0;
    for t in threads {
        let (o, r) = t.join().unwrap();
        match r {
            Ok(()) => allowed += 1,
            Err(Error::ChannelCountLimitExceeded) => o.register_returning().unwrap(),
            Err(e) => panic!("{e:?}"),
        };
        owners.push(o);
    }
    assert_eq!(allowed, 3);
    assert_eq!(registry.admitted(), Ok(8));
    let extra = registry.owner().unwrap();
    assert_eq!(extra.register_returning(), Err(Error::ResourceLimit));
    assert_eq!(owners[0].allow_new(), Err(Error::ChannelCountLimitExceeded));
    assert_eq!(owners[0].register_returning(), Err(Error::Exists));
    registry.close();
    assert!(matches!(registry.owner(), Err(Error::Closed)));
    assert_eq!(extra.register_returning(), Err(Error::Closed));
    assert_eq!(registry.admitted(), Ok(8));
    let replacement = Admission::new(1, 1);
    let new = replacement.owner().unwrap();
    new.allow_new().unwrap();
    drop(owners);
    assert_eq!(registry.admitted(), Ok(0));
    assert_eq!(replacement.admitted(), Ok(1));
    drop(new);
    assert_eq!(replacement.admitted(), Ok(0));
}

#[tokio::test]
async fn admission_guard_retires_when_an_owning_task_is_aborted_before_or_after_poll() {
    for entered in [false, true] {
        let registry = Admission::new(1, 2);
        let owner = registry.owner().unwrap();
        owner.allow_new().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _owner = owner;
            let _ = tx.send(());
            std::future::pending::<()>().await;
        });
        if entered {
            rx.await.unwrap();
        }
        assert_eq!(registry.admitted(), Ok(1));
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(registry.admitted(), Ok(0));
    }
}
