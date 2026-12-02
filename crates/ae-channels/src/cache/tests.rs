use super::*;
use serde_json::{Value as J, json};
use std::{collections::BTreeSet, sync::LazyLock};

static NATIVE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_cache.json"
    ))
    .unwrap()
});
#[derive(Default)]
struct Memory {
    records: BTreeMap<Id, Persisted>,
    fail: u8,
}
impl Store for Memory {
    type Error = &'static str;
    fn load(&self, id: Id, limits: Limits) -> Result<Option<Persisted>, Self::Error> {
        self.records
            .get(&id)
            .map(|v| {
                v.validate(limits).map_err(|_| "limit")?;
                Ok(v.clone())
            })
            .transpose()
    }
    fn write(&mut self, id: Id, value: &Persisted, limits: Limits) -> Result<(), Self::Error> {
        value.validate(limits).map_err(|_| "limit")?;
        if self.fail == 1 {
            return Err("write failed");
        }
        self.records.insert(id, value.clone());
        if self.fail == 2 {
            Err("write committed then failed")
        } else {
            Ok(())
        }
    }
    fn remove(&mut self, id: Id) -> Result<(), Self::Error> {
        if self.fail == 3 {
            return Err("delete failed");
        }
        self.records.remove(&id);
        if self.fail == 4 {
            Err("delete committed then failed")
        } else {
            Ok(())
        }
    }
    fn delete_channel(&mut self, channel: [u8; 32]) -> Result<(), Self::Error> {
        if self.fail == 5 {
            return Err("channel delete failed");
        }
        self.records.retain(|id, _| id.channel != channel);
        Ok(())
    }
    fn accounts(
        &self,
        channel: [u8; 32],
        maximum: usize,
    ) -> Result<Vec<AccountPublicKey>, Self::Error> {
        let keys: Vec<_> = self
            .records
            .keys()
            .filter(|id| id.channel == channel)
            .map(|id| id.account)
            .collect();
        if keys.len() > maximum {
            Err("limit")
        } else {
            Ok(keys)
        }
    }
}
fn key(n: u64) -> [u8; 32] {
    let mut k = [0; 32];
    k[24..].copy_from_slice(&n.to_be_bytes());
    k
}
fn id(c: u64, a: u64) -> Id {
    Id {
        channel: key(c),
        account: AccountPublicKey(key(a)),
    }
}
fn state(n: u64) -> Arc<State> {
    Arc::new(
        State::deserialize(
            &hex::decode(NATIVE["states"][n as usize]["bytes"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap(),
    )
}
fn options(n: u64) -> Options {
    let entries = match n {
        0 => vec![],
        1 => vec![("role", "initiator"), ("old", "base"), ("replace", "a")],
        2 => vec![("replace", "b"), ("once", "temporary")],
        3 => vec![("replace", "c")],
        4 => vec![("other", "secondary")],
        _ => panic!(),
    };
    entries
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.as_bytes().to_vec()))
        .collect()
}
fn opts(value: &Options) -> J {
    json!(
        value
            .iter()
            .map(|(k, v)| json!([k, hex::encode(v)]))
            .collect::<Vec<_>>()
    )
}
fn result<T>(result: Result<T, Error<&str>>) -> J {
    json!({"result":match result {Ok(_)=>"ok",Err(Error::Exists)=>"exists",Err(Error::MissingStateTrees)=>"missing_state_trees",
        Err(Error::InvalidFsmId)=>"invalid_fsm_id",Err(e)=>panic!("{e:?}")}})
}
fn fetched(value: Option<Fetched>) -> J {
    value.map_or_else(||json!({"result":"error"}),|v|json!({"result":"ok","state":hex::encode(v.state.serialize(Default::default()).unwrap()),"options":opts(&v.options)}))
}
fn effect(effect: Effect, watchers: &mut BTreeSet<[u8; 32]>) {
    match effect {
        Effect::StartCloseWatch {
            channel,
            minimum_depth,
        } => {
            assert_eq!(minimum_depth, 4);
            watchers.insert(channel);
        }
        Effect::StopCloseWatch { channel } => {
            watchers.remove(&channel);
        }
    }
}

#[test]
fn original_cache_transitions_options_monitors_and_recovery_match() {
    assert_eq!(NATIVE["traces"].as_array().unwrap().len(), 8);
    let mut count = 0;
    for trace in NATIVE["traces"].as_array().unwrap() {
        let mut cache = Cache::new(Memory::default(), Default::default());
        let mut monitors: BTreeMap<Id, Vec<Monitor>> = BTreeMap::new();
        let mut watchers = BTreeSet::new();
        for step in trace["steps"].as_array().unwrap() {
            let cmd = step["command"].as_array().unwrap();
            let op = cmd[0].as_str().unwrap();
            let n = |i: usize| cmd[i].as_u64().unwrap();
            let channel = key(n(1));
            let response = match op {
                "new" => {
                    let id = id(n(1), n(2));
                    let r =
                        cache.insert(id, state(n(3)), options(n(5)), Token::from_bytes(key(n(4))));
                    if let Ok(m) = &r {
                        monitors.entry(id).or_default().push(*m);
                    }
                    result(r)
                }
                "update" => {
                    cache
                        .update(id(n(1), n(2)), state(n(3)), options(n(4)))
                        .unwrap();
                    json!({"result":"ok"})
                }
                "auth" => {
                    json!({"result":if cache.authenticate(id(n(1),n(2)),&Token::from_bytes(key(n(3)))){"true"}else{"false"}})
                }
                "change" => {
                    result(cache.change_token(id(n(1), n(2)), Token::from_bytes(key(n(3)))))
                }
                "fetch" => fetched(cache.fetch(id(n(1), n(2)))),
                "restore" => {
                    let id = id(n(1), n(2));
                    match cache.reestablish(id, Token::from_bytes(key(n(3)))) {
                        Ok(r) => {
                            monitors.entry(id).or_default().push(r.monitor);
                            effect(r.effect, &mut watchers);
                            fetched(Some(Fetched {
                                state: r.state,
                                options: r.options,
                            }))
                        }
                        Err(e) => result::<()>(Err(e)),
                    }
                }
                "down" => {
                    let list = &monitors[&id(n(1), n(2))];
                    let m = list[list.len() - n(3) as usize];
                    if let Some(e) = cache.down(m, watchers.contains(&channel)).unwrap() {
                        effect(e, &mut watchers);
                    }
                    json!({"result":"ok"})
                }
                "delete" | "depth" => {
                    effect(cache.delete_channel(channel).unwrap(), &mut watchers);
                    json!({"result":"ok"})
                }
                _ => panic!("{op}"),
            };
            let statuses: [J; 2] = [10, 20].map(|c| {
                let status = cache.status(key(c)).unwrap();
                let nums = |keys: Vec<AccountPublicKey>| {
                    keys.iter()
                        .map(|k| u64::from_be_bytes(k.0[24..].try_into().unwrap()))
                        .collect::<Vec<_>>()
                };
                json!({"channel":c,"ram":nums(status.in_ram),"disk":nums(status.on_disk)})
            });
            let disk:Vec<_>=cache.store.records.iter().map(|(id,stored)|{
                let opens:Vec<_>=(1..=3).filter_map(|t|Token::from_bytes(key(t)).open(&stored.ciphertext,&stored.nonce).ok()
                    .map(|b|json!({"token":t,"plaintext":hex::encode(b.as_slice())}))).collect();
                json!({"channel":u64::from_be_bytes(id.channel[24..].try_into().unwrap()),"account":u64::from_be_bytes(id.account.0[24..].try_into().unwrap()),
                    "nonce_bytes":stored.nonce.len(),"ciphertext_bytes":stored.ciphertext.len(),"options":opts(&stored.options),"opens":opens})
            }).collect();
            assert_eq!(
                json!({"command":cmd,"response":response,"status":statuses,"disk":disk,"monitors":cache.monitor_count(),"watchers":watchers.len()}),
                *step,
                "variant {}, command {cmd:?}",
                trace["variant"]
            );
            count += 1;
        }
    }
    assert_eq!(count, 288);
}

#[test]
fn uncertain_persistence_preserves_state_until_retry_and_token_delivery() {
    let mut cache = Cache::new(Memory::default(), Default::default());
    let id = id(10, 1);
    let initial = state(1);
    let token = Token::from_bytes(key(1));
    let monitor = cache
        .insert(id, initial.clone(), options(1), token.clone())
        .unwrap();
    for fault in [1, 2] {
        cache.store.fail = fault;
        assert!(cache.down(monitor, false).is_err());
        assert!(Arc::ptr_eq(&initial, &cache.fetch(id).unwrap().state));
        assert_eq!(cache.monitor_count(), 1);
    }
    cache.store.fail = 0;
    cache.down(monitor, false).unwrap();
    assert!(cache.fetch(id).is_none());
    assert!(matches!(
        cache.reestablish(id, Token::from_bytes(key(2))),
        Err(Error::InvalidFsmId)
    ));
    for fault in [3, 4] {
        cache.store.fail = fault;
        assert!(cache.reestablish(id, token.clone()).is_err());
        assert!(cache.fetch(id).is_none());
        assert_eq!(cache.monitor_count(), 0);
        assert!(matches!(
            cache.insert(id, state(0), options(0), token.clone()),
            Err(Error::Exists)
        ));
    }
    assert!(cache.store.records.is_empty());
    assert!(cache.bytes() > 0);
    cache.store.fail = 0;
    let restored = cache.reestablish(id, token.clone()).unwrap();
    assert_eq!(
        restored.state.serialize(Default::default()).unwrap(),
        initial.serialize(Default::default()).unwrap()
    );
    // Restoration keeps the old token until explicit delivery/rotation.
    assert!(cache.authenticate(id, &token));
    cache.down(restored.monitor, false).unwrap();
    cache.reestablish(id, token.clone()).unwrap();
    let next = Token::from_bytes(key(3));
    cache.change_token(id, next.clone()).unwrap();
    assert!(!cache.authenticate(id, &token));
    assert!(cache.authenticate(id, &next));
    cache.store.fail = 5;
    assert!(cache.delete_channel(id.channel).is_err());
    assert!(cache.fetch(id).is_some());
    cache.store.fail = 0;
    cache.delete_channel(id.channel).unwrap();
    assert_eq!(cache.bytes(), 0);
}

#[test]
fn capacity_failures_are_atomic_and_records_reject_corruption() {
    let limits = Limits {
        entries: 1,
        monitors: 1,
        option_entries: 3,
        ..Default::default()
    };
    let mut cache = Cache::new(Memory::default(), limits);
    let id = id(10, 1);
    let token = Token::from_bytes(key(1));
    let initial = state(0);
    let m = cache
        .insert(id, initial.clone(), options(1), token.clone())
        .unwrap();
    assert!(matches!(
        cache.reestablish(id, token.clone()),
        Err(Error::Capacity)
    ));
    assert!(matches!(
        cache.update(id, state(1), options(2)),
        Err(Error::Capacity)
    ));
    assert!(Arc::ptr_eq(&initial, &cache.fetch(id).unwrap().state));
    cache.down(m, false).unwrap();
    let value = cache.store.records[&id].clone();
    let encoded = value.encode(limits).unwrap();
    assert_eq!(Persisted::decode(&encoded, limits).unwrap(), value);
    assert!(matches!(
        Persisted::decode(
            &encoded,
            Limits {
                option_entries: 0,
                ..limits
            }
        ),
        Err(RecordError::Capacity)
    ));
    for n in [0, 1, 2, encoded.len() - 1] {
        assert!(Persisted::decode(&encoded[..n], limits).is_err());
    }
    let tiny = Limits {
        option_bytes: 1,
        ..limits
    };
    assert!(Persisted::decode(&encoded, tiny).is_err());
    let tiny = Limits {
        state: transport::Limits {
            max_input_bytes: 1,
            ..limits.state
        },
        ..limits
    };
    assert!(Persisted::decode(&encoded, tiny).is_err());
}

#[test]
fn flush_preserves_live_and_uncertain_restore_entries_until_write_acknowledgement() {
    for deletion in [3, 4] {
        for write in [1, 2] {
            let mut cache = Cache::new(Memory::default(), Default::default());
            let token = Token::from_bytes(key(7));
            let first = id(10, 1);
            let second = id(10, 2);
            let initial = state(0);
            let monitor = cache
                .insert(first, initial.clone(), options(1), token.clone())
                .unwrap();
            cache.down(monitor, false).unwrap();
            cache.store.fail = deletion;
            assert!(cache.reestablish(first, token.clone()).is_err());
            assert!(cache.fetch(first).is_none());
            cache
                .insert(second, state(1), options(2), token.clone())
                .unwrap();
            let bytes = cache.bytes();
            cache.store.fail = write;
            assert!(cache.flush().is_err());
            assert_eq!(cache.bytes(), bytes);
            assert!(cache.fetch(second).is_some());
            cache.store.fail = 0;
            cache.flush().unwrap();
            assert_eq!(cache.bytes(), 0);
            assert_eq!(cache.monitor_count(), 0);
            assert!(cache.status(first.channel).unwrap().in_ram.is_empty());
            assert_eq!(cache.status(first.channel).unwrap().on_disk.len(), 2);
            assert_eq!(
                cache
                    .reestablish(first, token.clone())
                    .unwrap()
                    .state
                    .hash(),
                initial.hash()
            );
            assert_eq!(
                cache.reestablish(second, token).unwrap().state.hash(),
                state(1).hash()
            );
        }
    }
}
