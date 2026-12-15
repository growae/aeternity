use super::*;
use serde_json::{Value, json};
fn key(n: u64) -> [u8; 32] {
    let mut key = [0; 32];
    key[24..].copy_from_slice(&n.to_be_bytes());
    key
}
fn commands() -> Commands {
    let control = super::super::inbox::Control::default();
    Commands::new(control.sender.clone(), control.bytes.clone(), 1 << 20)
}
fn role(value: &Value) -> Role {
    match value.as_str().unwrap() {
        "initiator" => Role::Initiator,
        "responder" => Role::Responder,
        _ => panic!(),
    }
}
#[test]
fn private_initiator_keeps_both_owner_keys_without_publishing_or_counting_them() {
    let hub = Arc::new(Hub::default());
    let owner = hub.reserve(Role::Initiator, commands()).unwrap();
    let other = hub.reserve(Role::Initiator, commands()).unwrap();
    let responder = hub.reserve(Role::Responder, commands()).unwrap();
    let channel = key(2);
    let account = key(3);
    let names = keys(channel, Role::Initiator, account);
    owner
        .bind(channel, account, Visibility::ReconnectOnly)
        .unwrap();
    assert_eq!(hub.active().unwrap(), 0);
    assert_eq!(owner.register(key(4), account), Err(Error::Binding));
    assert_eq!(
        responder.bind(channel, key(5), Visibility::ReconnectOnly),
        Err(Error::Binding)
    );
    assert_eq!(other.register(channel, key(6)), Err(Error::Duplicate));
    assert_eq!(responder.register(channel, account), Err(Error::Duplicate));
    responder.register(channel, key(5)).unwrap();
    assert_eq!(hub.active().unwrap(), 1);
    for name in names {
        assert!(hub.find(name).unwrap().is_none());
        assert_eq!(hub.owner(name).unwrap().unwrap().id, owner.id());
    }
    drop(owner);
    for name in names {
        assert!(hub.owner(name).unwrap().is_none());
    }
    other.register(channel, account).unwrap();
    for name in names {
        assert_eq!(hub.find(name).unwrap().unwrap().id, other.id());
    }
    assert_eq!(hub.active().unwrap(), 2);
}
#[test]
fn original_active_counter_excludes_pending_owners_counts_aliases_once_and_retires_on_drop() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_channel_count.json"
    ))
    .unwrap();
    let native = &fixture["counter"];
    let hub = Arc::new(Hub::default());
    let pending = hub.reserve(Role::Responder, commands()).unwrap();
    let anonymous = hub.reserve(Role::Initiator, commands()).unwrap();
    assert_eq!(native["missing"]["count"], hub.active().unwrap());
    assert_eq!(native["empty"]["count"], hub.active().unwrap());
    let mut owners = BTreeMap::<String, Registration>::new();
    for row in native["rows"].as_array().unwrap() {
        let name = row["owner"].as_str().unwrap();
        let result = if row["operation"] == "stop" {
            owners.remove(name);
            "ok"
        } else {
            let registration = owners
                .entry(name.into())
                .or_insert_with(|| hub.reserve(role(&row["role"]), commands()).unwrap());
            match registration.register(
                key(row["channel"].as_u64().unwrap()),
                key(row["account"].as_u64().unwrap()),
            ) {
                Ok(()) => "ok",
                Err(Error::Duplicate) => {
                    owners.remove(name);
                    "badarg"
                }
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(result, row["result"], "{row}");
        assert_eq!(
            hub.active().unwrap(),
            row["count"].as_u64().unwrap() as usize,
            "{row}"
        );
        assert_eq!(row["body"], json!({"count":hub.active().unwrap()}));
        assert_eq!(row["queue"], "http_read");
    }
    drop((pending, anonymous));
    assert_eq!(hub.active().unwrap(), 0);
    hub.close();
    assert_eq!(hub.active(), Err(Error::Closed));
}
#[test]
fn original_gproc_aliases_role_account_collisions_and_process_cleanup_match() {
    let hub = Arc::new(Hub::default());
    let mut owners = BTreeMap::<String, Registration>::new();
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_registry.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 13);
    for row in rows {
        let name = row["owner"].as_str().unwrap();
        let result = if row["operation"] == "stop" {
            owners.remove(name);
            "ok"
        } else {
            let registration = owners
                .entry(name.into())
                .or_insert_with(|| hub.reserve(role(&row["role"]), commands()).unwrap());
            match registration.register(
                key(row["channel"].as_u64().unwrap()),
                key(row["account"].as_u64().unwrap()),
            ) {
                Ok(()) => "ok",
                Err(Error::Duplicate) => {
                    owners.remove(name);
                    "badarg"
                }
                e => panic!("{e:?}"),
            }
        };
        assert_eq!(result, row["result"], "{row}");
        let label = |found: Option<Found>| -> Value {
            found.map_or(Value::Null, |found| {
                json!(owners.iter().find(|(_, r)| r.id == found.id).unwrap().0)
            })
        };
        for expected in row["roles"].as_array().unwrap() {
            let found = hub
                .find(Key::Role(
                    key(expected["channel"].as_u64().unwrap()),
                    role(&expected["role"]) == Role::Initiator,
                ))
                .unwrap();
            let account = found.as_ref().map_or(Value::Null, |f| {
                json!(u64::from_be_bytes(f.account[24..].try_into().unwrap()))
            });
            assert_eq!(account, expected["account"]);
            assert_eq!(label(found), expected["owner"]);
        }
        for expected in row["accounts"].as_array().unwrap() {
            let found = hub
                .find(Key::Account(
                    key(expected["channel"].as_u64().unwrap()),
                    key(expected["account"].as_u64().unwrap()),
                ))
                .unwrap();
            assert_eq!(label(found), expected["owner"]);
        }
    }
    assert!(hub.0.lock().unwrap().names.is_empty());
}
#[test]
fn registry_capacity_and_closed_generation_preserve_live_aliases_and_retire_exact_owners() {
    let hub = Arc::new(Hub::default());
    let mut owners: Vec<_> = (0..OWNERS)
        .map(|_| hub.reserve(Role::Initiator, commands()).unwrap())
        .collect();
    assert!(matches!(
        hub.reserve(Role::Responder, commands()),
        Err(Error::Capacity)
    ));
    owners[0].register(key(9), key(1)).unwrap();
    owners[0].register(key(10), key(1)).unwrap();
    assert_eq!(owners[0].register(key(11), key(1)), Err(Error::Capacity));
    assert_eq!(owners[0].register(key(11), key(2)), Err(Error::Binding));
    let old = owners.remove(0);
    let id = old.id;
    drop(old);
    let replacement = hub.reserve(Role::Initiator, commands()).unwrap();
    assert_ne!(replacement.id, id);
    replacement.register(key(9), key(1)).unwrap();
    assert!(hub.find(Key::Role(key(10), true)).unwrap().is_none());
    assert_eq!(
        hub.find(Key::Role(key(9), true)).unwrap().unwrap().id,
        replacement.id
    );
    hub.close();
    assert_eq!(replacement.register(key(10), key(1)), Err(Error::Closed));
    assert!(matches!(
        hub.find(Key::Role(key(9), true)),
        Err(Error::Closed)
    ));
    assert!(matches!(
        hub.reserve(Role::Initiator, commands()),
        Err(Error::Closed)
    ));
    drop((owners, replacement));
    assert!(hub.0.lock().unwrap().names.is_empty());
}
