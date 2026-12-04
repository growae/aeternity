use super::*;
use ae_codec::headers::{Header, HeaderMode};
use ae_types::Hash256;
use serde_json::{Value as J, json};

pub(crate) fn fixture() -> J {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_rosetta_block_effects.json"
    ))
    .unwrap()
}
pub(crate) fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
pub(crate) fn header(v: &J) -> KeyHeader {
    let Header::Key(k) = Header::decode(&bytes(v), HeaderMode::ProofOfWork).unwrap() else {
        panic!("key");
    };
    k
}
pub(crate) fn amount(v: &J) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
pub(crate) fn profile(p: u32) -> NetworkProfile {
    let mut activations = vec![ae_protocol::Activation {
        protocol: Protocol::Roma,
        height: 0,
    }];
    if p > 1 {
        activations.push(ae_protocol::Activation {
            protocol: Protocol::try_from(p).unwrap(),
            height: 1,
        });
    }
    NetworkProfile::custom(b"ae_rosetta_reference".to_vec(), activations).unwrap()
}
pub(crate) fn trees(r: &J) -> Trees {
    use ae_trie::{MemoryStore, Nibbles, NodeWriter, Trie};
    let mut store = MemoryStore::default();
    let mut roots = std::collections::BTreeMap::new();
    for name in [
        "accounts",
        "calls",
        "channels",
        "contracts",
        "names",
        "name_cache",
        "oracles",
        "oracle_cache",
    ] {
        let mut tree = Trie::new(MemoryStore::default());
        for row in r["state"][name].as_array().unwrap() {
            tree.put(
                &Nibbles::from_bytes(&bytes(&row[0])),
                ae_trie::Value::Bytes(bytes(&row[1])),
            )
            .unwrap();
        }
        roots.insert(name, tree.root_hash());
        for (key, value) in tree.store().nodes() {
            store.put_node(*key, value.clone()).unwrap();
        }
    }
    let trees = Trees::from_roots_lazy(
        &ae_state::StateRoots {
            accounts: roots["accounts"],
            calls: roots["calls"],
            channels: roots["channels"],
            contracts: roots["contracts"],
            names: roots["names"],
            oracles: roots["oracles"],
        },
        roots["name_cache"],
        roots["oracle_cache"],
        store,
    );
    assert_eq!(
        trees.roots().hash().0.as_slice(),
        bytes(&r["state"]["root"])
    );
    trees
}
pub(crate) fn history(r: &J) -> rewards::History {
    r["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| {
            (
                Hash256(bytes(&h["hash"]).try_into().unwrap()),
                rewards::Record {
                    header: header(&h["header"]),
                    fees: Some(amount(&h["fees"])),
                    reported_fraud: h["fraud"].as_bool(),
                },
            )
        })
        .collect()
}
pub(crate) fn events(es: &[BlockEvent]) -> J {
    J::Array(es.iter().map(|e|match e {
        BlockEvent::Reward {account,amount}=>json!({"kind":"reward","account":hex::encode_upper(account.0),"amount":number(amount)}),
        BlockEvent::Fork {account,amount}=>json!({"kind":"fork","account":hex::encode_upper(account.0),"amount":number(amount)}),
        BlockEvent::Balance(Event::OracleRefund {account,amount})=>json!({"kind":"balance","account":hex::encode_upper(account.0),"amount":number(amount),"info":"Oracle.refund"}),
        BlockEvent::Balance(Event::NameFeeLocked {amount})=>json!({"kind":"balance","account":hex::encode_upper([0;32]),"amount":number(amount),"info":"Chain.lock"}),
        _=>panic!("unexpected expiry event"),
    }).collect())
}
fn number(n: &Unsigned) -> String {
    num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, n.as_bytes()).to_string()
}
#[test]
fn original_reward_reconstruction_and_expiry_order_match_all_historical_protocols() {
    let f = fixture();
    assert_eq!(f["rows"].as_array().unwrap().len(), 203);
    for row in f["rows"].as_array().unwrap() {
        let protocol = row["protocol"].as_u64().unwrap() as u32;
        let net = profile(protocol);
        let policy = rewards::Policy::for_network(&net, None);
        let history = history(row);
        let schedule = rewards::Schedule {
            history: &history,
            delay: row["delay"].as_u64().unwrap(),
            policy: &policy,
            max_history: 1024,
            genesis_hash: Hash256(bytes(&row["genesis"]).try_into().unwrap()),
        };
        let es = if row["hyperchain"] == true
            || row["closed"] == false
            || row["height"].as_u64().unwrap() < schedule.delay
        {
            vec![]
        } else {
            reward_events(&header(&row["next"]), &schedule, Default::default()).unwrap()
        };
        assert_eq!(row["reward"]["kind"], "ok", "{row}");
        assert_eq!(
            events(&es),
            row["reward"]["events"],
            "reward protocol {protocol} height {}",
            row["height"]
        );
        let trees = trees(row);
        let before = crate::repository::Roots::of(&trees);
        let es = if row["closed"] == true {
            expiry_events(
                &trees,
                row["height"].as_u64().unwrap() + 1,
                Protocol::try_from(protocol).unwrap(),
                Default::default(),
            )
            .unwrap()
        } else {
            vec![]
        };
        assert_eq!(row["expiry"]["kind"], "ok", "{row}");
        assert_eq!(
            events(&es),
            row["expiry"]["events"],
            "expiry protocol {protocol}"
        );
        assert_eq!(crate::repository::Roots::of(&trees), before);
    }
}
#[test]
fn original_public_and_custom_fork_allocations_keep_boundaries_zeroes_duplicates_and_order() {
    let f = fixture();
    assert_eq!(f["forks"].as_array().unwrap().len(), 42);
    for row in f["forks"].as_array().unwrap() {
        let net = match row["network"].as_str().unwrap() {
            "ae_mainnet" => NetworkProfile::mainnet(),
            "ae_uat" => NetworkProfile::uat(),
            _ => NetworkProfile::custom(
                b"ae_custom".to_vec(),
                (1..=8)
                    .map(|p| ae_protocol::Activation {
                        protocol: Protocol::try_from(p).unwrap(),
                        height: (p - 1).into(),
                    })
                    .collect(),
            )
            .unwrap(),
        };
        let mut custom = forks::CustomForks::new();
        if row["custom"] == true {
            let key = |n| {
                let mut key = [0; 32];
                key[31] = n;
                AccountPublicKey(key)
            };
            // The controlled original settings return the same accounts for
            // any custom protocol; extra allocations must not be appended.
            for p in 1..=8 {
                custom.insert(
                    Protocol::try_from(p).unwrap(),
                    forks::Allocations {
                        accounts: vec![(key(2), 9.into()), (key(1), 0.into()), (key(2), 17.into())],
                        extra: vec![(key(3), 99.into())],
                    },
                );
            }
        }
        let height = row["height"].as_u64().unwrap();
        for (h, k) in [
            (Some(height), "events"),
            (height.checked_sub(1), "before"),
            (height.checked_add(1), "after_height"),
        ] {
            // Height -1 is captured natively but is not a Rust chain height.
            let Some(h) = h else {
                continue;
            };
            let actual = fork_events(&net, &custom, h, Default::default()).unwrap();
            assert_eq!(row[k]["kind"], "ok");
            assert_eq!(
                events(&actual),
                row[k]["events"],
                "{} protocol {} {k}",
                row["network"],
                row["protocol"]
            );
        }
    }
}
