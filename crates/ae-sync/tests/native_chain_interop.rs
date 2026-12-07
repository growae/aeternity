//! Requires the isolated original-serving harness; never contacts a public peer.
mod common;
use ae_chain::{block::Block, repository::Roots};
use ae_p2p::{noise, runtime as net};
use ae_protocol::{ConsensusType, NetworkProfile};
use ae_storage::Database;
use ae_sync::{
    chain::{self, sync},
    gossip, network, peer,
};
use ae_types::{AccountPublicKey, Hash256, PeerPublicKey, Unsigned};
use common::{Node, within};
use serde_json::{Value, json};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

fn hash(v: &Value) -> Hash256 {
    Hash256(
        hex::decode(v.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn number(v: &Value) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
fn block(row: &Value) -> Block {
    let raw = hex::decode(row["block"].as_str().unwrap()).unwrap();
    let b = Block::decode(&raw, Default::default()).unwrap();
    assert_eq!(b.encode().unwrap(), raw);
    assert_eq!(b.hash().unwrap(), hash(&row["hash"]));
    b
}
fn verify(db: &Database, row: &Value) {
    let b = block(row);
    let id = b.hash().unwrap();
    let view = db.view().unwrap();
    assert_eq!(view.require_block(id).unwrap(), b);
    let record = view.require_record(id).unwrap();
    assert_eq!(record.fees, number(&row["fees"]));
    assert!(!record.fraud);
    assert_eq!(record.fork, view.identity().genesis);
    assert_eq!(hex::encode(record.roots.state.hash().0), row["state"]);
    assert_eq!(record.roots.state.hash().0, b.header().common().state_hash);
    assert_eq!(
        json!(
            record
                .roots
                .array()
                .map(|h| h.map_or_else(String::new, |h| hex::encode(h.0)))
        ),
        row["roots"]
    );
    let trees = view.trees(id, Default::default()).unwrap();
    assert_eq!(Roots::of(&trees), record.roots);
    for change in row["accounts"].as_array().unwrap() {
        let id = AccountPublicKey(
            hex::decode(change["key"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let previous = view
            .trees(
                Hash256(b.header().common().previous_hash),
                Default::default(),
            )
            .unwrap();
        let before = previous.accounts.lookup(id).unwrap().unwrap();
        assert_eq!(
            hex::encode(before.serialize().unwrap()),
            change["before"]["bytes"]
        );
        let account = trees.accounts.lookup(id).unwrap().unwrap();
        let expected = &change["after_state"];
        assert_eq!(hex::encode(account.serialize().unwrap()), expected["bytes"]);
        assert_eq!(account.balance(), &number(&expected["balance"]));
        assert_eq!(account.nonce(), &number(&expected["nonce"]));
    }
    if let Block::Micro(micro) = b {
        for tx in micro.transactions {
            assert_eq!(view.location(tx.hash()).unwrap(), Some(id));
        }
    }
}
fn journal(db: &Database, rows: &[Value]) {
    let view = db.view().unwrap();
    assert_eq!(view.status().revision, rows.len() as u64);
    assert_eq!(view.status().tip, Some(hash(&rows.last().unwrap()["hash"])));
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            view.event(i as u64 + 1).unwrap().unwrap().new_tip,
            hash(&row["hash"])
        );
    }
    assert!(view.event(rows.len() as u64 + 1).unwrap().is_none());
    view.verify_tip().unwrap();
}
fn signal(dir: &Path, name: &str, data: &str) {
    let temporary = dir.join(format!("{name}.tmp"));
    assert!(!temporary.exists() && !dir.join(name).exists());
    std::fs::write(&temporary, data).unwrap();
    std::fs::rename(temporary, dir.join(name)).unwrap();
}
async fn clients(network: &network::Handle) -> Vec<net::Client> {
    within(network.peers().peers().unwrap().wait())
        .await
        .unwrap()
}
async fn attached(network: &network::Handle, id: PeerPublicKey) -> net::Client {
    within(async {
        loop {
            let all = clients(network).await;
            assert!(all.len() <= 1);
            if let Some(client) = all.into_iter().find(|c| c.peer() == id) {
                return client;
            }
            assert!(network.status().failure.is_none());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
#[test]
#[ignore = "requires pinned original serving adapter with real enoise and bounded coordinator"]
fn original_serving_sync_imports_mainnet_prefix_and_resumes_after_normal_reconnect() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let control = PathBuf::from(std::env::var_os("AE_NATIVE_CHAIN_CONTROL").unwrap());
            assert!(control.is_dir());
            let fixture = include_bytes!("fixtures/erlang_native_chain_interop.json");
            assert_eq!(
                hex::encode(ae_crypto::blake2b_256(fixture).0),
                "fce6cca1de4ca9af967a7bea46ffdc273921751f5b3f0803fd7a23d999f1d497"
            );
            let data: Value = serde_json::from_slice(fixture).unwrap();
            let rows = data["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 4);
            assert_eq!(data["network"], "ae_mainnet");
            let node = Node::new();
            verify(&node.db, &rows[0]);
            journal(&node.db, &rows[..1]);
            let weak = Arc::downgrade(&node.db);
            let identity = node.db.view().unwrap().identity().clone();
            let local = Arc::new(noise::Identity::from_secret([2; 32]));
            let native = noise::Identity::from_secret([1; 32]).public_key();
            let mut config = network::Config {
                listen: Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
                ..Default::default()
            };
            config.startup.include_default_peers = false;
            config.registry.policy.maximum_outbound = 0.into();
            config.registry.policy.maximum_probes = 0.into();
            let (mut network, scheduled, pool, service) = network::create(
                node.db.clone(),
                node.client(),
                local.clone(),
                NetworkProfile::mainnet(),
                config,
            )
            .await
            .unwrap();
            let network_task = tokio::spawn(service.run());
            let (gossip, incoming, service) = gossip::create(
                node.db.clone(),
                node.client(),
                network.peers(),
                pool,
                NetworkProfile::mainnet(),
                ConsensusType::Pow,
                Default::default(),
            )
            .unwrap();
            let gossip_task = tokio::spawn(service.run());
            let (application, events, service) = peer::create(
                node.db.clone(),
                network.clone(),
                scheduled,
                incoming,
                peer::Config {
                    ping: ae_p2p::ping::Config {
                        // Keep this finite chain comparison independent of pool synchronization.
                        share: 0,
                        sync_start: i64::MAX,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
            let application_task = tokio::spawn(service.run());
            let importer = chain::Importer::new(
                node.db.clone(),
                common::ledger_fixtures::execution(&NetworkProfile::mainnet()),
                common::ledger_fixtures::rules(identity.genesis),
                Default::default(),
            )
            .unwrap();
            let (mut sync, mut events, service) = sync::create(
                importer,
                network.clone(),
                application.clone(),
                events,
                sync::Config {
                    headers: 1,
                    ..Default::default()
                },
            )
            .unwrap();
            let sync_task = tokio::spawn(service.run());
            let drain = tokio::spawn(async move { while events.recv().await.is_some() {} });
            within(async {
                while !network.status().ready {
                    assert!(network.status().failure.is_none());
                    network.changed().await.unwrap();
                }
            })
            .await;
            signal(
                &control,
                "rust-ready",
                &format!(
                    "{}\n{}\n",
                    network.status().listening.unwrap().port(),
                    hex::encode(local.public_key().0)
                ),
            );
            let first = attached(&network, native).await;
            within(async {
                loop {
                    let view = node.db.view().unwrap();
                    if view.status().tip == Some(hash(&rows[1]["hash"])) {
                        break;
                    }
                    assert_eq!(view.status().revision, 1, "{:?}", sync.status());
                    drop(view);
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
            journal(&node.db, &rows[..2]);
            verify(&node.db, &rows[1]);
            let prefix_event = node.db.view().unwrap().event(2).unwrap().unwrap();
            signal(
                &control,
                "prefix-committed",
                rows[1]["hash"].as_str().unwrap(),
            );
            within(async {
                loop {
                    let all = clients(&network).await;
                    if first.is_closed()
                        && all.is_empty()
                        && network.status().sockets == 0
                        && application.status().connections == 0
                        && sync.status().active.is_empty()
                    {
                        break;
                    }
                    assert!(network.status().failure.is_none());
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
            assert_eq!(sync.status().counts.finished, 0, "{:?}", sync.status());
            let retired = sync
                .status()
                .last
                .expect("closed first generation must settle its actual request");
            assert_eq!(retired.generation, *first.generation());
            assert!(
                matches!(
                    retired.result,
                    Err(sync::Error::Runtime(_) | sync::Error::Network(_) | sync::Error::Stale)
                ),
                "{retired:?}"
            );
            signal(&control, "retired-result", &format!("{retired:?}\n"));
            journal(&node.db, &rows[..2]);
            signal(
                &control,
                "connection-retired",
                rows[1]["hash"].as_str().unwrap(),
            );
            let second = attached(&network, native).await;
            assert_ne!(first.generation(), second.generation());
            within(async {
                loop {
                    let status = sync.status();
                    if status.counts.finished == 1 {
                        break;
                    }
                    assert!(status.running, "{status:?}");
                    sync.changed().await.unwrap();
                }
            })
            .await;
            let completion = sync.status().last.unwrap();
            assert_eq!(
                completion.result,
                Ok(sync::Finish::Exhausted {
                    target_selected: true
                })
            );
            journal(&node.db, rows);
            assert_eq!(
                node.db.view().unwrap().event(2).unwrap().unwrap(),
                prefix_event
            );
            for row in rows {
                verify(&node.db, row);
            }
            signal(&control, "rust-finished", rows[3]["hash"].as_str().unwrap());
            within(async {
                while !second.is_closed()
                    || !clients(&network).await.is_empty()
                    || network.status().sockets != 0
                {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
            sync.shutdown();
            let stopped = within(sync_task).await.unwrap();
            assert!(stopped.joined && !stopped.running);
            application.shutdown();
            assert!(within(application_task).await.unwrap().joined);
            gossip.shutdown();
            network.shutdown();
            assert!(!within(gossip_task).await.unwrap().running);
            let exit = within(network_task).await.unwrap();
            assert!(exit.status.joined);
            drop(exit);
            within(drain).await.unwrap();
            drop((sync, application, gossip, network, first, second, local));
            let path = node.persist();
            assert!(
                weak.upgrade().is_none(),
                "Database owner survived joined shutdown"
            );
            let reopened = Database::open(&path, identity).unwrap();
            journal(&reopened, rows);
            for row in rows {
                verify(&reopened, row);
            }
            drop(reopened);
            std::fs::remove_dir_all(path).unwrap();
            signal(&control, "rust-reopened", "ok\n");
        });
}
