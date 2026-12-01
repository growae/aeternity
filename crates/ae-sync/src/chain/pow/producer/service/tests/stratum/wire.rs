use super::*;
use crate::{gossip, network, peer, test_support::within};
use ae_chain::block::Light;
use ae_p2p::{
    message::{Kind, Message, Value},
    noise, ping, runtime as net,
};
use chain::sync::{self, blocks};
use std::collections::BTreeMap;
use tokio::{net::TcpStream, task::JoinHandle};
#[path = "wire/lifecycle.rs"]
mod lifecycle;

async fn eventually(mut ready: impl FnMut() -> bool) {
    within(async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}

struct Wire {
    handle: sync::Handle,
    _forwarded: sync::Events,
    remote: net::Client,
    events: net::Events,
    driver: JoinHandle<net::Exit>,
    finish: JoinHandle<sync::Status>,
    block_bytes: usize,
}
impl Wire {
    async fn new(node: &Node) -> Self {
        let identity = Arc::new(noise::Identity::from_secret([3; 32]));
        let mut config = network::Config {
            listen: Some("127.0.0.1:0".parse().unwrap()),
            ..Default::default()
        };
        config.startup.include_default_peers = false;
        config.registry.policy.maximum_outbound = 0.into();
        config.registry.policy.maximum_probes = 0.into();
        let pool_client = node.pool.as_ref().unwrap().client();
        let (mut network, scheduled, pool, service) = network::create(
            node.db.clone(),
            pool_client.clone(),
            identity.clone(),
            node.network.clone(),
            config,
        )
        .await
        .unwrap();
        let network_task = tokio::spawn(service.run());
        let (gossip, incoming, service) = gossip::create(
            node.db.clone(),
            pool_client,
            network.peers(),
            pool,
            node.network.clone(),
            ae_protocol::ConsensusType::Pow,
            Default::default(),
        )
        .unwrap();
        let gossip_task = tokio::spawn(service.run());
        let (application, incoming, service) = peer::create(
            node.db.clone(),
            network.clone(),
            scheduled,
            incoming,
            Default::default(),
        )
        .unwrap();
        let application_task = tokio::spawn(service.run());
        let settings = sync::Config {
            block_bytes: 768 << 20,
            read_bytes: 256 << 20,
            ..Default::default()
        };
        let block_bytes = settings.block_bytes;
        let (handle, forwarded, service) = sync::create(
            node.importer.borrowed(),
            network.clone(),
            application.clone(),
            incoming,
            settings,
        )
        .unwrap();
        let task = tokio::spawn(service.run());
        within(async {
            while !network.status().ready {
                network.changed().await.unwrap();
            }
        })
        .await;
        let binding = node.db.view().unwrap().identity().clone();
        let socket = TcpStream::connect(network.status().listening.unwrap())
            .await
            .unwrap();
        let (remote, events, driver) = net::establish(
            socket,
            &noise::Identity::from_secret([7; 32]),
            &noise::Network::new(1, binding.genesis, &binding.network).unwrap(),
            noise::Role::Initiator(identity.public_key()),
            Default::default(),
        )
        .await
        .unwrap();
        let driver = tokio::spawn(driver.run());
        let finish = tokio::spawn(async move {
            let status = within(task).await.unwrap();
            application.shutdown();
            assert!(within(application_task).await.unwrap().joined);
            gossip.shutdown();
            network.shutdown();
            assert!(!within(gossip_task).await.unwrap().running);
            assert!(within(network_task).await.unwrap().status.joined);
            status
        });
        Self {
            handle,
            _forwarded: forwarded,
            remote,
            events,
            driver,
            finish,
            block_bytes,
        }
    }
    async fn wait(&mut self, predicate: impl Fn(&sync::Status) -> bool) -> sync::Status {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let status = self.handle.status();
                assert!(status.running, "{status:?}");
                if predicate(&status) {
                    return status;
                }
                self.handle.changed().await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("wire status wait expired: {:?}", self.handle.status()))
    }
    async fn incoming(&mut self, kind: Kind) -> net::Received {
        within(async {
            loop {
                if let net::Event::Message(received) = self.events.recv().await.unwrap()
                    && received.message().kind() == kind
                {
                    return received;
                }
            }
        })
        .await
    }
    async fn send(&self, message: &Message) {
        within(self.remote.send(message).unwrap()).await.unwrap();
    }
    async fn block(&mut self, block: &Block, light: bool) {
        self.send(&announcement(block, light)).await;
        if light {
            let request = self.incoming(Kind::GetBlockTransactions).await;
            let Block::Micro(micro) = block else { panic!() };
            assert_eq!(
                request.message().fields()["hash"],
                Value::Binary(block.hash().unwrap().0.to_vec())
            );
            assert_eq!(
                request.message().fields()["tx_hashes"],
                Value::List(
                    micro
                        .transactions
                        .iter()
                        .map(|tx| Value::Binary(tx.hash().0.to_vec()))
                        .collect()
                )
            );
            self.send(&transactions(block)).await;
        }
    }
    async fn ping(&self, node: &Node, temporary: bool) {
        let local = peer::snapshot::local(&node.db.view().unwrap(), temporary).unwrap();
        let message = ping::encode(
            &local,
            vec![],
            &[],
            ping::Encoding {
                version: 1,
                minimum_version: 1,
                port: 4007,
                share: 0.into(),
                limits: Default::default(),
            },
        )
        .unwrap();
        assert!(matches!(
            within(self.remote.request(&message, None).unwrap())
                .await
                .unwrap(),
            net::Reply::Response(_)
        ));
    }
    async fn stop(self, node: &Node, capacity: (usize, usize)) -> sync::Status {
        self.handle.shutdown();
        let status = within(self.finish).await.unwrap();
        assert!(status.joined && !status.running);
        assert_eq!(status.blocks.active, 0);
        assert_eq!(status.blocks.available_bytes, self.block_bytes);
        let c = &status.blocks.counts;
        assert_eq!(c.received, c.started + c.refused);
        assert_eq!(c.started, c.accepted + c.ignored + c.failed + c.cancelled);
        within(self.driver).await.unwrap();
        until(|| node.importer.available() == capacity);
        status
    }
}
fn message(kind: Kind, fields: BTreeMap<String, Value>) -> Message {
    Message::new(kind, 1, fields, Default::default()).unwrap()
}
fn announcement(block: &Block, light: bool) -> Message {
    match block {
        Block::Key(_) => message(
            Kind::KeyBlock,
            BTreeMap::from([("key_block".into(), Value::Binary(block.encode().unwrap()))]),
        ),
        Block::Micro(micro) => message(
            Kind::MicroBlock,
            BTreeMap::from([
                (
                    "micro_block".into(),
                    Value::Binary(if light {
                        Light::from_micro(micro).encode().unwrap()
                    } else {
                        block.encode().unwrap()
                    }),
                ),
                ("light".into(), Value::Boolean(light)),
            ]),
        ),
    }
}
fn transactions(block: &Block) -> Message {
    let Block::Micro(micro) = block else { panic!() };
    Message::response_ok(
        &message(
            Kind::BlockTransactions,
            BTreeMap::from([
                (
                    "hash".into(),
                    Value::Binary(block.hash().unwrap().0.to_vec()),
                ),
                (
                    "txs".into(),
                    Value::List(
                        micro
                            .transactions
                            .iter()
                            .map(|tx| Value::Binary(tx.encode()))
                            .collect(),
                    ),
                ),
            ]),
        ),
        Default::default(),
    )
    .unwrap()
}
fn external_micro(node: &Node, nonce: u64) -> Block {
    let parent = node.db.view().unwrap().status().tip.unwrap();
    let mut prepared = ae_storage::pow::prepare_micro(
        &node._snapshots,
        &configuration(&node.db, &node.network, node.cycle).preparation,
        pow::Input {
            parent,
            now: generator::Clock::unix_millis(&generator::SystemClock),
            limits: Default::default(),
        },
    )
    .unwrap();
    // Execute a funded transaction absent from the local pool. A light
    // announcement must fetch it over the actual encrypted connection.
    let mut spend = Spend::new(node.payer.public_key(), Id::new(IdTag::Account, [22; 32])).unwrap();
    spend.set_nonce(nonce.into());
    spend.set_amount(23u64.into());
    spend.set_fee(100_000_000_000_000u64.into());
    let mut payload = node.network.signing_prefix(false);
    payload.extend_from_slice(&spend.encode());
    let tx = SignedTransaction::new(
        Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
        vec![node.payer.sign(&payload)],
    );
    let applied = prepared
        .value
        .candidate
        .update::<(), _, _>(std::slice::from_ref(&tx), &prepared.value.reader)
        .unwrap();
    assert_eq!(applied.accepted, [0]);
    let mut block = prepared.value.candidate.block().clone();
    block.header = node
        .keys()
        .sign_micro_for(node.keys().info().keys.signing, block.header)
        .unwrap()
        .blocking_wait()
        .unwrap()
        .header;
    assert!(
        node.db
            .pool_view()
            .unwrap()
            .transaction(tx.hash())
            .unwrap()
            .is_none()
    );
    Block::Micro(block)
}
fn pause_signer(node: &Node, phase: &str) -> ReleaseSigner {
    if phase == "sign" {
        let (entered, release) = keys::pause(&node.keys());
        let guard = ReleaseSigner(Some(release));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        guard
    } else {
        ReleaseSigner(None)
    }
}
async fn fixture(key: bool) -> (Node, Block) {
    fixture_with_config(key, Default::default()).await
}
async fn fixture_with_config(key: bool, config: chain::Config) -> (Node, Block) {
    tokio::task::spawn_blocking(move || {
        let node = Node::with_cuckoo_config(true, config);
        let block = if key {
            Block::Key(work(&node).header().clone())
        } else {
            external_micro(&node, 1)
        };
        (node, block)
    })
    .await
    .unwrap()
}
async fn arrival_cases(kind: &str, light: bool, synced: bool) {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/erlang_external_intake_order.json"
    ))
    .unwrap();
    let rows: Vec<_> = native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["block"] == kind && row["api"] == if synced { "sync" } else { "post" })
        .collect();
    assert_eq!(rows.len(), 16);
    for row in rows {
        let strict = row["strict"].as_bool().unwrap();
        let phase = row["gate"].as_str().unwrap();
        let external_first = row["action"][0] == "external";
        let stop = row["action"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "stop");
        assert_eq!(row["early_reply"], false);
        assert_eq!(row["validation_before_release"], true);
        let (mut node, block) = fixture(kind == "external_key").await;
        let hash = block.hash().unwrap();
        let (gate, inserted) = commit_gate(&mut node);
        let _open = OpenPreparation(gate.clone());
        if phase == "sign" {
            gate.open();
        }
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, strict, &ticks);
        let client = worker.client();
        let capacity = node.importer.available();
        let mut wire = if synced {
            None
        } else {
            Some(Wire::new(&node).await)
        };
        // Cover admitted peers as well as traffic before their first ping.
        if let Some(wire) = &wire
            && strict
        {
            wire.ping(&node, true).await;
        }
        let mut release = pause_signer(&node, phase);
        node.push(1);
        until(|| {
            client.status().signatures == 1
                && client.status().pending
                && (phase == "sign" || inserted.load(Ordering::SeqCst) == 1)
        });
        let command = if stop {
            control::Command::Stop
        } else {
            control::Command::Start(control::Options {
                strictly_follow_top: Some(!strict),
            })
        };
        let mut control = (!external_first).then(|| client.control(command).unwrap());
        let before = client.status().request_revision;
        let mut ticket = if let Some(wire) = &mut wire {
            wire.block(&block, light).await;
            None
        } else {
            Some(
                node.importer
                    .import_synced_block(block.encode().unwrap(), WALL)
                    .unwrap(),
            )
        };
        eventually(|| client.status().request_revision > before).await;
        if external_first {
            control = Some(client.control(command).unwrap());
        }
        let control = control.unwrap();
        ticks_after(&client, &ticks);
        assert_eq!(node.db.view().unwrap().status().revision, 2);
        assert!(control.try_result().unwrap().is_none());
        assert_eq!(node.importer.available().0 + 1, capacity.0);
        if let Some(wire) = &wire {
            let status = wire.handle.status().blocks;
            assert_eq!(status.active, 1);
            assert_eq!(status.counts.accepted, 0);
            assert!(status.available_bytes < wire.block_bytes);
        }
        if let Some(ticket) = &mut ticket {
            assert!(ticket.try_result().is_none());
        }
        release.open();
        gate.open();
        let (own, earlier) = micro(&client);
        let report = if let Some(wire) = &mut wire {
            let status = wire.wait(|s| s.blocks.counts.accepted == 1).await;
            let Ok(blocks::Outcome::Accepted(report)) = status.blocks.last.unwrap().result else {
                panic!()
            };
            report
        } else {
            within(ticket.unwrap().wait()).await.unwrap()
        };
        let chain::Outcome::Committed { revision } = report.accepted[0].outcome else {
            panic!("{report:?}")
        };
        assert_eq!(report.accepted[0].hash, hash);
        assert!(earlier < revision);
        until(|| control.try_result().unwrap().is_some());
        let applied = control.try_result().unwrap().unwrap();
        let applied = applied.result.as_ref().unwrap();
        assert!(applied.observed_revision >= earlier);
        assert_eq!(
            applied.observed_revision >= revision,
            external_first,
            "{row}"
        );
        let view = node.db.view().unwrap();
        assert_eq!(view.require_block(hash).unwrap(), block);
        assert_eq!(
            view.require_record(hash).unwrap().roots.state.hash().0,
            block.header().common().state_hash
        );
        assert_eq!(
            view.status().tip,
            Some(if kind == "external_key" { hash } else { own })
        );
        drop(view);
        if let Some(wire) = wire {
            wire.stop(&node, capacity).await;
        }
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}

#[tokio::test]
async fn encrypted_key_gossip_keeps_native_arrival_order_behind_real_micro_work() {
    arrival_cases("external_key", false, false).await;
}
#[tokio::test]
async fn encrypted_micro_gossip_keeps_native_arrival_order_behind_real_micro_work() {
    arrival_cases("external_micro", false, false).await;
}
#[tokio::test]
async fn reconstructed_light_gossip_keeps_native_arrival_order_and_original_leases() {
    arrival_cases("external_micro", true, false).await;
}
#[tokio::test]
async fn fresh_synced_micro_keeps_all_captured_control_and_production_orders() {
    arrival_cases("external_micro", false, true).await;
}
