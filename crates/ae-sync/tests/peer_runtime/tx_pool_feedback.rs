use super::*;
use ae_p2p::pool as wire;
use ae_storage::pool::worker;
use ae_sync::runtime::{connection as owner, workers};
use connection_owner::{closed, ready, remote, settings};
use worker_owner::{inputs, worker_config};
async fn wire_request(events: &mut net::Events) -> wire::Request {
    within(async {
        loop {
            let net::Event::Message(value) = events.recv().await.unwrap() else {
                continue;
            };
            if let Ok(request) = wire::Request::from_message(value.message()) {
                return request;
            }
        }
    })
    .await
}
async fn answer(peer: &net::Client, reply: wire::Reply) {
    assert!(matches!(
        within(
            peer.send(&reply.into_response(Default::default()).unwrap())
                .unwrap()
        )
        .await,
        Ok(net::Reply::Sent)
    ));
}
#[tokio::test]
async fn managed_received_paths_share_parent_feedback_through_child_replacements() {
    // Two sequential ordinary contexts, one signed transaction in each.
    for fetched in [false, true] {
        let mut node = Node::new();
        node.stop_worker();
        let (cache, controller) = worker::GossipCache::managed(200, 100_000).unwrap();
        let mut config = worker_config();
        let mut feedback = ae_sync::tx_pool_feedback::Config::default();
        feedback.policy.counter = Some(1.into());
        config.tx_pool_push = Some(feedback);
        let (mut workers, service) =
            workers::create(node.db.clone(), NetworkProfile::mainnet(), config, cache).unwrap();
        let worker_task = tokio::spawn(service.run());
        within(async {
            while !workers.status().ready {
                assert!(workers.status().running);
                workers.changed().await.unwrap();
            }
        })
        .await;
        let bindings = workers.bindings();
        let queue = bindings.tx_pool_push.clone().unwrap();
        let held = within(queue.ask()).await.unwrap();
        let (mut handle, service) = owner::create_with_owned_cache(
            inputs(&node, &bindings),
            settings(),
            || Ok(Default::default()),
            bindings.clone(),
            controller,
        )
        .unwrap();
        let task = tokio::spawn(service.run());
        let first = ready(&mut handle, 1).await;
        let (peer, mut events, driver) = remote(&node, &first).await;
        assert_eq!(
            body(&response(&peer, &ping(&node, 1, false)).await).kind(),
            Kind::Ping
        );
        let tx = common::transaction();
        let tx_message = message(
            Kind::Transactions,
            1,
            &[("txs", Value::List(vec![Value::Binary(tx.encode())]))],
        );
        if fetched {
            let peers = within(first.network.peers().peers().unwrap().wait())
                .await
                .unwrap();
            assert_eq!(peers.len(), 1);
            // The successful same-tip ping already starts the native pool
            // session. Observe its real Init before checking duplicate-start
            // refusal, and leave Init unanswered until that check completes.
            assert!(matches!(
                wire_request(&mut events).await,
                wire::Request::Init
            ));
            assert_eq!(
                within(first.network.synchronize(peers[0].clone()).unwrap().wait())
                    .await
                    .unwrap(),
                ae_p2p::registry::Outcome::Bool(false)
            );
            answer(&peer, wire::Reply::Init).await;
            let tree = ae_mempool::sync::Snapshot::build([tx.hash()], Default::default()).unwrap();
            let mut delivered = false;
            for _ in 1..12 {
                match wire_request(&mut events).await {
                    wire::Request::Init => answer(&peer, wire::Reply::Init).await,
                    wire::Request::Unfold(values) => {
                        answer(
                            &peer,
                            wire::Reply::Unfold(
                                tree.respond_wire(&values, Default::default()).unwrap(),
                            ),
                        )
                        .await
                    }
                    wire::Request::Get(hashes) => {
                        assert_eq!(hashes, vec![tx.hash().0.to_vec()]);
                        answer(&peer, wire::Reply::Transactions(vec![tx.encode()])).await;
                        delivered = true;
                        break;
                    }
                    other => panic!("unexpected ordinary fetch {other:?}"),
                }
            }
            assert!(delivered);
        } else {
            assert!(matches!(
                within(peer.send(&tx_message).unwrap()).await,
                Ok(net::Reply::Sent)
            ));
        }
        within(async {
            while queue.status().waiting != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(queue.status().active, 1);
        assert!(node.db.pool_view().unwrap().members(2).unwrap().is_empty());
        drop(held);
        within(async {
            while node.db.pool_view().unwrap().members(2).unwrap().len() != 1
                || queue.status().active != 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
        if fetched {
            let wire::Request::Finish(done) = wire_request(&mut events).await else {
                panic!("finish after ordinary fetch")
            };
            answer(&peer, wire::Reply::Finished(done)).await;
        }
        let lease = within(queue.ask()).await.unwrap();
        // A second gossip copy is a genuine cache hit, even with the gate held.
        let decoded = first.gossip.status().counts.decoded;
        assert!(matches!(
            within(peer.send(&tx_message).unwrap()).await,
            Ok(net::Reply::Sent)
        ));
        within(async {
            while first.gossip.status().counts.decoded <= decoded
                || first.gossip.status().operations != 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(queue.status().waiting, 0);
        assert_eq!(
            node.db.pool_view().unwrap().members(2).unwrap(),
            vec![tx.hash()]
        );
        let old = bindings.admission.current().unwrap().client;
        let generation = workers.status().admission_generation;
        assert_eq!(
            within(
                workers
                    .restart(workers::Child::Admission, generation)
                    .unwrap()
                    .wait()
            )
            .await
            .unwrap(),
            generation + 1
        );
        assert!(!old.info().running);
        assert_eq!(workers.bindings().tx_pool_push.unwrap().status().active, 1);
        first.cache.as_ref().unwrap().shutdown();
        let second = ready(&mut handle, 2).await;
        closed(&first);
        within(driver).await.unwrap();
        assert_eq!(queue.status().active, 1);
        assert!(!queue.status().closed);
        assert!(second.cache.as_ref().unwrap().is_running());
        drop(lease);
        handle.shutdown();
        let status = within(task).await.unwrap();
        assert!(status.joined && status.error.is_none());
        assert!(
            !queue.status().closed,
            "connection shutdown cannot close root queue"
        );
        workers.shutdown();
        let status = within(worker_task).await.unwrap();
        assert!(status.joined && status.error.is_none());
        assert!(status.tx_pool_push.unwrap().sampler.unwrap().joined);
        assert!(queue.status().closed);
    }
}
