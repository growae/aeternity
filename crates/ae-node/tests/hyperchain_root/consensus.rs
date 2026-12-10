use super::*;

#[tokio::test]
async fn consensus_exhaustion_stops_the_node_without_replacing_the_driver() {
    let native: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/erlang_root_supervision.json")).unwrap();
    assert_eq!(native["root"]["intensity"], 0);
    let mut cases = 0;
    for index in [0, 2, 4] {
        for last in 0..3 {
            let node = Node::new(index);
            let clock = Clock::new();
            let origin = clock.now.lock().unwrap().1;
            let mut input = inputs(&node, fixed(131), |_| {});
            // Retire three different consensus children before handing the
            // same live conductor to the node root. Its budget must survive.
            for attempt in 1..=3 {
                match attempt {
                    1 => input.conductor.request_key_restart(1).unwrap(),
                    2 => input.conductor.eoe().request_stop(),
                    3 => input.conductor.connector().request_stop(),
                    _ => unreachable!(),
                }
                let end = Instant::now() + Duration::from_secs(5);
                loop {
                    input.conductor.step(1000, origin).unwrap();
                    while input.conductor.take_output().is_some() {}
                    let status = input.conductor.status().consensus;
                    if status.attempts == attempt && !status.restarting {
                        break;
                    }
                    assert!(Instant::now() < end, "{:?}", input.conductor.status());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            let parent = input.conductor.parent();
            let connector = input.conductor.connector();
            let eoe = input.conductor.eoe();
            let keys = input.conductor.preset_key_binding();
            let pool = input.conductor.pool();
            let votes = input.conductor.votes();
            let importer = input.conductor.importer();
            let before = node.db.view().unwrap().status();
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let running = root::launch_supervised(
                input,
                config(),
                move |_| {
                    seen.fetch_add(1, Ordering::AcqRel);
                    Ok(clock.clone())
                },
                || Ok(Default::default()),
            )
            .unwrap_or_else(|e| panic!("{:?}", e.error));
            let mut handle = running.handle();
            ready(&mut handle).await;
            assert_eq!(handle.status().producer.unwrap().consensus.attempts, 3);
            let connections = handle.connections().unwrap().current().unwrap();
            match last {
                0 => parent.request_stop(),
                1 => connector.request_stop(),
                2 => eoe.request_stop(),
                _ => unreachable!(),
            }
            let exit = within(running.wait()).await.unwrap();
            clean(&exit);
            let failure =
                producer::supervision::Error::Service(conductor::Error::ConsensusRestartLimit);
            // The root retains the first observed failure. Closing admission
            // can reach an async dependency watcher before producer.poll().
            match &exit.status.failure {
                Some(root::Error::Production(error)) => assert_eq!(*error, failure),
                Some(root::Error::Workers(error)) => {
                    assert_eq!(
                        *error,
                        ae_sync::runtime::workers::Error::Dependency(
                            ae_sync::runtime::workers::Child::Admission
                        )
                    );
                    assert_eq!(
                        exit.status.workers.as_ref().unwrap().error.as_ref(),
                        Some(error)
                    );
                }
                Some(root::Error::Connections(error)) => {
                    assert_eq!(
                        *error,
                        ae_sync::runtime::connection::Error::Dependency(
                            ae_sync::runtime::connection::Child::Gossip
                        )
                    );
                    assert_eq!(
                        exit.status.connections.as_ref().unwrap().error.as_ref(),
                        Some(error)
                    );
                }
                other => panic!("unexpected root failure: {other:?}"),
            }
            let group = exit.production.as_ref().unwrap();
            assert!(
                group
                    .status
                    .failure
                    .as_ref()
                    .is_none_or(|error| *error == failure)
            );
            if matches!(exit.status.failure, Some(root::Error::Production(_))) {
                assert_eq!(group.status.failure, Some(failure));
            }
            assert_eq!(group.status.attempts, 0);
            assert_eq!(calls.load(Ordering::Acquire), 1);
            assert!(group.driver.as_ref().unwrap().exit.is_ok());
            let report = exit.producer.as_ref().unwrap().as_ref().unwrap();
            assert_eq!(
                report.status.failure,
                Some(conductor::Error::ConsensusRestartLimit)
            );
            assert_eq!(report.consensus.status.attempts, 4);
            assert!(report.owner.errors.is_empty());
            assert!(
                report
                    .owner
                    .keys
                    .is_some_and(|keys| keys.joined && !keys.accepting)
            );
            assert!(keys.is_closed() && parent.is_closed() && eoe.is_closed());
            assert!(!pool.info().accepting && !votes.info().accepting);
            assert!(connections.network.status().joined && connections.peer.status().joined);
            assert!(matches!(
                importer.import_block(vec![], 0),
                Err(ae_sync::chain::Error::Closed)
            ));
            assert!(matches!(
                handle.start_production(),
                Err(root::Error::Closed)
            ));
            assert!(handle.status().joined && handle.take_exit().is_none());
            let after = node.db.view().unwrap().status();
            assert_eq!((after.tip, after.revision), (before.tip, before.revision));
            cases += 1;
        }
    }
    assert_eq!(cases, 9);
    println!("Consensus exhaustion: 9 live node-root shutdowns with no driver replacement");
}
