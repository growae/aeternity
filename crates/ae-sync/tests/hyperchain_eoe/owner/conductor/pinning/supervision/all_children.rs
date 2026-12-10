use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Child {
    Keys,
    Eoe,
    Cache,
    Connector,
    Pinning,
}

fn generations(c: &Conductor<Otp26>) -> [u64; 5] {
    let s = c.status().consensus;
    [
        s.key_generation,
        s.eoe_generation,
        s.cache_generation,
        s.connector_generation,
        s.pinning_generation,
    ]
}

fn restart(c: &Conductor<Otp26>, child: Child) {
    match child {
        Child::Keys => c
            .request_key_restart(c.status().consensus.key_generation)
            .unwrap(),
        Child::Eoe => c.eoe().request_stop(),
        Child::Cache => c.parent().request_stop(),
        Child::Connector => c.connector().request_stop(),
        Child::Pinning => c.pinning().unwrap().request_stop(),
    }
}

fn retired_pinning(notice: &Notice, generations: &mut Vec<u64>) {
    if let Notice::Retired { generation, child } = notice {
        assert!(!child.status.running);
        assert!(child.result.as_ref().is_ok_and(|exit| !exit.status.running));
        generations.push(*generation);
    }
}

#[tokio::test]
async fn all_five_consensus_children_share_one_sliding_restart_budget() {
    let policy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../fixtures/erlang_consensus_supervision.json"
    ))
    .unwrap();
    assert_eq!(policy["policy"]["intensity"], 3);
    assert_eq!(policy["policy"]["period"], 30);
    let forward = [
        Child::Keys,
        Child::Eoe,
        Child::Cache,
        Child::Connector,
        Child::Pinning,
    ];
    let reverse = [
        Child::Pinning,
        Child::Connector,
        Child::Cache,
        Child::Eoe,
        Child::Keys,
    ];
    let mut traces = 0;
    for index in [0, 2, 4] {
        for order in [forward, reverse] {
            for last in [50, 51] {
                let node = Node::new(index);
                let wallet = Wallet::new();
                let mut c = configured(&node, &wallet, |_| {});
                let importer = c.importer();
                let pool = c.pool();
                let votes = c.votes();
                let before = node.db.view().unwrap().status();
                let origin = Instant::now();
                let mut notices = vec![];
                tick(&mut c, origin, &mut notices, &mut vec![]).unwrap();
                let mut expected = [1; 5];
                for (i, second) in [0, 10, 20, 31, 41, last].into_iter().enumerate() {
                    let child = order[i % 5];
                    let old_keys = c.preset_key_binding().current().unwrap();
                    let old_eoe = c.eoe();
                    let old_cache = c.parent();
                    let old_connector = c.connector();
                    let old_pinning = c.pinning().unwrap();
                    restart(&c, child);
                    let now = origin + Duration::from_secs(second);
                    let end = Instant::now() + Duration::from_secs(5);
                    let failed = loop {
                        match tick(&mut c, now, &mut notices, &mut vec![]) {
                            Err(conductor::Error::ConsensusRestartLimit) => break true,
                            Err(error) => panic!("{child:?} at {second}: {error:?}"),
                            Ok(_) => (),
                        }
                        let status = c.status().consensus;
                        if status.attempts == i as u64 + 1 && !status.restarting {
                            break false;
                        }
                        assert!(Instant::now() < end, "{child:?}: {:?}", c.status());
                        thread::sleep(Duration::from_millis(1));
                    };
                    assert_eq!(failed, i == 5 && last == 50);
                    assert_eq!(c.status().consensus.attempts, i as u64 + 1);
                    if !failed {
                        expected[child as usize] += 1;
                        assert_eq!(
                            old_keys.same_worker(&c.preset_key_binding().current().unwrap()),
                            child != Child::Keys
                        );
                        assert_eq!(old_eoe.is_closed(), child == Child::Eoe);
                        assert_eq!(old_cache.is_closed(), child == Child::Cache);
                        assert_eq!(
                            old_connector.snapshot().health == connector::Health::Running,
                            child != Child::Connector
                        );
                        assert_eq!(old_pinning.status().running, child != Child::Pinning);
                        assert!(pool.info().accepting && votes.info().accepting);
                    }
                    assert_eq!(generations(&c), expected);
                    assert!(Arc::ptr_eq(&importer, &c.importer()));
                    let after = node.db.view().unwrap().status();
                    assert_eq!((after.tip, after.revision), (before.tip, before.revision));
                }
                assert_eq!(
                    c.status().failure,
                    (last == 50).then_some(conductor::Error::ConsensusRestartLimit)
                );
                if last == 50 {
                    assert_eq!(
                        c.step(1_000_000, origin + Duration::from_secs(100)),
                        Err(conductor::Error::ConsensusRestartLimit)
                    );
                }
                assert_eq!(wallet.requests.load(Ordering::Acquire), 0);
                let exit = shutdown(c);
                assert_eq!(exit.consensus.status.attempts, 6);
                assert!(exit.owner.errors.is_empty());
                assert!(
                    exit.owner
                        .keys
                        .is_some_and(|keys| keys.joined && !keys.accepting)
                );
                let mut pinning_generations = vec![];
                for notice in notices.iter().chain(&exit.consensus.notices) {
                    retired_pinning(notice, &mut pinning_generations);
                }
                if let Some(Output::ConsensusSupervision(notice)) = &exit.output {
                    retired_pinning(notice, &mut pinning_generations);
                }
                // Exhaustion after pinning retirement leaves no current
                // service: the joined generation belongs to its notice.
                let pinning_exhausted = last == 50 && order[0] == Child::Pinning;
                assert_eq!(exit.pinning.is_none(), pinning_exhausted);
                if let Some(result) = exit.pinning {
                    assert!(!result.unwrap().status.running);
                    pinning_generations.push(expected[Child::Pinning as usize]);
                }
                pinning_generations.sort_unstable();
                assert_eq!(
                    pinning_generations,
                    (1..=expected[Child::Pinning as usize]).collect::<Vec<_>>()
                );
                assert!(!pool.info().accepting && !votes.info().accepting);
                traces += 1;
            }
        }
    }
    assert_eq!(traces, 12);
    println!("Five consensus children: 12 composed traces and 72 restart attempts");
}
