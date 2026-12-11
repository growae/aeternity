use super::*;

#[tokio::test]
async fn obsolete_eoe_key_retains_created_micro_and_restarts_healthy_conductor() {
    let mut node = Node::new(1);
    Arc::make_mut(&mut node.config.profile).order =
        common::hyperchain::order(&super::super::candidate::DATA["profile"]);
    let storage = inserted(&node);
    for block in node.blocks().iter().take(4) {
        storage.insert(block, 1_000_000, Origin::Gossip).unwrap();
    }
    drop(storage);
    node.config.rules.consensus.child_block_time = 1000.into();
    let initial = node.db.view().unwrap().status();
    let mut c = start(&node, false);
    c.start_production_with_options(conductor::Options {
        strictly_follow_top: Some(true),
    })
    .unwrap();
    let mut wall = 25003;
    let mut clock = Instant::now();
    let end = clock + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < end, "{:?}", c.status());
        let progress = tick(&mut c, &mut wall, &mut clock);
        assert!(c.output().is_none(), "{:?}", c.output());
        if progress == Progress::Production(production::Progress::Signed(production::Kind::Key)) {
            break;
        }
    }
    let attempt = c.attempt().unwrap();
    let micro = attempt.accepted_micro().unwrap().clone();
    let signed = attempt.pending_block().unwrap().clone();
    let hash = signed.hash().unwrap();
    assert_eq!(signed.header().common().previous_hash, micro.hash.0);
    assert_eq!(node.db.view().unwrap().status().tip, Some(micro.hash));
    c.importer()
        .import_block(signed.encode().unwrap(), 1_000_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let view = node.db.view().unwrap();
    let received = view.status();
    let record = view.require_record(hash).unwrap();
    let checkpoint = view.hyperchain_checkpoint().unwrap();
    let event = view.hyperchain_event(received.revision).unwrap();
    assert_eq!(received.tip, Some(hash));
    assert_eq!(received.revision, initial.revision + 2);
    assert_eq!(
        view.hyperchain_event(initial.revision + 1)
            .unwrap()
            .unwrap()
            .context
            .origin,
        publication::Origin::Created
    );
    assert_eq!(
        event.as_ref().unwrap().context.origin,
        publication::Origin::Received
    );
    drop(view);
    let rejected = loop {
        assert!(Instant::now() < end, "{:?}", c.status());
        tick(&mut c, &mut wall, &mut clock);
        if let Some(output) = c.take_output() {
            break output;
        }
    };
    let Output::Rejected {
        error,
        parent,
        micro: prefix,
    } = rejected
    else {
        panic!("{rejected:?}")
    };
    assert_eq!(parent, micro.hash);
    assert_eq!(prefix, Some(micro));
    let production::Error::Admission(failure) = error else {
        panic!("{error:?}")
    };
    assert_eq!(failure.error, ae_sync::chain::Error::Stale);
    assert!(failure.progress.unwrap().accepted.is_empty());
    assert!(c.status().failure.is_none() && c.status().producing);
    assert_eq!(c.status().rejected, 1);
    let view = node.db.view().unwrap();
    assert_eq!(view.status(), received);
    assert_eq!(view.require_record(hash).unwrap(), record);
    assert_eq!(view.hyperchain_checkpoint().unwrap(), checkpoint);
    assert_eq!(view.hyperchain_event(received.revision).unwrap(), event);
    drop(view);
    while c.status().attempts < 2 {
        assert!(Instant::now() < end, "{:?}", c.status());
        tick(&mut c, &mut wall, &mut clock);
    }
    assert_eq!(c.attempt().unwrap().parent(), hash);
    assert!(c.status().failure.is_none());
    assert_eq!(node.db.view().unwrap().status(), received);
    shutdown(c);
}
