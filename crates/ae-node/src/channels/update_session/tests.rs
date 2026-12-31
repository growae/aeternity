use super::*;
use crate::channels::supervision::tests::{Node, deadline};
use std::time::Duration;

#[tokio::test]
async fn offchain_commit_keeps_the_saved_round_until_delivery() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    ))
    .unwrap();
    let steps = &fixture["updates"][7]["steps"];
    let state = |n: usize| {
        Arc::new(
            State::deserialize(
                &hex::decode(steps[n]["state"]["bytes"].as_str().unwrap()).unwrap(),
                Default::default(),
                Default::default(),
            )
            .unwrap(),
        )
    };
    let saved = state(0);
    let next = state(1);
    let id = cache::Id {
        channel: ae_execution::channels::channel_key(saved.latest_signed().unwrap().1).unwrap(),
        account: AccountPublicKey([1; 32]),
    };
    let node = Node::start().await;
    let owner = node
        .handle
        .cache_channel(
            id,
            saved.clone(),
            cache::Options::new(),
            cache::Token::from_bytes([1; 32]),
            deadline(),
        )
        .await
        .unwrap();
    let (mut reports, mut rx) =
        client::Session::restored(&owner, Default::default(), &cache::Options::new()).unwrap();
    reports.last_change(Some([17; 32]));
    for _ in 0..32 {
        reports
            .report(
                "info",
                client::Payload::Info("queued".into()),
                None,
                deadline(),
            )
            .await
            .unwrap();
    }
    let result = publish_commit(
        &mut reports,
        &owner,
        saved.clone(),
        next.clone(),
        Instant::now() + Duration::from_millis(25),
    )
    .await;
    assert!(
        matches!(result,Err(Error::Client(ref e)) if matches!(e.as_ref(),client::Error::Timeout))
    );
    assert!(Arc::ptr_eq(
        &owner.fetch(deadline()).await.unwrap().state,
        &saved
    ));
    drop(rx.recv(deadline()).await.unwrap());
    let base = publish_commit(&mut reports, &owner, saved, next.clone(), deadline())
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&base, &next));
    let fetched = owner.fetch(deadline()).await.unwrap();
    assert!(Arc::ptr_eq(&fetched.state, &next));
    assert_eq!(
        fetched.options["last_channel_change"],
        [vec![1], vec![17; 32]].concat()
    );
    for _ in 1..32 {
        assert_eq!(rx.recv(deadline()).await.unwrap().message.tag, "info");
    }
    let delivered = rx.recv(deadline()).await.unwrap().message;
    assert_eq!(
        delivered.info,
        client::signed_payload(next.latest_signed().unwrap().1).unwrap()
    );
    let duplicate = publish_commit(
        &mut reports,
        &owner,
        base,
        Arc::new((*next).clone()),
        deadline(),
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(&duplicate, &next));
    assert_eq!(reports.history(64, None, Some(&["update".into()])).len(), 1);
    drop(owner);
    node.stop().await;
}

#[test]
fn responder_recovery_clears_the_imported_half_without_mutating_the_saved_state() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    ))
    .unwrap();
    let deserialize =
        |raw: &[u8]| State::deserialize(raw, Default::default(), Default::default()).unwrap();
    let cases = fixture["updates"].as_array().unwrap();
    assert_eq!(cases.len(), 8);
    for case in cases {
        let steps = &case["steps"];
        let committed = hex::decode(steps[0]["state"]["bytes"].as_str().unwrap()).unwrap();
        let next =
            Signed::decode(&hex::decode(steps[1]["signed"].as_str().unwrap()).unwrap()).unwrap();
        let half = Signed::new(next.transaction().clone(), next.signatures()[..1].to_vec());
        let mut state = deserialize(&committed);
        state.set_half_signed(half);
        let encoded = state.serialize(Default::default()).unwrap();
        let saved = Arc::new(deserialize(&encoded));

        let recovered = stable_ledger(saved.clone()).unwrap();
        assert!(recovered.latest_half_signed().is_err());
        assert_eq!(recovered.serialize(Default::default()).unwrap(), committed);
        assert_eq!(saved.serialize(Default::default()).unwrap(), encoded);
        assert!(saved.latest_half_signed().is_ok());
        assert!(Arc::ptr_eq(
            &stable_ledger(recovered.clone()).unwrap(),
            &recovered
        ));
    }
}

impl Session {
    pub(in crate::channels) async fn check_restarted_peer_loss_after_phase_changes(&mut self) {
        use ae_channels::lifecycle::Disconnect;
        // A subsequent live closing transition keeps the local actor. Entering
        // open again cannot restore the funding-only permission to reaccept.
        self.enter_lifecycle(true, deadline()).await.unwrap();
        assert_eq!(self.phase(), Phase::Closing);
        for connected in [false, true] {
            self.prepeer_connected(connected);
            assert_eq!(self.peer_disconnected(true), Disconnect::Keep);
            assert_eq!(self.peer_connected(), connected);
        }
        self.enter_lifecycle(false, deadline()).await.unwrap();
        assert!(self.peer_connected());
        assert_eq!(self.phase(), Phase::Open);
        assert_eq!(self.peer_disconnected(true), Disconnect::Stop);
        assert!(self.client_may_disconnect());
    }
}
