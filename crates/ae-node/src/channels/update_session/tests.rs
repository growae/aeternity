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
