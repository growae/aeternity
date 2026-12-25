// Original aesc_fsm recovery callbacks, fa2a6d7; ISC notice in LICENSE.
use super::*;
use ae_channels::codec;
use ae_execution::channels::state::State;
use ae_node::channels::{
    funding::Event,
    funding_service::Established,
    update_service as service,
    update_session::{Error as RoundError, Phase, Session},
    updates::Block,
};
use ae_tx::channels::Update;
use serde_json::Value;

#[tokio::test]
async fn recovery_half_imported_state_falls_back_once_under_report_backpressure() {
    super::run(super::Case::RecoveryHalf(false)).await;
}
#[tokio::test]
async fn recovery_half_owned_signing_and_peer_errors_match_original_callbacks() {
    super::run(super::Case::RecoveryHalf(true)).await;
}
fn imported(established: &mut Established, half: bool) -> Arc<State> {
    let mut state = established.channel.negotiation().ledger().clone();
    state.fallback_to_stable().unwrap();
    if half {
        state.set_half_signed(state.latest_signed().unwrap().1.clone());
    }
    let bytes = state.serialize(Default::default()).unwrap();
    let imported =
        Arc::new(State::deserialize(&bytes, Default::default(), Default::default()).unwrap());
    assert_eq!(imported.latest_half_signed().is_ok(), half);
    established.channel.replace_ledger(imported.clone());
    established.reports.change_log_keep(0).unwrap();
    established.reports.change_log_keep(128).unwrap();
    imported
}
async fn peer(session: &mut Session) -> ae_channels::noise::session::Received {
    loop {
        if let Event::Peer(frame) = session.next_event(deadline()).await.unwrap() {
            return frame;
        }
    }
}
fn verify(session: &mut Session, before: &State, row: &Value) {
    let state = session.state();
    assert_eq!(session.phase(), Phase::Open);
    assert_eq!(row["next"], "open");
    assert_eq!(
        state.latest_half_signed().is_ok(),
        row["half_after"].as_bool().unwrap()
    );
    assert_eq!(
        state.latest_signed().unwrap(),
        before.latest_signed().unwrap()
    );
    assert_eq!(state.hash(), before.hash());
    assert_eq!(row["stable_same"], true);
    assert_eq!(row["trees_same"], true);
    assert_eq!(
        state.serialize(Default::default()).unwrap()
            == before.serialize(Default::default()).unwrap(),
        row["state_same"].as_bool().unwrap()
    );
    let expected = row["log"].as_array().unwrap();
    let history = session.reports().history(expected.len() as i64, None, None);
    let actual: Vec<_> = history
        .iter()
        .map(|e| json!([e.entry.operation, e.entry.tag]))
        .collect();
    assert_eq!(actual, *expected, "{row}");
}
async fn reports(client: &mut Receiver, peer_session: &mut Session, row: &Value, receive: bool) {
    for message in row["messages"].as_array().unwrap() {
        let round = message["info"]["round"].as_u64().unwrap();
        let code = message["info"]["error_code"].as_u64().unwrap();
        if message["kind"] == "peer" {
            let frame = peer(peer_session).await;
            let codec::Message::UpdateError(m) = frame.message().unwrap() else {
                panic!("recovery peer error")
            };
            assert_eq!(m.round, round.into());
            assert_eq!(m.error_code, code.into());
            if receive {
                peer_session.receive(&frame, deadline()).await.unwrap();
            }
        } else {
            let notification = client.recv(deadline()).await.unwrap();
            assert_eq!(notification.message.tag, message["tag"]);
            assert!(
                matches!(&notification.message.info,Payload::Conflict { round: r, code: c, .. } if *r == round.into() && u64::from(*c)==code)
            );
        }
    }
    assert!(
        client
            .recv(Instant::now() + Duration::from_millis(5))
            .await
            .is_err()
    );
    assert!(
        peer_session
            .next_event(Instant::now() + Duration::from_millis(5))
            .await
            .is_err()
    );
}
async fn handoff(mut owner: service::Running) -> Session {
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap()
        .session
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    owned: bool,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    mut a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let rows: Vec<Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_recovery_half.json"
    )))
    .unwrap();
    assert_eq!(rows.len(), 60);
    let channel = a.channel.id();
    let from_b = b.channel.sender().unwrap().clone();
    let mut b = b.updates(handle, Default::default()).unwrap();
    for row in rows.iter().filter(|r| (r["kind"] != "generic") == owned) {
        let code = row["code"].as_u64().unwrap() as u16;
        let before = imported(&mut a, row["half"].as_bool().unwrap());
        let cached = a
            .channel
            .cache()
            .fetch(deadline())
            .await
            .unwrap()
            .state
            .serialize(Default::default())
            .unwrap();
        let mut session = if !owned {
            let mut session = a.updates(handle, Default::default()).unwrap();
            for _ in 0..32 {
                session
                    .reports()
                    .report("info", Payload::Info("occupied".into()), None, deadline())
                    .await
                    .unwrap();
            }
            let respond = row["option"] == "true";
            // Give the real peer its normal send deadline. Cancel only once
            // the full client queue has blocked reporting the conflict.
            tokio::select! {
                biased;
                _ = session.recover(code, respond, deadline()) => {
                    panic!("recovery must wait on the full report queue")
                }
                _ = std::future::ready(()) => {}
            }
            assert_eq!(session.phase(), Phase::Recovering);
            // Only the blocked report should expire. Resuming must not
            // post another message or repeat the state transition.
            tokio::time::pause();
            let error = session
                .resume_recovery(Instant::now() + Duration::from_millis(5))
                .await;
            tokio::time::resume();
            assert!(
                matches!(error, Err(RoundError::Client(e)) if matches!(e.as_ref(),ae_node::channels::client::Error::Timeout))
            );
            assert_eq!(session.phase(), Phase::Recovering);
            assert!(session.state().latest_half_signed().is_err());
            // Existing snapshots and the stable cache remain immutable while
            // the current state and pending report retain the accepted fallback.
            assert_eq!(
                before.latest_half_signed().is_ok(),
                row["half"].as_bool().unwrap()
            );
            assert!(matches!(
                session.recover(code + 1, respond, deadline()).await,
                Err(RoundError::Binding)
            ));
            for _ in 0..32 {
                assert_eq!(
                    ac.recv(deadline()).await.unwrap().message.info,
                    Payload::Info("occupied".into())
                );
            }
            session.recover(code, respond, deadline()).await.unwrap();
            reports(&mut ac, &mut b, row, false).await;
            assert!(matches!(
                session.resume_recovery(deadline()).await,
                Err(RoundError::Phase)
            ));
            session
        } else {
            let owner = handle.start_channel_updates(a, Default::default()).unwrap();
            let acknowledge = row["kind"] == "signed_error" && row["option"] == "update_ack";
            if acknowledge {
                let request = b
                    .prepare(
                        vec![Update::Transfer {
                            from: responder().public_key(),
                            to: payer().public_key(),
                            amount: 1.into(),
                        }]
                        .into(),
                        Block::Hash(Hash256::ZERO),
                        deadline(),
                    )
                    .await
                    .unwrap();
                b.deliver_signature_request(deadline()).await.unwrap();
                signing(&mut bc, Tag::Update).await;
                let tx = request.request.signed().transaction().clone();
                let mut bytes = network.signing_prefix(false);
                bytes.extend(tx.encode());
                b.submit_signature(
                    Tag::Update,
                    SignedTransaction::new(tx, vec![responder().sign(&bytes)]),
                    deadline(),
                )
                .await
                .unwrap();
                signing(&mut ac, Tag::UpdateAck).await;
            } else {
                owner
                    .handle
                    .update(
                        update_service::transfer(),
                        Block::Hash(Hash256::ZERO),
                        deadline(),
                    )
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap();
                let request = signing(&mut ac, Tag::Update).await;
                if row["kind"] == "peer" {
                    owner
                        .handle
                        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
                        .unwrap()
                        .wait(deadline())
                        .await
                        .unwrap();
                    assert!(matches!(
                        peer(&mut b).await.message().unwrap(),
                        codec::Message::Update(_)
                    ));
                }
            }
            if row["kind"] == "peer" {
                from_b
                    .post(
                        &codec::Message::UpdateError(codec::Rejected {
                            channel_id: &channel,
                            round: row["option"].as_u64().unwrap().into(),
                            error_code: code.into(),
                        }),
                        deadline(),
                    )
                    .unwrap();
            } else {
                owner
                    .handle
                    .reject_signature(
                        if acknowledge {
                            Tag::UpdateAck
                        } else {
                            Tag::Update
                        },
                        code,
                        deadline(),
                    )
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap();
            }
            reports(&mut ac, &mut b, row, acknowledge).await;
            update_service::open(&owner.handle, 1).await;
            handoff(owner).await
        };
        verify(&mut session, &before, row);
        assert_eq!(
            session
                .cache()
                .fetch(deadline())
                .await
                .unwrap()
                .state
                .serialize(Default::default())
                .unwrap(),
            cached
        );
        a = session.into_established().ok().unwrap();
    }
    a.shutdown().await;
    b.shutdown().await;
}
