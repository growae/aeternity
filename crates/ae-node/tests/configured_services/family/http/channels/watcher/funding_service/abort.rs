use super::*;
use ae_channels::signing::abort::Code;
use ae_node::channels::{
    client::HistoryValue,
    funding::Event,
    funding_service::Established,
    update_session::{Error as RoundError, Phase, Session},
    updates::Block,
};
use ae_tx::channels::Update;

#[path = "abort/history.rs"]
mod pressure;

#[derive(Clone, Copy)]
pub enum Case {
    History(pressure::Case),
    Backpressure,
    Missing,
    MissingFull,
    Half,
    Interrupt(bool),
}
#[tokio::test]
async fn abort_call_retries_a_full_report_mailbox_without_duplicate_reports() {
    super::run(super::Case::Abort(Case::Backpressure)).await;
}
#[tokio::test]
async fn abort_call_missing_canonical_channel_restores_operation_and_history() {
    super::run(super::Case::Abort(Case::Missing)).await;
}
#[tokio::test]
async fn abort_call_preserves_local_half_state_and_clears_it_for_acknowledgements() {
    super::run(super::Case::Abort(Case::Half)).await;
}
#[tokio::test]
async fn interrupted_transfer_keeps_half_signed_through_local_abort() {
    super::run(super::Case::Abort(Case::Interrupt(true))).await;
}
#[tokio::test]
async fn interrupted_transfer_keeps_half_signed_until_conflict_recovery() {
    super::run(super::Case::Abort(Case::Interrupt(false))).await;
}
fn transfer(responding: bool) -> Arc<[Update]> {
    let (from, to) = if responding {
        (responder().public_key(), payer().public_key())
    } else {
        (payer().public_key(), responder().public_key())
    };
    vec![Update::Transfer {
        from,
        to,
        amount: 1.into(),
    }]
    .into()
}
fn history(session: &mut Session) -> Vec<ae_channels::client::Entry<Arc<HistoryValue>>> {
    // Compare the entire retained record, including entries which the native
    // WebSocket history formatter cannot render (such as reconnect calls).
    session
        .reports()
        .history(128, None, None)
        .into_iter()
        .map(|logged| logged.entry.clone())
        .collect()
}
async fn peer(session: &mut Session) -> ae_channels::noise::session::Received {
    loop {
        if let Event::Peer(frame) = session.next_event(deadline()).await.unwrap() {
            return frame;
        }
    }
}
async fn aborted(client: &mut Receiver) {
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("aborted_update".into())
    );
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    (a, mut b, mut a_client, mut b_client): (Established, Established, Receiver, Receiver),
) {
    if let Case::History(which) = case {
        return Box::pin(pressure::run(
            which,
            handle,
            network,
            (a, b, a_client, b_client),
        ))
        .await;
    }
    if matches!(case, Case::Half) {
        let mut state = b.channel.negotiation().ledger().clone();
        state.set_half_signed(state.latest_signed().unwrap().1.clone());
        b.channel.replace_ledger(Arc::new(state));
    }
    let mut a = a.updates(handle, Default::default()).unwrap();
    let mut b = b.updates(handle, Default::default()).unwrap();
    a.reports().change_log_keep(128).unwrap();
    let (session, client) = if matches!(case, Case::Half) {
        (&mut b, &mut b_client)
    } else {
        (&mut a, &mut a_client)
    };
    let stable = session.state();
    let prepared = session
        .prepare(
            transfer(matches!(case, Case::Half)),
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .await
        .unwrap();
    session.deliver_signature_request(deadline()).await.unwrap();
    signing(client, Tag::Update).await;
    match case {
        Case::History(_) => unreachable!(),
        Case::Interrupt(abort) => {
            // Send the locally signed proposal to the other actor but hold its
            // acknowledgement. A unilateral call can interrupt this wait.
            let signed = sign(&prepared.request, network, false);
            session
                .submit_signature(Tag::Update, signed.clone(), deadline())
                .await
                .unwrap();
            let frame = peer(&mut b).await;
            assert!(
                matches!(frame.message().unwrap(), ae_channels::codec::Message::Update(m) if m.tx == signed.encode().as_slice())
            );
            assert_eq!(a.phase(), Phase::AwaitingAck);
            let before = a.client_state();
            assert_eq!(before.latest_half_signed().unwrap(), &signed);
            assert_eq!(
                before.latest_signed().unwrap(),
                stable.latest_signed().unwrap()
            );

            a.prepare_unilateral(
                ae_channels::unilateral::Kind::CloseSolo,
                ae_channels::unilateral::Options {
                    pricing: ae_channels::funding::Options {
                        fee: Some(100_000_000_000_000u64.into()),
                        nonce: Some(2.into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .await
            .unwrap();
            a.deliver_signature_request(deadline()).await.unwrap();
            signing(&mut a_client, Tag::CloseSolo).await;
            assert_eq!(a.phase(), Phase::AwaitingSignature);
            assert_eq!(a.client_state().latest_half_signed().ok(), Some(&signed));
            assert_eq!(
                a.client_state()
                    .serialize_for_client(Default::default())
                    .unwrap(),
                before.serialize_for_client(Default::default()).unwrap()
            );
            assert!(a.half_signed().is_none()); // no pending update acknowledgement
            let cached = a.cache().fetch(deadline()).await.unwrap();
            assert!(cached.state.latest_half_signed().is_err());
            if abort {
                a.abort_signature(Some(Tag::CloseSolo), Code::Integer(42), deadline())
                    .await
                    .unwrap();
                aborted(&mut a_client).await;
                assert_eq!(a.phase(), Phase::Open);
                assert!(a.request().is_none());
                assert_eq!(a.client_state().latest_half_signed().ok(), Some(&signed));
                // A later full agreement supersedes the abandoned proposal.
                let mut updates = transfer(false).to_vec();
                let Update::Transfer { amount, .. } = &mut updates[0] else {
                    unreachable!()
                };
                *amount = 2.into();
                let next = a
                    .prepare(updates.into(), Block::Hash(Hash256::ZERO), deadline())
                    .await
                    .unwrap();
                a.deliver_signature_request(deadline()).await.unwrap();
                signing(&mut a_client, Tag::Update).await;
                let replacement = sign(&next.request, network, false);
                assert_ne!(replacement, signed);
                a.submit_signature(Tag::Update, replacement.clone(), deadline())
                    .await
                    .unwrap();
                assert_eq!(a.client_state().latest_half_signed().unwrap(), &replacement);
                let new_frame = peer(&mut b).await;
                assert!(b.receive(&new_frame, deadline()).await.unwrap());
                b.deliver_signature_request(deadline()).await.unwrap();
                let ack = signing(&mut b_client, Tag::UpdateAck).await;
                b.submit_signature(Tag::UpdateAck, sign(&ack, network, true), deadline())
                    .await
                    .unwrap();
                let confirmed = peer(&mut a).await;
                assert!(a.receive(&confirmed, deadline()).await.unwrap());
                assert_eq!(a.state().latest_signed().unwrap().0, 2.into());
                assert_eq!(a.state().hash(), b.state().hash());
            } else {
                a.recover(42, false, deadline()).await.unwrap();
                assert_eq!(
                    a.state().latest_signed().unwrap(),
                    stable.latest_signed().unwrap()
                );
                assert_eq!(a.state().hash(), stable.hash());
            }
            assert_eq!(a.phase(), Phase::Open);
            assert!(a.client_state().latest_half_signed().is_err());
            assert!(
                a.cache()
                    .fetch(deadline())
                    .await
                    .unwrap()
                    .state
                    .latest_half_signed()
                    .is_err()
            );
        }
        Case::Missing | Case::MissingFull => {
            if matches!(case, Case::MissingFull) {
                leave::terminal_history(session.reports(), client, 0).await;
            }
            let before = history(session);
            database
                .rollback(
                    ae_chain::repository::rollback::Target::Height(0),
                    Default::default(),
                )
                .unwrap();
            for code in [Code::Integer(42), Code::Binary(Arc::from(b"42".as_slice()))] {
                assert!(matches!(
                    session
                        .abort_signature(Some(Tag::Update), code, deadline())
                        .await,
                    Err(RoundError::AbortChannelMissing)
                ));
                aborted(client).await;
                assert_eq!(session.phase(), Phase::AwaitingSignature);
                assert!(Arc::ptr_eq(session.request().unwrap(), &prepared.request));
                assert!(Arc::ptr_eq(&session.state(), &stable));
                assert_eq!(history(session), before);
            }
        }
        Case::Backpressure => {
            // The client mailbox has 32 slots; hold it full while the accepted
            // abort reaches its deadline, then resume the same retained work.
            for _ in 0..32 {
                session
                    .reports()
                    .report("info", Payload::Info("occupied".into()), None, deadline())
                    .await
                    .unwrap();
            }
            let before = history(session);
            assert!(
                matches!(session.abort_signature(Some(Tag::Update),Code::Integer(42),Instant::now()+Duration::from_millis(5)).await,
                Err(RoundError::Client(error)) if matches!(error.as_ref(),ae_node::channels::client::Error::Timeout))
            );
            assert_eq!(session.phase(), Phase::Aborting);
            assert_eq!(history(session), before);
            for _ in 0..32 {
                assert_eq!(
                    client.recv(deadline()).await.unwrap().message.info,
                    Payload::Info("occupied".into())
                );
            }
            session.resume_abort(deadline()).await.unwrap();
            aborted(client).await;
            assert_eq!(session.phase(), Phase::Open);
            assert!(Arc::ptr_eq(&session.state(), &stable));
            assert!(matches!(
                session.resume_abort(deadline()).await,
                Err(RoundError::Phase)
            ));
            assert!(
                client
                    .recv(Instant::now() + Duration::from_millis(5))
                    .await
                    .is_err()
            );
        }
        Case::Half => {
            session
                .abort_signature(Some(Tag::Update), Code::Integer(42), deadline())
                .await
                .unwrap();
            aborted(client).await;
            assert!(Arc::ptr_eq(&session.state(), &stable));
            assert!(session.state().latest_half_signed().is_ok());
            let prepared = a
                .prepare(transfer(false), Block::Hash(Hash256::ZERO), deadline())
                .await
                .unwrap();
            a.deliver_signature_request(deadline()).await.unwrap();
            signing(&mut a_client, Tag::Update).await;
            a.submit_signature(
                Tag::Update,
                sign(&prepared.request, network, false),
                deadline(),
            )
            .await
            .unwrap();
            let frame = peer(&mut b).await;
            b.receive(&frame, deadline()).await.unwrap();
            b.deliver_signature_request(deadline()).await.unwrap();
            signing(&mut b_client, Tag::UpdateAck).await;
            b.abort_signature(Some(Tag::UpdateAck), Code::Integer(42), deadline())
                .await
                .unwrap();
            aborted(&mut b_client).await;
            assert_eq!(b.phase(), Phase::Open);
            assert!(b.state().latest_half_signed().is_err());
            assert_eq!(b.state().hash(), stable.hash());
            assert_eq!(
                b.state().latest_signed().unwrap(),
                stable.latest_signed().unwrap()
            );
            let frame = peer(&mut a).await;
            assert!(
                matches!(frame.message().unwrap(),ae_channels::codec::Message::UpdateError(m) if m.error_code==42.into())
            );
            a.receive(&frame, deadline()).await.unwrap();
            assert_eq!(a.phase(), Phase::Open);
        }
    }
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn interrupted_update_history_rolls_back_on_missing_channel() {
    super::run(super::Case::Abort(Case::MissingFull)).await;
}
