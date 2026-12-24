use super::*;
use ae_channels::signing::abort::Code;
use ae_node::channels::{
    client::{ExitReason, HistoryQuery},
    funding_service,
};
#[derive(Clone, Copy)]
pub struct Rejection {
    code: u16,
    pub(super) info: bool,
    pub(super) debug: bool,
}
#[derive(Clone, Copy)]
pub enum Case {
    Calls,
    RejectOpening,
    RejectInitiator(Rejection),
    RejectResponder(Rejection),
    WrongTag,
}
async fn run(which: Case) {
    super::super::super::run(super::super::super::Case::Opening(
        super::Case::Early(which).into(),
    ))
    .await;
}
#[tokio::test]
async fn common_client_calls_keep_native_early_replies_and_replay_before_open() {
    run(Case::Calls).await;
}
#[tokio::test]
async fn early_rejection_cast_before_open_is_protocol_termination() {
    run(Case::RejectOpening).await;
}
async fn rejections(case: fn(Rejection) -> Case) {
    for code in [42, 2] {
        for info in [true, false] {
            for debug in [true, false] {
                run(case(Rejection { code, info, debug })).await;
            }
        }
    }
}
#[tokio::test]
async fn initial_create_rejection_preserves_native_exception_and_prior_history() {
    rejections(Case::RejectInitiator).await;
}
#[tokio::test]
async fn initial_funding_created_rejection_preserves_native_exception_and_prior_history() {
    rejections(Case::RejectResponder).await;
}
#[tokio::test]
async fn mismatched_early_rejection_replays_into_native_locked_protocol_close() {
    run(Case::WrongTag).await;
}
fn query() -> HistoryQuery {
    HistoryQuery::new(64, None, None).unwrap()
}
pub(super) async fn before_connect(
    which: Case,
    b: &mut service::Running,
    bc: &mut Receiver,
) -> bool {
    assert!(matches!(
        b.handle
            .commands()
            .history(query(), deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Err(updates::CommandError::NotReady)
    ));
    if matches!(which, Case::RejectOpening) {
        assert!(matches!(
            b.handle
                .commands()
                .reject_signature(Tag::Create, 42, deadline())
                .unwrap()
                .wait(deadline())
                .await,
            Ok(updates::Reply::Done)
        ));
        protocol(b, bc).await;
        true
    } else {
        false
    }
}
pub(super) async fn pending(which: Case, commands: &updates::Commands) -> Vec<updates::Ticket> {
    if !matches!(which, Case::Calls | Case::WrongTag) {
        return vec![];
    }
    let mut tickets = if matches!(which, Case::WrongTag) {
        vec![
            commands
                .reject_signature(Tag::FundingCreated, 42, deadline())
                .unwrap(),
        ]
    } else {
        let block = Block::Hash(ae_types::Hash256::ZERO);
        let mut calls = vec![
            commands.leave(deadline()).unwrap(),
            commands
                .update(update_service::transfer(), block.clone(), deadline())
                .unwrap(),
            commands
                .mutual_close(Default::default(), block.clone(), deadline())
                .unwrap(),
            commands
                .force_progress(
                    update_service::transfer()[0].clone(),
                    Default::default(),
                    block.clone(),
                    deadline(),
                )
                .unwrap(),
        ];
        for kind in [
            ae_channels::adjustment::Kind::Deposit,
            ae_channels::adjustment::Kind::Withdraw,
        ] {
            calls.push(
                commands
                    .adjustment(
                        ae_node::channels::adjustment::Command {
                            kind,
                            account: None,
                            amount: 1.into(),
                            metadata: Arc::default(),
                            options: Default::default(),
                            block: block.clone(),
                        },
                        deadline(),
                    )
                    .unwrap(),
            );
        }
        calls
    };
    // This later history request replies while state-specific calls remain
    // postponed; its receipt also establishes their admission/dispatch order.
    assert!(matches!(
        commands
            .history(query(), deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Ok(updates::Reply::History(_))
    ));
    for ticket in &mut tickets {
        assert!(matches!(
            ticket
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(updates::CommandError::Timeout)
        ));
    }
    tickets
}
pub(super) async fn reject(
    service: &mut service::Running,
    receiver: &mut Receiver,
    tag: Tag,
    Rejection { code, info, debug }: Rejection,
) {
    let commands = service.handle.commands();
    let updates::Reply::History(before) = commands
        .history(query(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("initial funding history")
    };
    assert!(!before.entries().is_empty());
    // The public abort call is refused. The matching signed error cast
    // takes the recovery path and fails before committing the receive row.
    assert!(matches!(
        commands
            .abort_signature(Some(tag), Code::Integer(code), deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Err(updates::CommandError::NotAllowedNow)
    ));
    assert!(matches!(
        commands
            .reject_signature(tag, code, deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Ok(updates::Reply::Done)
    ));
    assert!(matches!(
        service.finish(deadline()).await,
        Err(service::Error::Funding(
            funding_service::Error::NativeException("function_clause")
        ))
    ));
    if info {
        let died = receiver.recv(deadline()).await.unwrap();
        assert_eq!(died.message.tag, "info");
        assert_eq!(
            died.message.info,
            Payload::Died(ExitReason::Exception("function_clause".into()))
        );
    }
    if debug {
        let logged = receiver.recv(deadline()).await.unwrap();
        assert_eq!(logged.message.tag, "debug");
        let Payload::Log(entries) = &logged.message.info else {
            panic!("final raw log")
        };
        assert_eq!(
            entries.as_ref(),
            before.entries(),
            "failed rejection changed termination history"
        );
    }
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
    assert!(matches!(
        service.handle.commands().history(query(), deadline()),
        Err(updates::CommandError::Closed)
    ));
}
#[derive(Clone, Copy)]
pub enum CreateFailure {
    ZeroFee,
    NegativeFee,
    NegativeDeposit,
    WideNonce,
    NegativeFeeAndNonce,
}
pub(super) async fn create_failure(
    kind: CreateFailure,
    info: bool,
    debug: bool,
    service: &mut service::Running,
    receiver: &mut Receiver,
) {
    use ae_channels::funding::Error as Create;
    use ae_node::channels::inputs::Error as InputError;
    let Err(service::Error::Funding(funding_service::Error::Input(InputError::Create(error)))) =
        service.finish(deadline()).await
    else {
        panic!("expected channel creation to fail before signing")
    };
    let expected: Option<(&'static str, num_bigint::BigInt)> = match kind {
        CreateFailure::ZeroFee => None,
        CreateFailure::NegativeFee | CreateFailure::NegativeFeeAndNonce => {
            Some(("fee", (-1).into()))
        }
        CreateFailure::NegativeDeposit => Some(("responder_amount", (-5).into())),
        CreateFailure::WideNonce => Some((
            "nonce",
            "-1361129467683753853853498429727072845841".parse().unwrap(),
        )),
    };
    match (&expected, error) {
        (None, Create::TooLowFee) => (),
        (Some((expected_field, expected_value)), Create::IllegalInteger { field, value }) => {
            assert_eq!(field, *expected_field);
            assert_eq!(&value, expected_value);
        }
        (_, error) => panic!("unexpected channel creation error {error:?}"),
    }
    if info {
        let accepted = receiver.recv(deadline()).await.unwrap();
        assert_eq!(accepted.message.tag, "info");
        assert_eq!(
            accepted.message.info,
            Payload::Info("channel_accept".into())
        );
        let died = receiver.recv(deadline()).await.unwrap();
        assert_eq!(died.message.tag, "info");
        let Payload::Died(reason) = &died.message.info else {
            panic!("expected died report")
        };
        if let Some((field, value)) = &expected {
            assert_eq!(
                reason.illegal_field_term(),
                Some(("illegal_field", *field, "int", value, "int", value))
            );
        } else {
            assert_eq!(reason, &ExitReason::Exception("too_low_fee".into()));
            assert!(reason.illegal_field_term().is_none());
        }
    }
    if debug {
        let logged = receiver.recv(deadline()).await.unwrap();
        assert_eq!(logged.message.tag, "debug");
        let Payload::Log(entries) = &logged.message.info else {
            panic!("expected prior opening history")
        };
        assert_eq!(entries.len(), 1 + usize::from(info));
        let sent = &entries[0].entry;
        assert_eq!(
            (sent.operation.as_str(), sent.tag.as_str()),
            ("snd", "channel_open")
        );
        let HistoryValue::Peer(peer) = sent.value.as_ref() else {
            panic!("expected channel_open frame")
        };
        let ae_channels::codec::Message::ChannelOpen(open) = peer.message().unwrap() else {
            panic!("expected channel_open payload")
        };
        assert_eq!(open.temporary_channel_id, [9; 32]);
        if info {
            let up = &entries[1].entry;
            assert_eq!((up.operation.as_str(), up.tag.as_str()), ("rpt", "info"));
            assert!(
                matches!(up.value.as_ref(), HistoryValue::Report(report) if matches!(report.info, Payload::FsmUp(_)))
            );
        }
    }
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
}

pub(super) async fn protocol(service: &mut service::Running, receiver: &mut Receiver) {
    assert!(matches!(
        service.finish(deadline()).await,
        Err(service::Error::Funding(funding_service::Error::Opening(
            ae_channels::opening::Error::Protocol
        )))
    ));
    loop {
        if let Payload::Died(reason) = &receiver.recv(deadline()).await.unwrap().message.info {
            assert_eq!(reason, &ExitReason::Atom("protocol_error".into()));
            break;
        }
    }
}
