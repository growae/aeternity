use super::*;
use std::time::Duration;
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
#[tokio::test]
async fn report_delivery_bounds_cancellation_and_disconnected_history() {
    let token = cache::Token::from_bytes([9; 32]);
    let (mut session, mut receiver) = Session::new(Policy::default(), Some(token.clone())).unwrap();
    assert!(
        !session
            .report("debug", Payload::Info("ignored".into()), None, deadline())
            .await
            .unwrap()
    );
    assert!(session.history(10, None, None).is_empty());
    session.set_channel([3; 32]).unwrap();
    session
        .report(
            "info",
            Payload::Info("funding_signed".into()),
            None,
            deadline(),
        )
        .await
        .unwrap();
    let received = receiver.recv(deadline()).await.unwrap();
    assert!(received.report.fsm_id.as_ref().unwrap().matches(&token));
    drop(received);
    session.disconnect();
    assert!(
        !session
            .report("info", Payload::Info("offline".into()), None, deadline())
            .await
            .unwrap()
    );
    assert_eq!(session.history(10, None, None).len(), 2);
    assert!(matches!(
        receiver
            .recv(Instant::now() + Duration::from_millis(5))
            .await,
        Err(Error::Timeout)
    ));
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    for n in 0..32 {
        session
            .report("info", Payload::Info(n.to_string()), None, deadline())
            .await
            .unwrap();
    }
    let before = session.history(100, None, None).len();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(5),
            session.report("info", Payload::Info("cancelled".into()), None, deadline())
        )
        .await
        .is_err()
    );
    assert_eq!(session.history(100, None, None).len(), before);
    drop(receiver.recv(deadline()).await.unwrap());
    session
        .report("info", Payload::Info("retry".into()), None, deadline())
        .await
        .unwrap();
    for _ in 0..31 {
        drop(receiver.recv(deadline()).await.unwrap());
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().report.info,
        Payload::Info("retry".into())
    );
    let before = session.history(100, None, None).len();
    session.change_log_keep(0).unwrap();
    assert_eq!(session.history(100, None, None).len(), before);
    drop(receiver);
    assert!(
        !session
            .report(
                "info",
                Payload::Info("dead receiver".into()),
                None,
                deadline()
            )
            .await
            .unwrap()
    );
    assert!(!session.connected());
    assert_eq!(session.history(0, None, None).len(), 1);
    assert!(
        session
            .history(10, None, Some(&["update".into()]))
            .is_empty()
    );
}
