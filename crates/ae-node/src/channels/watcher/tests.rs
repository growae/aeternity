use super::*;

#[tokio::test]
async fn admitted_watch_receipt_survives_wait_timeout_without_reinstallation() {
    let (sender, receiver) = oneshot::channel();
    let mut ticket = RequestTicket(Some(receiver));
    assert!(matches!(
        ticket.wait(Instant::now()).await,
        Err(Error::Timeout)
    ));
    assert!(!sender.is_closed());
    sender.send(Ok(17)).unwrap();
    assert_eq!(
        ticket
            .wait(Instant::now() + std::time::Duration::from_secs(1))
            .await
            .unwrap(),
        17
    );
    assert!(matches!(
        ticket.wait(Instant::now()).await,
        Err(Error::Completed)
    ));
}
