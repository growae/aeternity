use super::*;
use ae_channels::cache::Token;
use ae_node::channels::client::{
    Attachment, ClientId, Error as ClientError, HistoryFormatError, HistoryQuery, HistoryValue,
};
#[derive(Clone, Copy)]
pub enum Case {
    Flow,
    Abandoned,
    Handoff,
}
async fn run(which: Case) {
    super::super::super::run(super::super::super::Case::Opening(
        super::Case::Reattach(which).into(),
    ))
    .await;
}
#[tokio::test]
async fn reattachment_uses_initial_and_cached_tokens_and_preserves_pending_signatures() {
    run(Case::Flow).await;
}
#[tokio::test]
async fn accepted_reattachment_survives_an_abandoned_receipt_and_updates_its_monitor() {
    run(Case::Abandoned).await;
}
#[tokio::test]
async fn queued_client_reattachment_survives_a_live_update_owner_handoff() {
    run(Case::Handoff).await;
}
fn wrong() -> Token {
    Token::from_bytes([42; 32])
}
pub(super) async fn before_open(commands: &updates::Commands, token: Token) {
    for token in [token, wrong()] {
        let (attachment, _receiver) = Attachment::new().unwrap();
        assert!(matches!(
            commands
                .reconnect_client(attachment, token, deadline())
                .unwrap()
                .wait(deadline())
                .await,
            Err(updates::CommandError::NotReady)
        ));
    }
}
pub(super) async fn cross_role(commands: &updates::Commands, other_token: &Token) {
    let (attachment, _receiver) = Attachment::new().unwrap();
    assert!(
        matches!(commands.reconnect_client(attachment,other_token.clone(),deadline()).unwrap().wait(deadline()).await,Err(updates::CommandError::Client(e))if matches!(e.as_ref(),ClientError::Authentication))
    );
}
pub(super) async fn existing(commands: &updates::Commands, id: ClientId, token: &Token) {
    let (attachment, _receiver) = Attachment::new().unwrap();
    assert!(
        matches!(commands.reconnect_client(attachment.clone(),wrong(),deadline()).unwrap().wait(deadline()).await,Err(updates::CommandError::Client(e))if matches!(e.as_ref(),ClientError::Authentication))
    );
    assert!(
        matches!(commands.reconnect_client(attachment,token.clone(),deadline()).unwrap().wait(deadline()).await,Err(updates::CommandError::Client(e))if matches!(e.as_ref(),ClientError::ExistingClient(got)if *got==id))
    );
}
pub(super) async fn replace(
    which: Case,
    commands: &updates::Commands,
    client: &mut Receiver,
    token: &Token,
) {
    let (attachment, receiver) = Attachment::new().unwrap();
    let id = attachment.id();
    drop(std::mem::replace(client, receiver));
    // Authentication must still run when the old client has already gone.
    assert!(
        matches!(commands.reconnect_client(attachment.clone(),wrong(),deadline()).unwrap().wait(deadline()).await,Err(updates::CommandError::Client(e))if matches!(e.as_ref(),ClientError::Authentication))
    );
    let mut ticket = commands
        .reconnect_client(attachment, token.clone(), deadline())
        .unwrap();
    if matches!(which, Case::Abandoned) {
        drop(ticket);
    } else {
        assert!(matches!(
            ticket.wait(deadline()).await,
            Ok(updates::Reply::Done)
        ));
    }
    assert_eq!(client.id(), id);
    assert!(up(client).await.matches(token));
    let updates::Reply::History(history) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(
        history.entries().iter().any(
            |e| matches!(e.entry.value.as_ref(),HistoryValue::ClientReconnect(r)if r.client==id)
        )
    );
    assert!(matches!(
        history.json(1 << 20),
        Err(HistoryFormatError::NativeCase)
    ));
    // The new connection stays active; a stale monitor cannot silently retire it.
    existing(commands, id, token).await;
}
pub(super) async fn resume(
    node: &ae_node::runtime::Handle,
    handoff: updates::Handoff,
    commands: &updates::Commands,
    client: &mut Receiver,
    token: &Token,
) {
    let (attachment, receiver) = Attachment::new().unwrap();
    drop(std::mem::replace(client, receiver));
    let mut ticket = commands
        .reconnect_client(attachment, token.clone(), deadline())
        .unwrap();
    assert!(matches!(
        ticket
            .wait(Instant::now() + Duration::from_millis(10))
            .await,
        Err(updates::CommandError::Timeout)
    ));
    let mut resumed = node
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    assert!(matches!(
        ticket.wait(deadline()).await,
        Ok(updates::Reply::Done)
    ));
    assert!(up(client).await.matches(token));
    existing(commands, client.id(), token).await;
    resumed
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    resumed
        .finish(deadline())
        .await
        .ok()
        .unwrap()
        .into_handoff()
        .unwrap()
        .session
        .shutdown()
        .await;
}
