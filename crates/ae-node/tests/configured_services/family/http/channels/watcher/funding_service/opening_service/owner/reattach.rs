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
    Signing(usize),
    LostSigner,
    Ordered(usize),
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

#[tokio::test]
async fn successor_client_order_earlier_competitor_cannot_replace_the_parked_owner() {
    run(Case::Ordered(1)).await;
}
#[tokio::test]
async fn successor_client_order_full_mailbox_keeps_the_monitor_across_handoffs() {
    run(Case::Ordered(31)).await;
}

pub(super) async fn ordered(
    node: &ae_node::runtime::Handle,
    mut handoff: updates::Handoff,
    commands: &updates::Commands,
    mut active: Receiver,
    token: &Token,
    count: usize,
) {
    use ae_channels::query::{Reply, Request};
    use updates::{CommandError, Reply as Answer};
    for _ in 0..2 {
        let id = active.id();
        let (first, _rejected) = Attachment::new().unwrap();
        let (next, mut accepted) = Attachment::new().unwrap();
        // Keep this competitor and all queries ahead of the current
        // receiver's monitor, even while the driver is parked.
        let mut early = commands
            .reconnect_client(first, token.clone(), deadline())
            .unwrap();
        let mut queries: Vec<_> = (0..count)
            .map(|_| commands.query(Request::Round, 1024, deadline()).unwrap())
            .collect();
        drop(active);
        let attach = || commands.reconnect_client(next.clone(), token.clone(), deadline());
        let late = match attach() {
            Err(CommandError::Capacity) if count == 31 => None,
            Ok(ticket) if count < 31 => Some(ticket),
            _ => panic!("unexpected command mailbox capacity"),
        };
        let mut resumed = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        let answer = early.wait(deadline()).await;
        assert!(
            matches!(&answer,Err(CommandError::Client(e)) if matches!(e.as_ref(),ClientError::ExistingClient(old) if *old==id)),
            "{answer:?}"
        );
        for ticket in &mut queries {
            assert!(
                matches!(ticket.wait(deadline()).await.unwrap(), Answer::Query(Reply::Round(round)) if round==2u64.into())
            );
        }
        let mut late = late.unwrap_or_else(|| attach().unwrap());
        assert!(matches!(late.wait(deadline()).await, Ok(Answer::Done)));
        assert!(up(&mut accepted).await.matches(token));
        existing(commands, accepted.id(), token).await;
        resumed
            .handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        handoff = resumed
            .finish(deadline())
            .await
            .ok()
            .unwrap()
            .into_handoff()
            .unwrap();
        active = accepted;
    }
    handoff.session.shutdown().await;
}

#[tokio::test]
async fn funding_client_order_signature_before_loss_keeps_the_funded_owner() {
    run(Case::Signing(0)).await;
}

#[tokio::test]
async fn funding_client_order_full_mailbox_keeps_the_last_funding_signature() {
    run(Case::Signing(30)).await;
}

#[tokio::test]
async fn funding_client_order_loss_before_signature_never_grants_detachment() {
    run(Case::LostSigner).await;
}

pub(super) async fn sign_then_detach(
    commands: &updates::Commands,
    receiver: &mut Receiver,
    signed: ae_execution::channels::state::Signed,
    token: &Token,
    count: usize,
) {
    use updates::{CommandError, Reply};
    let id = receiver.id();
    let (first, _unused) = Attachment::new().unwrap();
    let (next, winner) = Attachment::new().unwrap();
    // No await between admission and dropping the monitored client.
    // The cast grants permission to disconnect only if validated first.
    let mut signed = commands
        .submit_signature(Tag::Create, signed, deadline())
        .unwrap();
    let mut earlier = commands
        .reconnect_client(first, token.clone(), deadline())
        .unwrap();
    let mut other: Vec<_> = (0..count)
        .map(|_| commands.change_log_keep(64, deadline()).unwrap())
        .collect();
    drop(std::mem::replace(receiver, winner));
    let attach = || commands.reconnect_client(next.clone(), token.clone(), deadline());
    let late = match attach() {
        Ok(ticket) if count == 0 => Some(ticket),
        Err(CommandError::Capacity) if count == 30 => None,
        _ => panic!("unexpected mailbox capacity"),
    };
    let result = signed.wait(deadline()).await;
    assert!(matches!(&result, Ok(Reply::Done)), "signature {result:?}");
    let result = earlier.wait(deadline()).await;
    assert!(
        matches!(&result,Err(CommandError::Client(error)) if matches!(error.as_ref(),ClientError::ExistingClient(old) if *old==id)),
        "earlier {result:?}"
    );
    for ticket in &mut other {
        assert!(matches!(ticket.wait(deadline()).await, Ok(Reply::Done)));
    }
    let mut late = late.unwrap_or_else(|| attach().unwrap());
    assert!(matches!(late.wait(deadline()).await, Ok(Reply::Done)));
    assert!(up(receiver).await.matches(token));
    existing(commands, receiver.id(), token).await;
}
