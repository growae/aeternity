use super::*;
use ae_channels::opening::reconnect::Binding;
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistoryValue},
    funding_service::Established,
    update_service as service,
};

#[tokio::test]
async fn closing_timeout_retains_the_watcher_receipt_and_precedes_the_death_report() {
    super::run(Case::ClosingTimeout).await;
}

#[tokio::test]
async fn detached_closing_acknowledges_slash_and_settle_but_preserves_preparation_errors() {
    use ae_channels::unilateral::Kind::{Settle, Slash};
    for kind in [Slash, Settle] {
        super::run(Case::DetachedClosing(kind)).await;
    }
}

pub(super) async fn detached(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, _ac, mut bc): (Established, Established, Receiver, Receiver),
    kind: ae_channels::unilateral::Kind,
    token: ae_channels::cache::Token,
) {
    use ae_node::channels::{
        unilateral,
        update_session::{self, Phase},
        updates::Block,
    };
    let binding = Binding {
        chain: *b.channel.negotiation().chain_hash(),
        channel: b.channel.id(),
    };
    let initial = b.channel.cache().fetch(deadline()).await.unwrap().state;
    let a = a.updates(handle, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    retirement_overlap::close_responder(handle, network, binding, initial, &b.handle, &mut bc)
        .await;
    drop(bc);
    within(async {
        while b.handle.status().connected {
            tokio::task::yield_now().await;
        }
    })
    .await;

    let request = |fee: u64| {
        b.handle
            .unilateral(
                kind,
                unilateral::Options {
                    pricing: ae_channels::funding::Options {
                        fee: Some(fee.into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
    };
    let result = request(0).wait(deadline()).await;
    assert!(
        matches!(&result,Err(service::CommandError::Round(e))
        if matches!(e.as_ref(),update_session::Error::Unilateral(error)
            if matches!(error.as_ref(),unilateral::Error::Prepare(ae_channels::unilateral::Error::Funding(
              ae_channels::funding::Error::TooLowFee))))),
        "{result:?}"
    );
    const FEE: u64 = 100_000_000_000_000;
    assert!(matches!(
        request(FEE).wait(deadline()).await,
        Ok(service::Reply::Done)
    ));
    assert_eq!(b.handle.status().phase, Phase::Closing);
    assert!(!b.handle.status().connected);

    let (attachment, mut returned) = client::Attachment::new().unwrap();
    b.handle
        .reconnect_client(attachment, token, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(
        &returned.recv(deadline()).await.unwrap().message.info,
        Payload::FsmUp(_)
    ));
    let service::Reply::History(log) = b
        .handle
        .history(HistoryQuery::new(3, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("history")
    };
    let rows: Vec<_> = log
        .entries()
        .iter()
        .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
        .collect();
    assert_eq!(
        rows,
        [("rpt", "info"), ("rcv", "unknown"), ("disconnect", "error")]
    );

    // Only an explicit retry asks the reattached client to sign.
    let service::Reply::Prepared(retry) = request(FEE).wait(deadline()).await.unwrap() else {
        panic!("prepared retry")
    };
    let report = returned.recv(deadline()).await.unwrap();
    assert!(
        matches!(&report.message.info,Payload::Sign(sign) if sign.tag==kind.tag() && sign.signed()==retry.request.signed())
    );
    b.stop();
    assert!(matches!(
        b.finish(deadline()).await,
        Err(service::Error::Stopped)
    ));
    a.shutdown().await;
}

pub(super) async fn run(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let channel = a.channel.id();
    let binding = Binding {
        chain: *b.channel.negotiation().chain_hash(),
        channel,
    };
    let prior = a
        .reports
        .history_snapshot(&HistoryQuery::new(128, None, None).unwrap())
        .unwrap();
    assert!(
        prior
            .entries()
            .iter()
            .any(|entry| entry.entry.tag == "channel_changed")
    );
    // Keep the initiator's funded watcher and transport alive while the
    // responder enters Closing. Its peer can then time out without racing
    // the responder's transition from Open.
    let initial = b.channel.cache().fetch(deadline()).await.unwrap().state;
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    retirement_overlap::close_responder(handle, network, binding, initial, &b.handle, &mut bc)
        .await;

    // The real watcher delivers the mined solo close. A zero event timer
    // applies only after entry into channel_closing.
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let solo = ac.recv(deadline()).await.unwrap().message;
    assert_eq!(solo.channel, Some(channel));
    assert_eq!(solo.tag, "on_chain_tx");
    let Payload::OnChain {
        transaction,
        transaction_type,
        info,
    } = &solo.info
    else {
        panic!("expected a solo close")
    };
    assert_eq!(transaction_type, "channel_close_solo_tx");
    assert_eq!(info, "solo_closing");
    let closing = ac.recv(deadline()).await.unwrap().message;
    let timeout = ac.recv(deadline()).await.unwrap().message;
    let died = ac.recv(deadline()).await.unwrap().message;
    for report in [&closing, &timeout, &died] {
        assert_eq!(report.channel, Some(channel));
        assert_eq!(report.tag, "info");
    }
    assert_eq!(closing.info, Payload::Info("closing".into()));
    assert_eq!(timeout.info, Payload::Info("timeout".into()));
    assert_eq!(died.info, Payload::Died(ExitReason::Atom("normal".into())));

    let debug = ac.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, Some(channel));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing terminal history")
    };
    let (terminal, earlier) = entries.split_at(5);
    assert_eq!(earlier, prior.entries());
    let expected = [
        ("rpt", "info"),
        ("evt", "close"),
        ("rpt", "info"),
        ("rpt", "on_chain_tx"),
        ("rcv", "channel_closing"),
    ];
    for (row, pair) in terminal.iter().zip(expected) {
        assert_eq!((row.entry.operation.as_str(), row.entry.tag.as_str()), pair);
    }
    assert_eq!(terminal[0].entry.value.as_report(), Some(&timeout));
    assert_eq!(
        terminal[1].entry.value.as_ref(),
        &HistoryValue::Event(Event::CloseTimeout("channel_closing".into()))
    );
    assert_eq!(terminal[2].entry.value.as_report(), Some(&closing));
    assert_eq!(terminal[3].entry.value.as_report(), Some(&solo));
    assert!(matches!(
        terminal[4].entry.value.as_ref(),
        HistoryValue::ChannelChanged { channel_id, transaction: raw, .. }
            if *channel_id == channel && raw == transaction
    ));
    assert!(matches!(
        ac.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        a.finish(deadline()).await,
        Err(service::Error::EventTimeout(state)) if state == "channel_closing"
    ));
    b.stop();
    assert!(matches!(
        b.finish(deadline()).await,
        Err(service::Error::Stopped)
    ));
}
