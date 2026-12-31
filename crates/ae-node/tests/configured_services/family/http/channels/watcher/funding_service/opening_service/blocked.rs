use super::*;
use ae_channels::{codec, noise::Role};
use ae_node::channels::{
    client::{self, ExitReason},
    funding_service::Running,
};

#[tokio::test]
async fn owned_opening_rejected_accept_reports_before_peer_credit() {
    reject_with_pressure(true).await;
}

#[tokio::test]
async fn owned_opening_rejected_accept_with_error_muted_still_sends_peer_error() {
    reject_with_pressure(false).await;
}

async fn reject_with_pressure(report_error: bool) {
    let case = super::super::Case::Opening(super::Case::Rejected(
        Rejection::BlockedAcceptChain,
        true,
        true,
        report_error,
    ));
    // The peer needs independent credit to deliver channel_accept.
    boxed_case(|| super::super::run_inner(case, Some(Role::Initiator))).await;
}

pub(super) struct Pending {
    pub service: Running,
    pub client: Receiver,
    pub peer: opening::Pending,
    pub sent: Vec<u8>,
    pub budget: Budget,
}

impl Pending {
    pub(super) async fn check(
        self,
        node: &ae_node::runtime::Handle,
        wrong_hash: [u8; 32],
        report_error: bool,
    ) {
        let Self {
            mut service,
            mut client,
            mut peer,
            sent,
            budget,
        } = self;
        let startup = client.recv(deadline()).await.unwrap().message;
        assert_eq!(startup.channel, None);
        assert_eq!(startup.tag, "info");
        assert!(matches!(startup.info, Payload::FsmUp(_)));
        let temporary = [9; 32];
        assert_eq!(peer.temporary_id(), Some(temporary));
        let sender = peer.sender();
        let codec::Message::ChannelAccept(mut accept) = peer.accept().unwrap() else {
            panic!("channel_accept")
        };
        assert_eq!(accept.temporary_channel_id, &temporary);
        assert_ne!(accept.chain_hash, &wrong_hash);
        accept.chain_hash = &wrong_hash;

        // The peer already received the original open. Wait for its writer
        // permit to return before observing credit reserved by the error.
        within(async {
            while budget.available().1 != 8 << 20 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let held = budget.hold_all_but_one_outgoing_credit();
        assert_eq!(budget.available().1, 1);
        sender
            .try_send(&codec::Message::ChannelAccept(accept), deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();

        let count = 2 + usize::from(report_error);
        let mut reports = Vec::with_capacity(count);
        let until = Instant::now() + Duration::from_secs(3);
        let timely = tokio::time::timeout_at(until, async {
            // Even when the error report is muted, the writer must queue
            // the complete frame and wait for the remaining byte credit.
            while budget.available().1 != 0 {
                tokio::task::yield_now().await;
            }
            while reports.len() < count {
                let Ok(report) = client.recv(until).await else {
                    return false;
                };
                reports.push(report);
            }
            budget.available().1 == 0 && sender.is_running()
        })
        .await
        .unwrap_or(false);
        let early = reports.len();
        // Allow a failing implementation to finish the write before
        // asserting the number of reports delivered under pressure.
        drop(held);
        let reason = "chain_hash_mismatch";
        let expected = codec::Message::Error(codec::Data {
            channel_id: &temporary,
            data: reason.as_bytes(),
        })
        .encode(Default::default())
        .unwrap();
        let frame = tokio::time::timeout_at(deadline(), peer.receive())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frame.bytes(), expected.as_slice());
        drop(frame);
        assert!(matches!(
            service.finish(deadline()).await,
            Err(Error::Opening(opening::Error::ChainHashMismatch))
        ));
        assert!(
            node.channel_by_role(temporary, Role::Initiator)
                .unwrap()
                .is_none()
        );
        while reports.len() < count {
            reports.push(client.recv(deadline()).await.unwrap());
        }
        // The temporary ID addresses the peer only. No account/channel
        // registration or bound client report precedes a valid accept.
        for report in &reports {
            assert_eq!(report.message.channel, None);
        }
        let close = usize::from(report_error);
        if report_error {
            assert_eq!(reports[0].message.tag, "error");
            assert_eq!(reports[0].message.info, Payload::Info(reason.into()));
        }
        assert_eq!(reports[close].message.tag, "info");
        assert_eq!(
            reports[close].message.info,
            Payload::Died(ExitReason::Error(reason.into()))
        );
        assert_eq!(reports[close + 1].message.tag, "debug");
        let Payload::Log(entries) = &reports[close + 1].message.info else {
            panic!("missing opening rejection history")
        };
        // The rejected accept, generic peer error, died and debug are absent.
        assert_eq!(entries.len(), close + 3);
        if report_error {
            let error = &entries[0].entry;
            assert_eq!(error.operation, "rpt");
            assert_eq!(error.tag, "error");
            assert_eq!(error.value.as_report(), Some(&reports[0].message));
        }
        let event = &entries[close].entry;
        assert_eq!(event.operation, "evt");
        assert_eq!(event.tag, "close");
        assert_eq!(
            event.value.as_ref(),
            &HistoryValue::Event(client::Event::CloseError(reason.into()))
        );
        let open = &entries[close + 1].entry;
        assert_eq!(open.operation, "snd");
        assert_eq!(open.tag, "channel_open");
        let HistoryValue::Peer(original) = open.value.as_ref() else {
            panic!("missing sent channel_open")
        };
        assert_eq!(original.encoded().unwrap(), sent);
        let first = &entries[close + 2].entry;
        assert_eq!(first.operation, "rpt");
        assert_eq!(first.tag, "info");
        assert_eq!(first.value.as_report(), Some(&startup));
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        assert!(
            tokio::time::timeout_at(deadline(), peer.receive())
                .await
                .unwrap()
                .is_none()
        );
        peer.shutdown().await;
        assert!(!sender.is_running());
        within(async {
            while budget.available() != (8 << 20, 8 << 20) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            timely,
            "received {early} of {count} local reports before peer credit release"
        );
    }
}
