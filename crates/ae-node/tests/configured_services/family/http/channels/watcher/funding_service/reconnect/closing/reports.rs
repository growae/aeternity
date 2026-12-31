// aesc_fsm fa2a6d7. Signing, updates, peer traffic and terminal debug
// delivery remain independent of the info and error report flags.
use super::*;
use ae_node::channels::client::{Error as ClientError, Event, HistoryValue, Logged, Received};

#[cfg(feature = "test-support")]
#[path = "reports/blocked.rs"]
mod blocked;
#[cfg(feature = "test-support")]
#[path = "reports/queued.rs"]
mod queued;
#[cfg(feature = "test-support")]
pub(in super::super) use queued::Gate;

#[derive(Clone, Copy)]
enum Delivery {
    Live,
    Dead,
    #[cfg(feature = "test-support")]
    Blocked {
        info: bool,
        queued: bool,
    },
}

#[derive(Clone, Copy)]
enum Request {
    Current,
    SameAccount,
    DistinctAccounts,
}

#[derive(Clone, Copy)]
pub(in super::super::super) struct Policy {
    request: Request,
    delivery: Delivery,
    error: bool,
}

macro_rules! check {
    ($name:ident, $request:ident, $dead:expr, $error:expr) => {
        #[tokio::test]
        async fn $name() {
            run(Arrival::Reports(Policy {
                request: Request::$request,
                delivery: if $dead {
                    Delivery::Dead
                } else {
                    Delivery::Live
                },
                error: $error,
            }))
            .await;
        }
    };
}

check!(
    restored_attached_closing_info_off_live_current,
    Current,
    false,
    true
);
check!(
    restored_attached_closing_info_off_dead_current,
    Current,
    true,
    true
);
check!(
    restored_attached_closing_info_off_live_same,
    SameAccount,
    false,
    true
);
check!(
    restored_attached_closing_info_off_dead_same,
    SameAccount,
    true,
    true
);
check!(
    restored_attached_closing_info_off_live_same_muted,
    SameAccount,
    false,
    false
);
check!(
    restored_attached_closing_info_off_dead_same_muted,
    SameAccount,
    true,
    false
);
check!(
    restored_attached_closing_info_off_live_distinct,
    DistinctAccounts,
    false,
    true
);
check!(
    restored_attached_closing_info_off_dead_distinct,
    DistinctAccounts,
    true,
    true
);
check!(
    restored_attached_closing_info_off_live_distinct_muted,
    DistinctAccounts,
    false,
    false
);
check!(
    restored_attached_closing_info_off_dead_distinct_muted,
    DistinctAccounts,
    true,
    false
);

pub(super) async fn terminal(client: &mut Receiver, binding: Binding) -> Arc<[Logged]> {
    let debug = client.recv(deadline()).await.unwrap();
    assert_eq!(debug.message.channel, Some(binding.channel));
    assert_eq!(debug.message.tag, "debug");
    let Payload::Log(rows) = &debug.message.info else {
        panic!("expected debug without died")
    };
    assert!(matches!(
        client.recv(deadline()).await,
        Err(ClientError::Closed)
    ));
    rows.clone()
}

impl Policy {
    #[cfg(feature = "test-support")]
    pub(in super::super) fn queued(self) -> bool {
        matches!(self.delivery, Delivery::Blocked { queued: true, .. })
    }

    pub(super) fn info(self) -> bool {
        #[cfg(feature = "test-support")]
        if let Delivery::Blocked { info, .. } = self.delivery {
            return info;
        }
        false
    }

    pub(super) fn error(self) -> bool {
        self.error
    }

    pub(in super::super) fn candidate(self, binding: Binding) -> Option<Vec<u8>> {
        match self.request {
            Request::Current => None,
            Request::SameAccount => Some(candidate(binding, false)),
            Request::DistinctAccounts => Some(candidate(binding, true)),
        }
    }

    fn reason(self) -> Option<&'static str> {
        match self.request {
            Request::Current => None,
            Request::SameAccount => Some("not_mutually_signed"),
            Request::DistinctAccounts => Some("not_latest_state"),
        }
    }

    fn check_rejection(
        self,
        rows: &[Logged],
        report: Option<Received>,
        binding: Binding,
        raw: &[u8],
        prefix: &[&str],
    ) {
        let reason = self.reason().unwrap();
        let close = usize::from(self.error);
        assert_eq!(rows.len(), prefix.len() + close + 1);
        if let Some(report) = report {
            let row = &rows[0].entry;
            assert_eq!((row.operation.as_str(), row.tag.as_str()), ("rpt", "error"));
            assert_eq!(row.value.as_report(), Some(&report.message));
        }
        let row = &rows[close].entry;
        assert_eq!((row.operation.as_str(), row.tag.as_str()), ("evt", "close"));
        assert_eq!(
            row.value.as_ref(),
            &HistoryValue::Event(Event::CloseError(reason.into()))
        );
        assert_eq!(reopen::timeline(&rows[close + 1..], binding, raw), prefix);
    }

    pub(in super::super) async fn finish(
        self,
        budget: &Budget,
        mut live: updates::Running,
        client: &mut Receiver,
        (binding, raw): (Binding, &[u8]),
        peer: Connection,
        #[cfg(feature = "test-support")] queued: Option<Gate>,
    ) -> Result<(), &'static str> {
        assert_eq!(budget.available().1, 8 << 20);
        #[cfg(feature = "test-support")]
        if let Delivery::Blocked { .. } = self.delivery {
            assert_eq!(queued.is_some(), self.queued());
            return Box::pin(self.blocked((budget, queued), live, client, binding, raw, peer))
                .await;
        }
        let mut peer = Some(peer);
        if matches!(self.delivery, Delivery::Dead) {
            drop(peer.take());
            reopen::lost(&live, false).await;
        }
        abort(&live.handle, Tag::Settle).await;
        let mut prefix = vec!["close_solo", "update", "settle"];
        if matches!(self.delivery, Delivery::Dead) {
            prefix.push("disconnect");
        }
        if let Some(reason) = self.reason() {
            let report = if self.error {
                let msg = client.recv(deadline()).await.unwrap();
                assert_eq!(msg.message.channel, Some(binding.channel));
                assert_eq!(msg.message.tag, "error");
                assert_eq!(msg.message.info, Payload::Info(reason.into()));
                Some(msg)
            } else {
                None
            };
            if let Some(peer) = &mut peer {
                let frame = peer.receive(deadline()).await.unwrap();
                let mut bytes = vec![0x61];
                bytes.extend(binding.channel);
                bytes.extend((reason.len() as u16).to_be_bytes());
                bytes.extend(reason.as_bytes());
                assert_eq!(frame.bytes(), bytes);
            }
            assert!(matches!(
                live.finish(deadline()).await,
                Err(updates::Error::ProtocolError)
            ));
            // Neither a successful receive nor the generic peer error is
            // logged. If enabled, the client report follows evt/close.
            let rows = terminal(client, binding).await;
            self.check_rejection(&rows, report, binding, raw, &prefix);
        } else {
            if let Some(peer) = &mut peer {
                let frame = peer.receive(deadline()).await.unwrap();
                check_ack(frame.message().unwrap(), binding, raw);
            }
            let history = reopen::snapshot(&live.handle).await;
            assert_eq!(live.handle.status().phase, Phase::Closing);
            assert!(live.handle.status().peer_connected);
            prefix.extend(["request", "ack"]);
            assert_eq!(reopen::timeline(history.entries(), binding, raw), prefix);
            live.stop();
            assert!(matches!(
                live.finish(deadline()).await,
                Err(updates::Error::Stopped)
            ));
            let rows = terminal(client, binding).await;
            assert_eq!(rows.as_ref(), history.entries());
        }
        if let Some(peer) = &mut peer {
            assert!(matches!(
                peer.receive(deadline()).await,
                Err(ae_channels::noise::connection::Error::Io(_))
            ));
        }
        Ok(())
    }
}
