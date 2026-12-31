// aesc_fsm fa2a6d7. A closing disconnect keeps the logical peer flag.
// A later settle abort can enter open without changing that flag.
use super::*;
use ae_chain::repository::rollback::Target;
use ae_node::channels::client::{Event, HistorySnapshot, HistoryValue};

#[derive(Clone, Copy, PartialEq, Eq)]
enum First {
    // The router owns an accepted transfer. No request has arrived yet.
    Held,
    Validated,
    // The first frame arrives during Settle and outlives its session.
    Postponed,
}

#[derive(Clone, Copy)]
pub(in super::super::super) struct Scenario {
    first: First,
    delayed: bool,
    muted: bool,
    info: bool,
}

macro_rules! check {
    ($name:ident, $first:ident, $delayed:expr, $muted:expr) => {
        check!($name, $first, $delayed, $muted, true);
    };
    ($name:ident, $first:ident, $delayed:expr, $muted:expr, $info:expr) => {
        #[tokio::test]
        async fn $name() {
            run(Arrival::Reopen(Scenario {
                first: First::$first,
                delayed: $delayed,
                muted: $muted,
                info: $info,
            }))
            .await;
        }
    };
}

check!(
    restored_attached_closing_reopen_accepts_when_unvalidated,
    Held,
    false,
    false
);
check!(
    restored_attached_closing_reopen_accepts_delayed_when_unvalidated_muted,
    Held,
    true,
    true
);
check!(
    restored_attached_closing_reopen_rejects_after_disconnect,
    Validated,
    false,
    false
);
check!(
    restored_attached_closing_reopen_rejects_delayed_after_disconnect_muted,
    Validated,
    true,
    true
);
check!(
    restored_attached_closing_reopen_rejects_after_postponed_dead_request,
    Postponed,
    false,
    false
);
check!(
    restored_attached_closing_reopen_rejects_delayed_after_postponed_dead_request_muted,
    Postponed,
    true,
    true
);

check!(
    restored_attached_closing_info_off_reopen_held,
    Held,
    false,
    false,
    false
);
check!(
    restored_attached_closing_info_off_reopen_validated,
    Validated,
    false,
    false,
    false
);
check!(
    restored_attached_closing_info_off_reopen_postponed,
    Postponed,
    false,
    false,
    false
);

pub(in super::super) struct Probe<'a> {
    database: &'a ae_storage::Database,
    before_close: Target,
    scenario: Scenario,
}

impl Scenario {
    pub(super) fn info(self) -> bool {
        self.info
    }
    pub(super) fn muted(self) -> bool {
        self.muted
    }

    pub(in super::super) fn prepare(self, database: &ae_storage::Database) -> Probe<'_> {
        use ae_codec::headers::Header;
        let view = database.view().unwrap();
        let tip = view.status().tip.unwrap();
        let before_close = match view.require_header(tip).unwrap() {
            Header::Key(_) => Target::Key(tip),
            Header::Micro(_) => Target::Micro(tip),
        };
        Probe {
            database,
            before_close,
            scenario: self,
        }
    }
}

impl Scenario {
    async fn expect_info(self, client: &mut Receiver, name: &str) {
        if !self.info {
            return;
        }
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(name.into())
        );
    }

    async fn cancel_settle(self, commands: &Commands, client: &mut Receiver) {
        abort(commands, Tag::Settle).await;
        self.expect_info(client, "aborted_update").await;
    }
}

pub(super) async fn snapshot(commands: &Commands) -> HistorySnapshot {
    let Reply::History(rows) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing history")
    };
    rows
}

pub(super) async fn lost(live: &updates::Running, validated: bool) {
    within(async {
        loop {
            let rows = snapshot(&live.handle).await;
            if rows.entries().iter().any(|row| {
                matches!(
                    row.entry.value.as_ref(),
                    HistoryValue::Event(Event::PeerDisconnected)
                )
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let status = live.handle.status();
    assert_eq!(
        status.phase,
        if validated {
            Phase::Closing
        } else {
            Phase::AwaitingSignature
        }
    );
    assert_eq!(status.peer_connected, validated);
}

impl Probe<'_> {
    pub(in super::super) async fn finish(
        self,
        mut live: updates::Running,
        client: &mut Receiver,
        raw: &[u8],
        direct: Direct,
        mut peer: Connection,
        route: impl std::future::Future<Output = Result<(), ae_channels::routing::Error>>,
    ) {
        let Scenario {
            first,
            delayed,
            muted,
            info,
        } = self.scenario;
        let binding = direct.local.binding();
        let commands = &live.handle;
        let mut route = Some(route);
        assert!(!commands.status().peer_connected);
        if first == First::Postponed {
            settle(commands, client).await;
        }
        if first != First::Held {
            route.take().unwrap().await.unwrap();
            if first == First::Validated {
                self.scenario
                    .expect_info(client, "channel_reestablished")
                    .await;
                let ack = peer.receive(deadline()).await.unwrap();
                check_ack(ack.message().unwrap(), binding, raw);
            }
        }
        drop(peer);
        if first != First::Held {
            // The transferred first frame always precedes EOF. While signing,
            // disconnect is handled immediately and the request is postponed.
            lost(&live, first == First::Validated).await;
            if first == First::Postponed {
                self.scenario.cancel_settle(commands, client).await;
                self.scenario
                    .expect_info(client, "channel_reestablished")
                    .await;
            }
        }
        let connected = first != First::Held;
        settle(commands, client).await;
        assert_eq!(commands.status().peer_connected, connected);
        let mut direct = Some(direct);
        let mut attached = None;
        if delayed {
            let (candidate, mut ticket) = direct.take().unwrap().attach(&live);
            // History is a FIFO barrier on the same command handle.
            let _ = snapshot(commands).await;
            tokio::select! {
                biased;
                reply = ticket.wait(deadline()) => panic!("attach answered during signing: {reply:?}"),
                () = std::future::ready(()) => (),
            }
            attached = Some((candidate, ticket));
        }

        // Rewind exactly the independently mined CloseSolo. The pending
        // Settle was prepared against closing. Abort must query afresh.
        self.database
            .rollback(self.before_close, Default::default())
            .unwrap();
        self.scenario.cancel_settle(commands, client).await;
        self.scenario.expect_info(client, "open").await;
        let (mut candidate, mut ticket) = attached.unwrap_or_else(|| direct.unwrap().attach(&live));
        let result = ticket.wait(deadline()).await;
        if connected {
            assert!(
                matches!(result, Err(updates::CommandError::UnknownRequest)),
                "{result:?}"
            );
            send_message(commands, 12).await;
            assert!(matches!(
                candidate.receive(deadline()).await,
                Err(ae_channels::opening::Error::Closed)
            ));
        } else {
            assert!(matches!(result, Ok(Reply::Done)), "{result:?}");
            assert_eq!(
                route.take().unwrap().await,
                Err(ae_channels::routing::Error::Closed)
            );
            self.scenario
                .expect_info(client, "channel_reestablished")
                .await;
            let ack = candidate.receive(deadline()).await.unwrap();
            check_ack(ack.message().unwrap(), binding, raw);
            self.scenario.expect_info(client, "open").await;
            if !muted {
                assert_eq!(
                    client.recv(deadline()).await.unwrap().message.info,
                    Payload::Signed(raw.into())
                );
            }
        }
        let rows = snapshot(commands).await;
        assert_eq!(commands.status().phase, Phase::Open);
        assert!(commands.status().peer_connected);
        self.scenario.history(&rows, binding, raw);
        live.stop();
        assert!(matches!(
            live.finish(deadline()).await,
            Err(updates::Error::Stopped)
        ));
        if info {
            assert!(matches!(
                client.recv(deadline()).await.unwrap().message.info,
                Payload::Died(_)
            ));
        } else {
            let terminal = reports::terminal(client, binding).await;
            assert_eq!(terminal.as_ref(), rows.entries());
        }
        if !connected {
            assert!(matches!(
                candidate.receive(deadline()).await,
                Err(ae_channels::opening::Error::Closed)
            ));
        }
        candidate.shutdown().await;
    }
}

impl Scenario {
    fn history(self, rows: &HistorySnapshot, binding: Binding, raw: &[u8]) {
        let mut expected = vec!["fsm_up", "close_solo", "aborted_update", "closing"];
        if !self.muted {
            expected.push("update");
        }
        let handshake = ["request", "channel_reestablished", "ack"];
        match self.first {
            First::Held => (),
            First::Validated => {
                expected.extend(handshake);
                expected.push("disconnect");
            }
            First::Postponed => {
                expected.extend(["settle", "disconnect", "aborted_update"]);
                expected.extend(handshake);
            }
        }
        expected.extend(["settle", "aborted_update", "open"]);
        if self.first == First::Held {
            expected.extend(handshake);
            expected.push("open");
            if !self.muted {
                expected.push("update");
            }
        } else {
            expected.push("message");
        }

        if !self.info {
            expected.retain(|tag| {
                !matches!(
                    *tag,
                    "fsm_up" | "closing" | "open" | "aborted_update" | "channel_reestablished"
                )
            });
        }
        assert_eq!(timeline(rows.entries(), binding, raw), expected);
    }
}

pub(super) fn timeline<'a>(
    entries: &'a [ae_node::channels::client::Logged],
    binding: Binding,
    raw: &[u8],
) -> Vec<&'a str> {
    entries
        .iter()
        .rev()
        .map(|row| {
            let entry = &row.entry;
            match (
                entry.operation.as_str(),
                entry.tag.as_str(),
                entry.value.as_ref(),
            ) {
                ("req", "sign", HistoryValue::Report(report)) => match &report.info {
                    Payload::Sign(req) if req.tag == Tag::Settle => "settle",
                    Payload::Sign(req) if req.tag == Tag::CloseSolo => "close_solo",
                    _ => panic!("unexpected signing request {report:?}"),
                },
                ("rpt", "info", HistoryValue::Report(report)) => match &report.info {
                    Payload::FsmUp(_) => "fsm_up",
                    Payload::Info(info) => info.as_str(),
                    _ => panic!("unexpected info {report:?}"),
                },
                ("rpt", "update", HistoryValue::Report(report)) => {
                    assert_eq!(report.info, Payload::Signed(raw.into()));
                    "update"
                }
                ("rcv", "disconnect", HistoryValue::Event(Event::PeerDisconnected)) => "disconnect",
                ("rcv", "channel_reestablish", HistoryValue::Peer(peer)) => {
                    let codec::Message::ChannelReestablish(msg) = peer.message().unwrap() else {
                        panic!("request")
                    };
                    assert_eq!(msg.chain_hash, binding.chain);
                    assert_eq!(msg.channel_id, binding.channel);
                    assert_eq!(msg.tx, raw);
                    "request"
                }
                ("snd", "channel_reest_ack", HistoryValue::Peer(peer)) => {
                    check_ack(peer.message().unwrap(), binding, raw);
                    "ack"
                }
                ("snd", "inband_msg", HistoryValue::Peer(peer)) => {
                    check_message(peer.message().unwrap(), binding, 12);
                    "message"
                }
                row => panic!("unexpected history row {row:?}"),
            }
        })
        .collect()
}
