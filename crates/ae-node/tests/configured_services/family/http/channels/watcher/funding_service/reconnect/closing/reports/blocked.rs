// A live closing responder must finish notifying the client while its
// generic error or an earlier in-band cast is blocked.
use super::*;
use ae_node::channels::client::ExitReason;
use tokio::time::{Instant, timeout_at};

macro_rules! blocked {
    ($name:ident, $info:expr, $error:expr) => {
        blocked!($name, $info, $error, false);
    };
    ($name:ident, $info:expr, $error:expr, $queued:expr) => {
        #[tokio::test]
        async fn $name() {
            run(Arrival::Reports(Policy {
                request: Request::DistinctAccounts,
                delivery: Delivery::Blocked {
                    info: $info,
                    queued: $queued,
                },
                error: $error,
            }))
            .await;
        }
    };
}

blocked!(
    restored_attached_closing_blocked_info_off_error_on,
    false,
    true
);
blocked!(
    restored_attached_closing_blocked_info_off_error_off,
    false,
    false
);
blocked!(
    restored_attached_closing_blocked_info_on_error_on,
    true,
    true
);
blocked!(
    restored_attached_closing_blocked_info_on_error_off,
    true,
    false
);

blocked!(
    restored_attached_closing_queued_info_off_error_on,
    false,
    true,
    true
);
blocked!(
    restored_attached_closing_queued_info_off_error_off,
    false,
    false,
    true
);
blocked!(
    restored_attached_closing_queued_info_on_error_on,
    true,
    true,
    true
);
blocked!(
    restored_attached_closing_queued_info_on_error_off,
    true,
    false,
    true
);

const REASON: &str = "not_latest_state";

impl Policy {
    async fn notifications(
        self,
        client: &mut Receiver,
        binding: Binding,
        until: Instant,
    ) -> Result<(Option<Received>, Arc<[Logged]>), &'static str> {
        let mut expected = Vec::new();
        if self.info() {
            expected.push(("info", Payload::Info("aborted_update".into())));
        }
        if self.error() {
            expected.push(("error", Payload::Info(REASON.into())));
        }
        if self.info() {
            expected.push(("info", Payload::Died(ExitReason::Error(REASON.into()))));
        }
        let mut report = None;
        for (tag, payload) in expected {
            let received = client
                .recv(until)
                .await
                .map_err(|_| "client report missing while peer error was blocked")?;
            let message = &received.message;
            if message.channel != Some(binding.channel)
                || message.tag != tag
                || message.info != payload
            {
                return Err("wrong client report while peer error was blocked");
            }
            if tag == "error" {
                report = Some(received);
            }
        }
        let debug = client
            .recv(until)
            .await
            .map_err(|_| "debug missing while peer error was blocked")?;
        let Payload::Log(rows) = &debug.message.info else {
            return Err("expected debug immediately after enabled client reports");
        };
        if debug.message.tag != "debug" || debug.message.channel != Some(binding.channel) {
            return Err("wrong debug envelope");
        }
        Ok((report, rows.clone()))
    }

    pub(super) async fn blocked(
        self,
        (budget, queued): (&Budget, Option<Gate>),
        mut live: updates::Running,
        client: &mut Receiver,
        binding: Binding,
        raw: &[u8],
        mut peer: Connection,
    ) -> Result<(), &'static str> {
        // The routed request is postponed behind Settle. Either park the
        // real driver with two free slots, or leave one byte of credit to
        // distinguish a queued reservation from a busy retry.
        let parked = match queued {
            Some(gate) => Some(gate.park().await),
            None => None,
        };
        let held = parked
            .is_none()
            .then(|| budget.hold_all_but_one_outgoing_credit());
        let until = Instant::now() + Duration::from_secs(5);
        let observed = timeout_at(until, async {
            if parked.is_some() {
                let available = budget.available().1;
                let mut message = live
                    .handle
                    .message(
                        None,
                        Arc::from(payer().public_key().as_ref()),
                        Arc::from([10u8]),
                        until,
                    )
                    .map_err(|_| "failed to submit earlier in-band message")?;
                if !matches!(message.wait(until).await, Ok(Reply::Done)) {
                    return Err("in-band message not accepted while awaiting Settle");
                }
                while budget.available().1 >= available {
                    tokio::task::yield_now().await;
                }
            }
            let before_error = budget.available().1;
            let mut ticket = live
                .handle
                .abort_signature(Some(Tag::Settle), Code::Integer(42), until)
                .map_err(|_| "failed to submit Settle abort")?;
            if !matches!(ticket.wait(until).await, Ok(Reply::Done)) {
                return Err("Settle abort failed");
            }
            while budget.available().1 >= before_error {
                tokio::task::yield_now().await;
            }
            let reserved = budget.available().1;
            let messages = self.notifications(client, binding, until).await?;
            if budget.available().1 != reserved {
                return Err("peer reservation lost before debug");
            }
            if parked.is_some() {
                tokio::select! {
                    biased;
                    _ = live.finish(until) => return Err("owner finished with both casts pending"),
                    () = std::future::ready(()) => (),
                }
            }
            Ok(messages)
        })
        .await;
        // Release either gate even on a missing report. Drain the casts
        // and join the owner before surfacing any failure.
        drop(held);
        if let Some(gate) = parked {
            gate.release();
        }
        let until = Instant::now() + Duration::from_secs(5);
        let prior = if self.queued() {
            Some(peer.receive(until).await)
        } else {
            None
        };
        let frame = peer.receive(until).await;
        let eof = peer.receive(until).await;
        let exit = live.finish(until).await;
        if matches!(exit, Err(updates::Error::Timeout)) {
            live.stop();
            let _ = live.finish(deadline()).await;
        }
        let (report, rows) = observed.map_err(|_| "delivery stalled behind blocked peer")??;
        let mut expected = vec![0x61];
        expected.extend(binding.channel);
        expected.extend((REASON.len() as u16).to_be_bytes());
        expected.extend(REASON.as_bytes());
        if frame.map_err(|_| "missing peer error")?.bytes() != expected {
            return Err("unexpected peer error bytes");
        }
        if !matches!(eof, Err(ae_channels::noise::connection::Error::Io(e))
            if e.kind() == std::io::ErrorKind::UnexpectedEof)
        {
            return Err("expected EOF immediately after the sole peer error");
        }
        if !matches!(exit, Err(updates::Error::ProtocolError)) {
            return Err("expected ProtocolError after the peer write");
        }
        if !matches!(client.recv(until).await, Err(ClientError::Closed)) {
            return Err("client mailbox did not end with debug");
        }

        // The snapshot is newest first. Neither died nor debug is logged.
        let prefix: &[&str] = if self.info() {
            &[
                "fsm_up",
                "close_solo",
                "aborted_update",
                "closing",
                "update",
                "settle",
                "aborted_update",
            ]
        } else {
            &["close_solo", "update", "settle"]
        };
        let mut history = rows.to_vec();
        if let Some(prior) = prior {
            let prior = prior.map_err(|_| "missing earlier in-band message")?;
            let mut bytes = vec![0x60];
            bytes.extend(binding.channel);
            bytes.extend_from_slice(responder().public_key().as_ref());
            bytes.extend_from_slice(payer().public_key().as_ref());
            bytes.extend([0, 1, 10]);
            if prior.bytes() != bytes {
                return Err("expected in-band 10 before the generic error");
            }
            // The earlier send follows the Settle request, preceding any
            // aborted_update and the close event in chronological order.
            let index = usize::from(self.error()) + 1 + usize::from(self.info());
            let row = &history.get(index).ok_or("missing in-band history")?.entry;
            if (row.operation.as_str(), row.tag.as_str()) != ("snd", "inband_msg")
                || !matches!(row.value.as_ref(), HistoryValue::Peer(msg)
                    if msg.encoded().is_ok_and(|encoded| encoded == bytes))
            {
                return Err("wrong in-band send in terminal history");
            }
            history.remove(index);
        }
        self.check_rejection(&history, report, binding, raw, prefix);
        Ok(())
    }
}
