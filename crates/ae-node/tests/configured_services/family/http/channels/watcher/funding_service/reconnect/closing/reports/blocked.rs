// A live closing responder must finish notifying the client while its
// generic error cast is still waiting for shared outbound byte credit.
use super::*;
use ae_node::channels::client::ExitReason;
use tokio::time::{Instant, timeout_at};

macro_rules! blocked {
    ($name:ident, $info:expr, $error:expr) => {
        #[tokio::test]
        async fn $name() {
            run(Arrival::Reports(Policy {
                request: Request::DistinctAccounts,
                delivery: Delivery::Blocked { info: $info },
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
        budget: &Budget,
        mut live: updates::Running,
        client: &mut Receiver,
        binding: Binding,
        raw: &[u8],
        mut peer: Connection,
    ) -> Result<(), &'static str> {
        // The first frame has already been postponed behind Settle. Leave
        // one byte to distinguish a queued reservation from a busy retry.
        let held = budget.hold_all_but_one_outgoing_credit();
        let until = Instant::now() + Duration::from_secs(5);
        let observed = timeout_at(until, async {
            let mut ticket = live
                .handle
                .abort_signature(Some(Tag::Settle), Code::Integer(42), until)
                .map_err(|_| "failed to submit Settle abort")?;
            if !matches!(ticket.wait(until).await, Ok(Reply::Done)) {
                return Err("Settle abort failed");
            }
            while budget.available().1 != 0 {
                tokio::task::yield_now().await;
            }
            let messages = self.notifications(client, binding, until).await?;
            if budget.available().1 != 0 {
                return Err("peer error reservation lost before debug");
            }
            Ok(messages)
        })
        .await;
        // Return credit even on a missing report. Drain the cast and join
        // the owner before surfacing the failure to the manager's caller.
        drop(held);
        let until = Instant::now() + Duration::from_secs(5);
        let frame = peer.receive(until).await;
        let eof = peer.receive(until).await;
        let exit = live.finish(until).await;
        if matches!(exit, Err(updates::Error::Timeout)) {
            live.stop();
            let _ = live.finish(deadline()).await;
        }
        let (report, rows) =
            observed.map_err(|_| "client delivery stalled behind peer credit")??;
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
        self.check_rejection(&rows, report, binding, raw, prefix);
        Ok(())
    }
}
