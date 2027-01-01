// Native cached responder order through ACK. Returning an interrupted owner
// to cache and selecting its next peer are Rust lifecycle checks.
use super::*;
use ae_chain::repository::rollback::Target;
use ae_node::channels::{
    cache, history::Error as HistoryError, restore::Restored, watcher::Request,
};
use ae_types::Hash256;

#[derive(Clone, Copy)]
pub(in super::super) enum Mode {
    Stop,
    Anchor,
    Checkpoint,
}

async fn run(mode: Mode, count: u8) {
    super::super::run(super::super::Case::Reconnect(Case::AttachedReturn(
        mode, count,
    )))
    .await;
}

#[tokio::test]
async fn restored_attached_ack_rejects_detached_anchor() {
    run(Mode::Anchor, 3).await;
}

#[tokio::test]
async fn restored_attached_ack_rejects_detached_checkpoint() {
    run(Mode::Checkpoint, 3).await;
}

#[tokio::test]
async fn restored_attached_cache_return_finishes_the_old_peer_before_replacement() {
    run(Mode::Stop, 3).await;
}

#[tokio::test]
async fn restored_direct_ack_rejects_detached_anchor() {
    run(Mode::Anchor, 0).await;
}

#[tokio::test]
async fn restored_direct_ack_rejects_detached_checkpoint() {
    run(Mode::Checkpoint, 0).await;
}

#[tokio::test]
async fn restored_direct_ack_cache_return_retires_the_original_peer() {
    run(Mode::Stop, 0).await;
}

pub(super) struct Before {
    mode: Mode,
    count: u8,
    anchor: Hash256,
    funding: Hash256,
    id: cache::Id,
    state: Vec<u8>,
    initiator: [u8; 32],
    responder: [u8; 32],
}

impl Before {
    pub(super) fn new(recovered: &replay::Recovered, mode: Mode, count: u8) -> Self {
        Self {
            mode,
            count,
            anchor: recovered.anchor.tip,
            funding: recovered.restored.state.latest_signed().unwrap().1.hash(),
            id: recovered.restored.owner.id(),
            state: recovered
                .restored
                .state
                .serialize(Default::default())
                .unwrap(),
            initiator: recovered.channel.initiator.0,
            responder: recovered.channel.responder.0,
        }
    }

    async fn rollback(&self, handle: &node::Handle, database: &ae_storage::Database) {
        let mut watcher = handle.watch_channels(deadline()).await.unwrap();
        let checkpoint = watcher
            .register_checkpoint(self.id.channel, vec![Request::Watch], deadline())
            .await
            .unwrap();
        let created = database
            .view()
            .unwrap()
            .location(self.funding)
            .unwrap()
            .unwrap();
        let (target, keep) = match self.mode {
            Mode::Anchor => {
                assert_eq!(checkpoint.tip(), self.anchor);
                (Target::Micro(created), created)
            }
            Mode::Checkpoint => {
                assert_ne!(checkpoint.tip(), self.anchor);
                (Target::Key(self.anchor), self.anchor)
            }
            Mode::Stop => unreachable!(),
        };
        database.rollback(target, Default::default()).unwrap();
        let status = database.view().unwrap().status();
        assert_eq!(status.tip, Some(keep));
        assert!(status.revision > checkpoint.revision());
        assert_eq!(watcher.barrier(deadline()).await.unwrap(), status.revision);
        let view = database.view().unwrap();
        assert!(!view.is_canonical(checkpoint.tip()).unwrap());
        assert_eq!(
            view.is_canonical(self.anchor).unwrap(),
            matches!(self.mode, Mode::Checkpoint)
        );
        assert_eq!(view.location(self.funding).unwrap(), Some(created));
    }

    pub(super) async fn retire(
        &self,
        (handle, database): (&node::Handle, &ae_storage::Database),
        (budget, release): (&Budget, impl FnOnce()),
        mut running: owner::Running,
        client: &mut Receiver,
        (binding, raw): (Binding, &[u8]),
        mut peer: ae_channels::noise::connection::Connection,
    ) -> Restored {
        let full = 8 << 20;
        within(async {
            while budget.available().1 == full {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let held = budget.available().1;
        reports(client, raw).await;
        let mut release = Some(release);
        if matches!(self.mode, Mode::Stop) {
            running.stop();
        } else {
            // The signed report follows the first branch check. Keep the
            // owner running until the rollback is visible to the watcher.
            self.rollback(handle, database).await;
            assert_eq!(budget.available().1, held);
            release.take().unwrap()();
        }
        let owner::Outcome::Interrupted { session, error } =
            running.finish(deadline()).await.unwrap()
        else {
            panic!("a stopped or stale responder must not become live");
        };
        match self.mode {
            Mode::Stop => assert!(matches!(error, owner::Error::Stopped), "{error:?}"),
            Mode::Anchor => assert!(
                matches!(&error, owner::Error::Recovery(cause) if matches!(**cause,replay::Error::SnapshotChanged)),
                "{error:?}"
            ),
            Mode::Checkpoint => assert!(
                matches!(
                    error,
                    owner::Error::History(HistoryError::History(
                        ae_chain::channel::history::Error::SnapshotChanged
                    ))
                ),
                "{error:?}"
            ),
        }
        // A stale checkpoint must be rejected before building a live session.
        // Detecting it only in the later gap check would lose cache return.
        // A failed cache fetch must leave the same owner and history intact.
        let Err((mut session, owner::Error::Cache(cache::Error::Timeout))) =
            session.into_restored(Instant::now()).await
        else {
            panic!("an expired cache return must retain ownership");
        };
        let log = session.reports().unwrap().history(64, None, None);
        let mut expected = vec![
            "update",
            "info",
            "channel_reest_ack",
            "info",
            "channel_reestablish",
        ];
        // Every case logged one pre-attachment message. Only messages
        // accepted after the attachment are sent on this transport.
        expected.extend(std::iter::repeat_n(
            "inband_msg",
            usize::from(self.count) + 1,
        ));
        expected.push("info");
        assert_eq!(
            log.iter()
                .map(|row| row.entry.tag.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(log[2].entry.operation, "snd");
        drop(log);
        let mut returning = Box::pin(session.into_restored(deadline()));
        if let Some(release) = release {
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(returning.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert_eq!(budget.available().1, held);
            release();
        }
        let restored = returning
            .await
            .unwrap_or_else(|(_, error)| panic!("cache return: {error:?}"));
        for n in 0..self.count {
            let frame = peer.receive(deadline()).await.unwrap();
            assert!(matches!(frame.message().unwrap(),
                codec::Message::Inband { channel_id, from, to, info }
                if channel_id == binding.channel && from == self.responder && to == self.initiator && info == [n]));
        }
        let ack = peer.receive(deadline()).await.unwrap();
        assert!(
            matches!(ack.message().unwrap(),codec::Message::ChannelReestablishAck(body)
            if body.chain_hash == binding.chain && body.channel_id == binding.channel && body.tx == raw)
        );
        assert!(
            matches!(peer.receive(deadline()).await, Err(ae_channels::noise::connection::Error::Io(e))
            if e.kind() == std::io::ErrorKind::UnexpectedEof)
        );
        assert_eq!(restored.pending_inputs(), 0);
        assert!(restored.reports.history(64, None, None).is_empty());
        assert_eq!(restored.owner.id(), self.id);
        let fetched = restored.owner.fetch(deadline()).await.unwrap();
        assert!(Arc::ptr_eq(&restored.state, &fetched.state));
        assert_eq!(
            restored.state.serialize(Default::default()).unwrap(),
            self.state
        );
        assert!(
            restored
                .owner
                .authenticate(Token::from_bytes([33; 32]), deadline())
                .await
                .unwrap()
        );
        restored
    }

    pub(super) async fn replace(
        &self,
        handle: &node::Handle,
        (admission, budget, listener): (&Admission, &Budget, Listener),
        restored: Restored,
        mut client: Receiver,
        (binding, raw): (Binding, &[u8]),
    ) {
        assert!(matches!(
            handle
                .restore_channel(self.id, Token::from_bytes([33; 32]), deadline())
                .await,
            Err(cache::Error::AlreadyOwned)
        ));
        let mut recovery = handle
            .start_channel_recovery(restored, Default::default(), deadline())
            .unwrap();
        let replay::Outcome::Recovered(recovered) = recovery.finish(deadline()).await.unwrap()
        else {
            panic!("returned state must remain recoverable");
        };
        let address = listener.local_addr();
        let token = Token::from_bytes([34; 32]);
        let mut running = handle
            .start_channel_reconnect(
                recovered,
                Peer::Accept(listener),
                token.clone(),
                Default::default(),
                deadline(),
            )
            .unwrap();
        up(&mut client, &token).await;
        let mut peer = ae_channels::opening::reconnect::connect(
            address,
            binding,
            admission,
            budget.clone(),
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
        let body = codec::Reestablish {
            chain_hash: &binding.chain,
            channel_id: &binding.channel,
            tx: raw,
        };
        peer.sender()
            .try_send(&codec::Message::ChannelReestablish(body), deadline())
            .unwrap()
            .wait()
            .await
            .unwrap();
        {
            let first = peer.receive(deadline()).await.unwrap();
            assert!(
                matches!(first.message().unwrap(), codec::Message::ChannelReestablishAck(reply)
                if reply.chain_hash == binding.chain && reply.channel_id == binding.channel && reply.tx == raw)
            );
        }
        let mut session = connected(&mut running).await;
        reports(&mut client, raw).await;
        history::check(&mut session, "restart_responder", binding, raw);
        assert_eq!(session.reports().history(64, None, None).len(), 6);
        assert_eq!(session.cache().id(), self.id);
        assert!(
            session
                .cache()
                .authenticate(token, deadline())
                .await
                .unwrap()
        );
        assert_eq!(
            session.state().serialize(Default::default()).unwrap(),
            self.state
        );
        session.shutdown().await;
        failure::retired(&mut peer, &mut client).await;
        peer.shutdown().await;
    }
}
