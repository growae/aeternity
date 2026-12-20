use super::*;
use crate::family::http::channels::watcher::mine;
use ae_channels::{codec::Message, inband, mutual};
use ae_execution::channels::state::Signed;
use ae_node::channels::{
    client::{HistoryQuery, HistorySnapshot, HistoryValue, Logged},
    startup::fresh::Started,
    update_service::{CommandError, Commands, Reply, Ticket},
    update_session,
    updates::Block,
};
use futures_util::FutureExt;

type Address = [u8; 32];

#[derive(Clone, Copy)]
struct Policy {
    forwarding: bool,
    report: bool,
}

struct Owner {
    local: Started,
    account: Address,
    channel: Address,
    create: Arc<Signed>,
    policy: Policy,
}

async fn fund(
    node: &node::Handle,
    settings: &Settings,
    network: &ae_protocol::NetworkProfile,
    keys: [&Ed25519SecretKey; 2],
    policy: Policy,
) -> [Owner; 2] {
    let [a, b] = keys.map(|key| api::encode(ApiType::AccountPubkey, key.public_key().as_ref()));
    let leases = Arc::new(AtomicUsize::new(0));
    let start = async |role: &str, port: u16| {
        let query = params(&format!(
            "protocol=json-rpc&role={role}&host=127.0.0.1&port={port}&initiator_id={a}&responder_id={b}&lock_period=5&channel_reserve=2&initiator_amount=1000000000000000&responder_amount=2000000000000000&push_amount=10&minimum_depth_strategy=plain&minimum_depth=1&fee=100000000000000&log_keep=64&keep_running=false&msg_forwarding={}&report_message={}",
            policy.forwarding, policy.report
        ));
        node.prepare_channel_startup(&query, || accepted(&leases), deadline())
            .await
            .unwrap()
            .start_fresh(settings, deadline())
            .await
            .unwrap()
    };
    let mut right = start("responder", 0).await;
    let mut left = start("initiator", right.local_addr.unwrap().port()).await;
    let approve = async |side: &mut Started, tag, participants: usize| {
        let request = signature(&mut side.client, tag).await;
        let tx = request.signed().transaction().clone();
        let mut bytes = network.signing_prefix(false);
        bytes.extend(tx.encode());
        let signatures = keys[..participants]
            .iter()
            .map(|key| key.sign(&bytes))
            .collect();
        let signed = Signed::new(tx, signatures);
        side.actor
            .handle()
            .commands()
            .submit_signature(tag, signed.clone(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        signed
    };
    approve(&mut left, Tag::Create, 1).await;
    let create = Arc::new(approve(&mut right, Tag::FundingCreated, 2).await);
    let channel = ae_execution::channels::channel_key(&create).unwrap();
    let owner = |local, i: usize| Owner {
        local,
        account: keys[i].public_key().0,
        channel,
        create: create.clone(),
        policy,
    };
    let mut pair = [owner(left, 0), owner(right, 1)];
    for (side, expected) in pair.iter_mut().zip(["funding_signed", "funding_created"]) {
        loop {
            let report = side.local.client.recv(deadline()).await.unwrap().message;
            if let Payload::OnChain {
                transaction, info, ..
            } = &report.info
            {
                assert_eq!(report.channel, Some(channel));
                assert_eq!(info, expected);
                assert_eq!(transaction.as_ref(), create.encode());
                break;
            }
            assert!(!matches!(report.info, Payload::Died(_)));
        }
    }
    pair
}

impl Owner {
    fn commands(&self) -> &Commands {
        self.local.actor.handle().commands()
    }

    async fn history(&self, tags: &[&str]) -> HistorySnapshot {
        let tags = (!tags.is_empty()).then(|| tags.iter().map(|s| s.to_string()).collect());
        let query = HistoryQuery::new(64, None, tags).unwrap();
        let Reply::History(log) = self
            .commands()
            .history(query, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("missing history")
        };
        log
    }

    async fn receive(&mut self, expected: Payload) {
        let report = self.local.client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.channel, Some(self.channel));
        assert_eq!(report.info, expected);
    }

    async fn lock(&mut self) {
        let reply = self
            .commands()
            .assume_minimum_depth(self.create.hash(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        assert!(matches!(reply, Reply::Done));
        self.receive(Payload::Info("own_funding_locked".into()))
            .await;
    }

    fn shutdown(&self) -> Ticket {
        self.commands()
            .mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
            .unwrap()
    }

    async fn pending_shutdown(&self) -> Ticket {
        let mut ticket = self.shutdown();
        // The history command passes the postponed call on this same mailbox.
        let _ = self.history(&[]).await;
        assert!(ticket.wait(deadline()).now_or_never().is_none());
        ticket
    }

    async fn signed_wait(&mut self) {
        let mut deferred = self.pending_shutdown().await;
        self.lock().await;
        assert!(matches!(
            deferred.wait(deadline()).await,
            Err(CommandError::UnknownRequest)
        ));
        let log = self.history(&[]).await;
        let lock = &log.entries()[0].entry;
        assert_eq!(lock.operation, "snd");
        assert!(matches!(lock.value.as_ref(), HistoryValue::Peer(peer)
            if matches!(peer.message().unwrap(), Message::FundingLocked { channel_id, .. }
                if channel_id == self.channel.as_slice())));
        assert!(matches!(
            self.shutdown().wait(deadline()).await,
            Err(CommandError::UnknownRequest)
        ));
        assert_eq!(self.history(&[]).await.entries(), log.entries());
    }

    async fn opened(&mut self) {
        for event in ["funding_locked", "open"] {
            self.receive(Payload::Info(event.into())).await;
        }
        self.receive(Payload::Signed(self.create.encode().into()))
            .await;
        let locks = self.history(&["funding_locked"]).await;
        let order: Vec<_> = locks
            .entries()
            .iter()
            .map(|row| row.entry.operation.as_str())
            .collect();
        assert_eq!(order, ["rcv", "snd"]);
    }

    async fn signing_shutdown(&mut self, mut ticket: Ticket) {
        let Reply::Prepared(prepared) = ticket.wait(deadline()).await.unwrap() else {
            panic!("missing close proposal")
        };
        assert_eq!(prepared.request.tag, Tag::Shutdown);
        mutual::expected(prepared.request.signed(), self.channel).unwrap();
        self.receive(Payload::Sign(prepared.request)).await;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Text {
    from: Address,
    to: Address,
    data: Vec<u8>,
}

impl Text {
    fn frame(&self, row: &Logged, direction: &str, channel: &Address) {
        assert_eq!(row.entry.operation, direction);
        let HistoryValue::Peer(frame) = row.entry.value.as_ref() else {
            panic!("missing frame")
        };
        assert_eq!(
            frame.message().unwrap(),
            Message::Inband {
                channel_id: channel,
                from: &self.from,
                to: &self.to,
                info: &self.data,
            }
        );
    }

    async fn send(&self, sender: &Owner, allowed: bool) {
        let before = sender.history(&["inband_msg"]).await;
        let result = sender
            .commands()
            .message(
                (sender.account != self.from).then(|| Arc::from(self.from)),
                Arc::from(self.to),
                Arc::from(self.data.as_slice()),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await;
        let after = sender.history(&["inband_msg"]).await;
        if allowed {
            assert!(matches!(result, Ok(Reply::Done)));
            self.frame(&after.entries()[0], "snd", &sender.channel);
            assert_eq!(&after.entries()[1..], before.entries());
        } else {
            assert!(matches!(result, Err(CommandError::Round(e))
                if matches!(e.as_ref(), update_session::Error::Inband(inband::Error::UnknownRecipient))));
            assert_eq!(after.entries(), before.entries());
        }
    }

    async fn deliver(self, sender: &Owner, receiver: &mut Owner, notice: &str) -> Self {
        let tags = &["message", "inband_msg"];
        let before = receiver.history(tags).await;
        // Neither address matches the receiving owner. The next direct
        // frame on the same stream bounds the check for silent discard.
        if notice == "direct" {
            Text {
                from: [50; 32],
                to: [51; 32],
                data: b"unrelated".to_vec(),
            }
            .send(sender, sender.policy.forwarding)
            .await;
        }
        let accepted = notice == "direct" || sender.policy.forwarding;
        self.send(sender, accepted).await;
        if !accepted {
            assert_eq!(receiver.history(tags).await.entries(), before.entries());
            return self;
        }
        let report = if receiver.policy.report {
            let message = receiver
                .local
                .client
                .recv(deadline())
                .await
                .unwrap()
                .message;
            assert_eq!(message.channel, Some(receiver.channel));
            assert_eq!(message.tag, "message");
            assert_eq!(message.notice.as_deref(), Some(notice));
            Some(message)
        } else {
            None
        };
        let after = within(async {
            loop {
                let log = receiver.history(tags).await;
                if log.entries().len() > before.entries().len() {
                    break log;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        let mut entries = after.entries();
        let delivered = if let Some(message) = report {
            assert_eq!(entries[0].entry.operation, "rpt");
            assert_eq!(entries[0].entry.value.as_report(), Some(&message));
            entries = &entries[1..];
            let Payload::Message { from, to, info } = &message.info else {
                panic!("missing message")
            };
            let body = Self {
                from: from.as_ref().try_into().unwrap(),
                to: to.as_ref().try_into().unwrap(),
                data: info.to_vec(),
            };
            assert_eq!(body, self);
            body
        } else {
            self
        };
        delivered.frame(&entries[0], "rcv", &receiver.channel);
        assert_eq!(&entries[1..], before.entries());
        delivered
    }
}

async fn relay(
    source: &Owner,
    incoming: &mut Owner,
    outgoing: &Owner,
    destination: &mut Owner,
    data: &[u8],
) {
    assert_eq!(incoming.account, outgoing.account);
    assert_ne!(incoming.channel, outgoing.channel);
    let text = Text {
        from: source.account,
        to: destination.account,
        data: data.to_vec(),
    };
    let first = text.deliver(source, incoming, "please_forward").await;
    // The middle client explicitly relays the observed message. With
    // reports disabled, exercise the same local send independently.
    first.deliver(outgoing, destination, "forwarded").await;
    for (sender, receiver) in [(source, incoming), (outgoing, destination)] {
        Text {
            from: sender.account,
            to: receiver.account,
            data: b"direct".to_vec(),
        }
        .deliver(sender, receiver, "direct")
        .await;
    }
}

async fn scenario(hub_first: bool, policy: Policy, queue_both: bool) {
    let lab = Lab::new();
    let keys = [payer(), responder(), Ed25519SecretKey::from_seed(&[45; 32])];
    let mut alloc = json!({});
    for key in &keys {
        let address = api::encode(ApiType::AccountPubkey, key.public_key().as_ref());
        alloc[address] = json!(1_000_000_000_000_000_000u64);
    }
    lab.write("alloc.json", serde_json::to_vec(&alloc).unwrap());
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let network = prepared.configured().chain().settings().profile().clone();
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut node = running.handle();
    ready(&mut node).await;
    mine(&node, Kind::Key).await;
    let (manager, mut settings) = settings();
    settings.admission = Admission::new(4, 4);
    let mut ab = Box::pin(fund(
        &node,
        &settings,
        &network,
        [&keys[0], &keys[1]],
        policy,
    ))
    .await;
    let mut bc = Box::pin(fund(
        &node,
        &settings,
        &network,
        [&keys[1], &keys[2]],
        policy,
    ))
    .await;
    mine(&node, Kind::Micro).await;
    for side in ab.iter_mut().chain(&mut bc) {
        side.receive(Payload::OnChain {
            transaction: side.create.encode().into(),
            transaction_type: "channel_create_tx".into(),
            info: "channel_changed".into(),
        })
        .await;
    }
    let first = [usize::from(hub_first), usize::from(!hub_first)];
    let mut earlier = [None, None];
    for ((link, i), ticket) in [&mut ab, &mut bc].into_iter().zip(first).zip(&mut earlier) {
        if queue_both {
            *ticket = Some(link[1 - i].pending_shutdown().await);
        }
        link[i].signed_wait().await;
    }
    let exchange = async |ab: &mut [Owner; 2], bc: &mut [Owner; 2], prefix: &str| {
        let [a, ba] = ab;
        let [bc, c] = bc;
        relay(a, ba, bc, c, format!("{prefix} A to C").as_bytes()).await;
        relay(c, bc, ba, a, format!("{prefix} C to A").as_bytes()).await;
    };
    exchange(&mut ab, &mut bc, "signed").await;

    // Direct messages from each signed owner followed its peer lock.
    // A second shutdown is now behind that lock at the waiting owner.
    for ((link, i), mut ticket) in [&mut ab, &mut bc].into_iter().zip(first).zip(earlier) {
        let later = if let Some(deferred) = ticket.as_mut() {
            let later = link[1 - i].pending_shutdown().await;
            assert!(deferred.wait(deadline()).now_or_never().is_none());
            Some(later)
        } else {
            None
        };
        link[1 - i].lock().await;
        for side in link.iter_mut() {
            side.opened().await;
        }
        if let (Some(mut earlier), Some(later)) = (ticket, later) {
            assert!(matches!(
                earlier.wait(deadline()).await,
                Err(CommandError::UnknownRequest)
            ));
            link[1 - i].signing_shutdown(later).await;
        }
    }
    if !queue_both {
        exchange(&mut ab, &mut bc, "open").await;
        for (link, i) in [&mut ab, &mut bc].into_iter().zip(first) {
            let ticket = link[i].shutdown();
            link[i].signing_shutdown(ticket).await;
        }
    }
    for side in ab.iter().chain(&bc) {
        side.local.actor.stop();
    }
    for side in ab.iter_mut().chain(&mut bc) {
        stopped(&mut side.local.actor).await;
    }
    manager.shutdown().await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert!(running.shutdown().await.unwrap().status().joined);
}

async fn relay_matrix(hub_first: bool) {
    for forwarding in [false, true] {
        for report in [false, true] {
            Box::pin(scenario(hub_first, Policy { forwarding, report }, false)).await;
        }
    }
}

#[tokio::test]
async fn signed_hub_routes_messages_before_and_after_peer_lock() {
    relay_matrix(true).await;
}

#[tokio::test]
async fn signed_endpoints_route_messages_before_and_after_peer_lock() {
    relay_matrix(false).await;
}

#[tokio::test]
async fn shutdown_replay_follows_the_peer_lock_in_mailbox_order() {
    Box::pin(scenario(
        true,
        Policy {
            forwarding: true,
            report: true,
        },
        true,
    ))
    .await;
}
