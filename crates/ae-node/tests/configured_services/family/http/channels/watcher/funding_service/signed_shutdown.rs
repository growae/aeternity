use super::*;
use ae_channels::{
    codec::{self, Message, Rejected},
    funding, mutual,
    noise::{Role, session::Sender},
};
use ae_execution::channels::state::{self, Initial, Signed, State};
use ae_node::channels::{
    client::{self, ExitReason, HistoryQuery, HistorySnapshot, HistoryValue},
    funding_service::Running,
    update_service::{Commands, Reply},
};

#[derive(Clone, Copy)]
enum OuterId {
    Final,
    Temporary,
    Other,
}

#[derive(Clone, Copy)]
pub(super) struct Options {
    outer: OuterId,
    role: Role,
    info: bool,
    debug: bool,
    conflict: bool,
    prior_error: bool,
}

impl Options {
    pub(super) fn configure(self, initiator: &mut Config, responder: &mut Config) {
        let reports = match self.role {
            Role::Initiator => &mut initiator.reports,
            Role::Responder => &mut responder.reports,
        };
        reports.log_keep = 64;
        reports.flags.set("info", self.info).unwrap();
        reports.flags.set("debug", self.debug).unwrap();
        reports.flags.set("conflict", self.conflict).unwrap();
    }
}

#[tokio::test]
async fn initiator_shutdown_before_peer_lock_preserves_history() {
    scenarios(Role::Initiator).await;
}

#[tokio::test]
async fn responder_shutdown_before_peer_lock_preserves_history() {
    scenarios(Role::Responder).await;
}

async fn scenarios(role: Role) {
    for outer in [OuterId::Final, OuterId::Temporary, OuterId::Other] {
        for prior_error in [false, true] {
            for info in [true, false] {
                for debug in [true, false] {
                    for conflict in [true, false] {
                        super::run(Case::SignedShutdown(Options {
                            role,
                            outer,
                            info,
                            debug,
                            conflict,
                            prior_error,
                        }))
                        .await;
                    }
                }
            }
        }
    }
}

// Reconstruct the fresh channel from this run's actual create. No peer lock
// has installed it as the first signed off-chain transaction yet.
fn proposal(role: Role, network: &ae_protocol::NetworkProfile, create: &Signed) -> Vec<u8> {
    let TransactionLeaf::Channel(tx) = create.transaction().leaf() else {
        panic!("channel transaction")
    };
    let Operation::Create {
        initiator,
        initiator_amount,
        responder: other,
        responder_amount,
        state_hash,
        ..
    } = tx.operation()
    else {
        panic!("funding transaction")
    };
    let state = State::new(&Initial {
        initiator: *initiator,
        responder: *other,
        initiator_amount: initiator_amount.clone(),
        responder_amount: responder_amount.clone(),
        push_amount: 0.into(),
    })
    .unwrap();
    assert_eq!(state.hash().0, *state_hash);
    assert!(matches!(
        state.latest_signed(),
        Err(state::Error::Native("no_tx"))
    ));
    let channel = ae_execution::channels::channel_key(create).unwrap();
    let protocol = network.protocol_at(1).unwrap();
    let (peer, nonce) = match role {
        Role::Initiator => (responder(), 1u64),
        Role::Responder => (payer(), 2u64),
    };
    let close = mutual::prepare(
        mutual::Input {
            channel,
            account: peer.public_key(),
            participants: [*initiator, *other],
            state: &state,
        },
        &mutual::Options {
            pricing: funding::Options {
                nonce: Some(nonce.into()),
                fee: Some(100_000_000_000_000u64.into()),
                ..Default::default()
            },
            ..Default::default()
        },
        &funding::Context {
            current_height: 1.into(),
            current_protocol: protocol,
            pinned_height: 1.into(),
            pinned_protocol: protocol,
            block_hash: [0; 32],
            minimum_miner_gas_price: 0.into(),
        },
        |_| unreachable!("explicit peer nonce"),
        Default::default(),
    )
    .unwrap();
    let transaction = close.signed.transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let signed = Signed::new(transaction, vec![peer.sign(&bytes)]);
    signed
        .verify_signers(&[peer.public_key()], network, protocol, false)
        .unwrap();
    mutual::expected(&signed, channel).unwrap();
    signed.encode()
}

async fn history(commands: &Commands) -> HistorySnapshot {
    let Reply::History(log) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("funding history")
    };
    log
}

pub(super) async fn run(
    options: Options,
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (Running, Receiver, Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
    (from_a, from_b): (Sender, Sender),
) {
    a.handle
        .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::FundingCreated).await;
    let signed = sign(&request, network, true);
    let channel = ae_execution::channels::channel_key(&signed).unwrap();
    let tx = proposal(options.role, network, &signed);
    b.handle
        .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(
        transaction_report(&mut ac, "funding_signed").await,
        signed.encode()
    );
    assert_eq!(
        transaction_report(&mut bc, "funding_created").await,
        signed.encode()
    );
    mine(node, Kind::Micro).await;
    for client in [&mut ac, &mut bc] {
        assert_eq!(
            transaction_report(client, "channel_changed").await,
            signed.encode()
        );
    }

    // Advance just one participant. Its peer still needs the next key.
    let (owner, client, peer, other_client, sender) = match options.role {
        Role::Initiator => (&mut a, &mut ac, &mut b, &mut bc, &from_b),
        Role::Responder => (&mut b, &mut bc, &mut a, &mut ac, &from_a),
    };
    let commands = node
        .channel_by_role(channel, options.role)
        .unwrap()
        .unwrap()
        .commands;
    let reply = commands
        .assume_minimum_depth(signed.hash(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Done));
    let mut before = history(&commands).await;
    let first = &before.entries()[0].entry;
    assert_eq!(first.operation, "snd");
    let HistoryValue::Peer(lock) = first.value.as_ref() else {
        panic!("missing funding lock")
    };
    assert_eq!(
        lock.message().unwrap(),
        Message::FundingLocked {
            temporary_channel_id: &[9; 32],
            channel_id: &channel,
        }
    );
    if options.info {
        let own = client.recv(deadline()).await.unwrap().message;
        assert_eq!(own.channel, Some(channel));
        assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
        assert_eq!(before.entries()[1].entry.value.as_report(), Some(&own));
    }
    let outer = match options.outer {
        OuterId::Final => channel,
        OuterId::Temporary => [9; 32],
        OuterId::Other => [10; 32],
    };
    assert_ne!(channel, [9; 32]);
    assert_ne!(channel, [10; 32]);
    if options.prior_error {
        // An ordered message proves that shutdown_error did not terminate
        // the owner or add a history entry before the actual request.
        initial_funding::send(
            sender,
            &Message::ShutdownError(Rejected {
                channel_id: &outer,
                round: 1.into(),
                error_code: 2.into(),
            }),
        )
        .await;
        let (from, to) = match options.role {
            Role::Initiator => (responder().public_key(), payer().public_key()),
            Role::Responder => (payer().public_key(), responder().public_key()),
        };
        initial_funding::send(
            sender,
            &Message::Inband {
                channel_id: &channel,
                from: &from.0,
                to: &to.0,
                info: b"still signed",
            },
        )
        .await;
        let marker = client.recv(deadline()).await.unwrap().message;
        assert!(
            matches!(&marker.info, Payload::Message { info, .. } if info.as_ref() == b"still signed")
        );
        let after = history(&commands).await;
        assert_eq!(after.entries()[0].entry.value.as_report(), Some(&marker));
        assert_eq!(after.entries()[1].entry.tag, "inband_msg");
        assert_eq!(&after.entries()[2..], before.entries());
        before = after;
    }
    sender
        .post(
            &Message::Shutdown(codec::Signed {
                channel_id: &outer,
                block_hash: &[0; 32],
                tx: &tx,
            }),
            deadline(),
        )
        .unwrap();
    if options.info {
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.tag, "info");
        assert_eq!(
            died.info,
            Payload::Died(ExitReason::Exception("function_clause".into()))
        );
    }
    if options.debug {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.channel, Some(channel));
        assert_eq!(report.tag, "debug");
        let Payload::Log(log) = &report.info else {
            panic!("terminal history")
        };
        assert_eq!(log.as_ref(), before.entries());
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(Error::NativeException("function_clause"))
    ));
    // A shutdown acknowledgement or error would close this peer with a
    // protocol error instead of the ordinary session disconnect.
    assert!(
        matches!(peer.finish(deadline()).await, Err(Error::Funding(error))
        if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed))
    );
    assert_eq!(
        other_client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ExitReason::Atom("disconnect".into()))
    );
    assert!(matches!(
        other_client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(!sender.is_running());
    for role in [Role::Initiator, Role::Responder] {
        assert!(node.channel_by_role(channel, role).unwrap().is_none());
        assert!(node.channel_by_role([9; 32], role).unwrap().is_none());
    }
}
