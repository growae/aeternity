use super::*;
use ae_channels::adjustment::Kind as Change;
use ae_node::channels::{
    adjustment::Command, funding_service::Established, update_service as service,
    update_session::Phase, updates::Block,
};

async fn phase(h: &service::Handle, expected: Phase) {
    within(async {
        while h.status().phase != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn onchain(c: &mut Receiver, expected: &str, signed: &SignedTransaction<ae_tx::Transaction>) {
    let m = c.recv(deadline()).await.unwrap();
    assert!(
        matches!(&m.message.info, Payload::OnChain { transaction, info, .. } if transaction.as_ref() == signed.encode() && info == expected),
        "{:?}",
        m.message
    );
}
async fn info(c: &mut Receiver, expected: &str) {
    assert_eq!(
        c.recv(deadline()).await.unwrap().message.info,
        Payload::Info(expected.into())
    );
}
pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    for (index, (change, first)) in [
        (Change::Deposit, true),
        (Change::Withdraw, true),
        (Change::Deposit, false),
        (Change::Withdraw, false),
    ]
    .into_iter()
    .enumerate()
    {
        let round = index as u64 + 2;
        let (sender, recipient, sc, rc) = if first {
            (&a.handle, &b.handle, &mut ac, &mut bc)
        } else {
            (&b.handle, &a.handle, &mut bc, &mut ac)
        };
        let command = Command {
            kind: change,
            account: None,
            amount: 17.into(),
            metadata: vec![b"owned adjustment".to_vec()].into(),
            options: Default::default(),
            block: Block::Hash(Hash256::ZERO),
        };
        if index == 0 {
            let mut zero = command.clone();
            zero.amount = 0.into();
            assert!(matches!(
                sender
                    .adjustment(zero, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await,
                Err(service::CommandError::UnknownRequest)
            ));
            let mut wide = command.clone();
            wide.metadata = vec![vec![0; 1 << 20]].into();
            assert!(matches!(
                sender.adjustment(wide, deadline()),
                Err(service::CommandError::Capacity)
            ));
        }
        let service::Reply::Prepared(p) = sender
            .adjustment(command, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("prepared")
        };
        let request = signing(sc, change.tag()).await;
        assert_eq!(p.request.signed(), request.signed());
        assert_eq!(request.updates().len(), 2);
        let transaction = request.signed().transaction().clone();
        let mut bytes = network.signing_prefix(false);
        bytes.extend(transaction.encode());
        let owner = if first { payer() } else { responder() };
        let half = SignedTransaction::new(transaction, vec![owner.sign(&bytes)]);
        sender
            .submit_signature(change.tag(), half, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        phase(sender, Phase::AdjustmentHalf).await;
        assert_eq!(sender.status().round, (round - 1).into());
        info(
            rc,
            if change == Change::Deposit {
                "deposit_created"
            } else {
                "withdraw_created"
            },
        )
        .await;
        let request = signing(rc, change.created_tag()).await;
        let signed = sign(&request, network, true);
        let held = handle
            .importer()
            .unwrap()
            .service_work_wait(128 << 20)
            .await
            .unwrap();
        let mut receipt = recipient
            .submit_signature(change.created_tag(), signed.clone(), deadline())
            .unwrap();
        assert!(matches!(
            receipt
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        drop(held);
        receipt.wait(deadline()).await.unwrap();
        assert!(matches!(
            receipt.wait(deadline()).await,
            Err(service::CommandError::Completed)
        ));
        onchain(
            sc,
            if change == Change::Deposit {
                "deposit_signed"
            } else {
                "withdraw_signed"
            },
            &signed,
        )
        .await;
        onchain(
            rc,
            if change == Change::Deposit {
                "deposit_created"
            } else {
                "withdraw_created"
            },
            &signed,
        )
        .await;
        phase(sender, Phase::AdjustmentDepth).await;
        phase(recipient, Phase::AdjustmentDepth).await;
        assert_eq!(sender.status().round, (round - 1).into());
        assert_eq!(recipient.status().round, (round - 1).into());
        mine(handle, Kind::Micro).await;
        onchain(sc, "channel_changed", &signed).await;
        onchain(rc, "channel_changed", &signed).await;
        assert_eq!(sender.status().round, (round - 1).into());
        assert_eq!(recipient.status().round, (round - 1).into());
        mine(handle, Kind::Key).await;
        for c in [sc, rc] {
            info(
                c,
                if change == Change::Deposit {
                    "own_deposit_locked"
                } else {
                    "own_withdraw_locked"
                },
            )
            .await;
            info(
                c,
                if change == Change::Deposit {
                    "deposit_locked"
                } else {
                    "withdraw_locked"
                },
            )
            .await;
            let updated = c.recv(deadline()).await.unwrap();
            assert!(
                matches!(&updated.message.info, Payload::Signed(raw) if raw.as_ref() == signed.encode()),
                "{:?}",
                updated.message
            );
        }
        update_service::open(sender, round).await;
        update_service::open(recipient, round).await;
    }
    update_service::finish(a, b, 5).await;
}

#[derive(Clone, Copy)]
pub(super) enum Failure {
    Rejections,
    Outer(Change),
    Updates,
    Lock(Change, bool),
    AssumeDepth(Change),
}
#[tokio::test]
async fn assumed_deposit_after_peer_rejection_has_no_current_watch() {
    super::run(super::Case::AdjustmentFailure(Failure::AssumeDepth(
        Change::Deposit,
    )))
    .await;
}
#[tokio::test]
async fn assumed_withdraw_after_peer_rejection_terminates_with_native_bad_action() {
    super::run(super::Case::AdjustmentFailure(Failure::AssumeDepth(
        Change::Withdraw,
    )))
    .await;
}
fn command(kind: Change, nonce: Option<u64>) -> Command {
    let mut options = ae_channels::adjustment::Options::default();
    options.pricing.nonce = nonce.map(Into::into);
    Command {
        kind,
        account: None,
        amount: 17.into(),
        metadata: Arc::from([]),
        options,
        block: Block::Hash(Hash256::ZERO),
    }
}
async fn prepare(
    h: &service::Handle,
    c: &mut Receiver,
    kind: Change,
    nonce: Option<u64>,
) -> Arc<ae_channels::signing::Request> {
    let service::Reply::Prepared(p) = h
        .adjustment(command(kind, nonce), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("prepared")
    };
    let r = signing(c, kind.tag()).await;
    assert_eq!(r.signed(), p.request.signed());
    r
}
async fn submit(h: &service::Handle, tag: Tag, signed: SignedTransaction<ae_tx::Transaction>) {
    h.submit_signature(tag, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
}
async fn reject(h: &service::Handle, tag: Tag, code: u16) {
    h.reject_signature(tag, code, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
}
async fn conflict(c: &mut Receiver, code: u16, round: u64) {
    let m = c.recv(deadline()).await.unwrap();
    assert!(
        matches!(&m.message.info, Payload::Conflict { code: actual, round: actual_round, .. } if *actual == code && *actual_round == round.into()),
        "expected conflict code {code}, round {round}: {:?}",
        m.message
    );
}
async fn quiet(c: &mut Receiver) {
    assert!(
        c.recv(Instant::now() + Duration::from_millis(10))
            .await
            .is_err()
    );
}
async fn peer(
    b: &mut ae_node::channels::update_session::Session,
) -> ae_channels::noise::session::Received {
    loop {
        if let ae_node::channels::funding::Event::Peer(frame) =
            b.next_event(deadline()).await.unwrap()
        {
            return frame;
        }
    }
}
pub(super) async fn failure(
    case: Failure,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    use ae_channels::codec;
    let channel = a.channel.id();
    let from_b = b.channel.sender().unwrap().clone();
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    if matches!(case, Failure::Rejections) {
        let b = handle.start_channel_updates(b, Default::default()).unwrap();
        for kind in [Change::Deposit, Change::Withdraw] {
            let r = prepare(&a.handle, &mut ac, kind, None).await;
            let empty = SignedTransaction::new(r.signed().transaction().clone(), vec![]);
            assert!(
                a.handle
                    .submit_signature(kind.tag(), empty, deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .is_err()
            );
            info(&mut ac, "bad_signature").await;
            conflict(&mut ac, 1, 1).await;
            update_service::open(&a.handle, 1).await;
            quiet(&mut bc).await;
            prepare(&a.handle, &mut ac, kind, None).await;
            reject(&a.handle, kind.tag(), 42).await;
            conflict(&mut ac, 42, 1).await;
            update_service::open(&a.handle, 1).await;
            quiet(&mut bc).await;
            prepare(&a.handle, &mut ac, kind, None).await;
            assert!(matches!(
                a.handle
                    .adjustment(command(kind, None), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap(),
                service::Reply::Conflict
            ));
            conflict(&mut ac, 2, 1).await;
            update_service::open(&a.handle, 1).await;
            quiet(&mut bc).await;
            let r = prepare(&a.handle, &mut ac, kind, None).await;
            submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
            info(
                &mut bc,
                if kind == Change::Deposit {
                    "deposit_created"
                } else {
                    "withdraw_created"
                },
            )
            .await;
            signing(&mut bc, kind.created_tag()).await;
            reject(&b.handle, kind.created_tag(), 42).await;
            conflict(&mut bc, 42, 1).await;
            conflict(&mut ac, 42, 1).await;
            update_service::open(&a.handle, 1).await;
            update_service::open(&b.handle, 1).await;
            let r = prepare(&a.handle, &mut ac, kind, Some(1)).await;
            submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
            info(
                &mut bc,
                if kind == Change::Deposit {
                    "deposit_created"
                } else {
                    "withdraw_created"
                },
            )
            .await;
            let r = signing(&mut bc, kind.created_tag()).await;
            let signed = sign(&r, network, true);
            submit(&b.handle, kind.created_tag(), signed.clone()).await;
            onchain(
                &mut bc,
                if kind == Change::Deposit {
                    "deposit_created"
                } else {
                    "withdraw_created"
                },
                &signed,
            )
            .await;
            conflict(&mut ac, 5, 1).await;
            conflict(&mut bc, 5, 1).await;
            update_service::open(&a.handle, 1).await;
            update_service::open(&b.handle, 1).await;
        }
        // Inject an arbitrary peer fallback round last: the real recipient's
        // later rejection must not race the next adjustment's Half phase.
        let kind = Change::Withdraw;
        let r = prepare(&a.handle, &mut ac, kind, None).await;
        submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
        info(&mut bc, "withdraw_created").await;
        signing(&mut bc, kind.created_tag()).await;
        from_b
            .post(
                &codec::Message::WithdrawError(codec::Rejected {
                    channel_id: &channel,
                    round: 999.into(),
                    error_code: 42.into(),
                }),
                deadline(),
            )
            .unwrap();
        conflict(&mut ac, 42, 999).await;
        reject(&b.handle, kind.created_tag(), 42).await;
        conflict(&mut bc, 42, 1).await;
        update_service::open(&a.handle, 1).await;
        update_service::open(&b.handle, 1).await;
        update_service::finish(a, b, 1).await;
        return;
    }
    let mut b = b.updates(handle, Default::default()).unwrap();
    match case {
        Failure::Outer(kind) => {
            let created = codec::Created {
                channel_id: &[255; 32],
                block_hash: &[0; 32],
                tx: &[],
                updates: vec![],
            };
            from_b
                .post(
                    &if kind == Change::Deposit {
                        codec::Message::DepositCreated(created)
                    } else {
                        codec::Message::WithdrawCreated(created)
                    },
                    deadline(),
                )
                .unwrap();
            if kind == Change::Withdraw {
                conflict(&mut ac, 2, 1).await;
                assert!(matches!(
                    peer(&mut b).await.message().unwrap(),
                    codec::Message::WithdrawError(_)
                ));
                update_service::open(&a.handle, 1).await;
                let r = prepare(&a.handle, &mut ac, kind, None).await;
                submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
                assert!(matches!(
                    peer(&mut b).await.message().unwrap(),
                    codec::Message::WithdrawCreated(_)
                ));
                let signed = codec::Signed {
                    channel_id: &[255; 32],
                    block_hash: &[0; 32],
                    tx: &[],
                };
                from_b
                    .post(&codec::Message::WithdrawSigned(signed), deadline())
                    .unwrap();
                conflict(&mut ac, 2, 1).await;
                assert!(matches!(
                    peer(&mut b).await.message().unwrap(),
                    codec::Message::WithdrawError(_)
                ));
                update_service::open(&a.handle, 1).await;
                a.stop();
                assert!(a.finish(deadline()).await.is_err());
            } else {
                assert!(matches!(
                    a.finish(deadline()).await,
                    Err(service::Error::ProtocolError)
                ));
            }
        }
        Failure::Updates => {
            from_b
                .post(
                    &codec::Message::DepositCreated(codec::Created {
                        channel_id: &channel,
                        block_hash: &[0; 32],
                        tx: &[],
                        updates: vec![&[255]],
                    }),
                    deadline(),
                )
                .unwrap();
            assert!(matches!(
                a.finish(deadline()).await,
                Err(service::Error::ProtocolError)
            ));
        }
        Failure::Lock(kind, _) | Failure::AssumeDepth(kind) => {
            let wrong_channel = matches!(case, Failure::Lock(_, true));
            let r = prepare(&a.handle, &mut ac, kind, None).await;
            submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
            let frame = peer(&mut b).await;
            assert!(matches!(
                frame.message().unwrap(),
                codec::Message::DepositCreated(_) | codec::Message::WithdrawCreated(_)
            ));
            let signed = sign(&r, network, true);
            let bytes = signed.encode();
            let ack = codec::Signed {
                channel_id: &channel,
                block_hash: &[255; 32],
                tx: &bytes,
            };
            from_b
                .post(
                    &if kind == Change::Deposit {
                        codec::Message::DepositSigned(ack)
                    } else {
                        codec::Message::WithdrawSigned(ack)
                    },
                    deadline(),
                )
                .unwrap();
            onchain(
                &mut ac,
                if kind == Change::Deposit {
                    "deposit_signed"
                } else {
                    "withdraw_signed"
                },
                &signed,
            )
            .await;
            phase(&a.handle, Phase::AdjustmentDepth).await;
            if matches!(case, Failure::AssumeDepth(_)) {
                // The native depth-error callback clears a deposit watch but
                // retains a withdrawal watch while recovering to Open.
                let rejected = codec::Rejected {
                    channel_id: &channel,
                    round: 1.into(),
                    error_code: 5.into(),
                };
                from_b
                    .post(
                        &if kind == Change::Deposit {
                            codec::Message::DepositError(rejected)
                        } else {
                            codec::Message::WithdrawError(rejected)
                        },
                        deadline(),
                    )
                    .unwrap();
                conflict(&mut ac, 5, 1).await;
                update_service::open(&a.handle, 1).await;
                let reply = a
                    .handle
                    .assume_minimum_depth(signed.hash(), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await;
                if kind == Change::Deposit {
                    assert!(matches!(reply, Err(service::CommandError::UnknownRequest)));
                    a.stop();
                    assert!(matches!(
                        a.finish(deadline()).await,
                        Err(service::Error::Stopped)
                    ));
                } else {
                    assert!(matches!(
                        reply,
                        Err(service::CommandError::NativeException(
                            "bad_action_from_state_function"
                        ))
                    ));
                    assert_eq!(
                        ac.recv(deadline()).await.unwrap().message.info,
                        Payload::Died(ae_node::channels::client::ExitReason::Exception(
                            "bad_action_from_state_function".into()
                        ))
                    );
                    assert!(matches!(
                        a.finish(deadline()).await,
                        Err(service::Error::NativeException(
                            "bad_action_from_state_function"
                        ))
                    ));
                }
                b.shutdown().await;
                return;
            }
            let id = if wrong_channel { [255; 32] } else { channel };
            let hash = if wrong_channel {
                signed.hash().0
            } else {
                [255; 32]
            };
            let locked = codec::Data {
                channel_id: &id,
                data: &hash,
            };
            from_b
                .post(
                    &if kind == Change::Deposit {
                        codec::Message::DepositLocked(locked)
                    } else {
                        codec::Message::WithdrawLocked(locked)
                    },
                    deadline(),
                )
                .unwrap();
            quiet(&mut ac).await;
            assert_eq!(a.handle.status().phase, Phase::AdjustmentDepth);
            assert_eq!(a.handle.status().round, 1.into());
            mine(handle, Kind::Micro).await;
            onchain(&mut ac, "channel_changed", &signed).await;
            mine(handle, Kind::Key).await;
            info(
                &mut ac,
                if kind == Change::Deposit {
                    "own_deposit_locked"
                } else {
                    "own_withdraw_locked"
                },
            )
            .await;
            let reason = if wrong_channel {
                "channel_id_mismatch"
            } else if kind == Change::Deposit {
                "deposit_tx_hash_mismatch"
            } else {
                "withdraw_tx_hash_mismatch"
            };
            info(&mut ac, reason).await;
            assert!(matches!(
                peer(&mut b).await.message().unwrap(),
                codec::Message::DepositLocked(_) | codec::Message::WithdrawLocked(_)
            ));
            let frame = peer(&mut b).await;
            assert!(
                matches!(frame.message().unwrap(), codec::Message::Error(m) if m.channel_id == channel && m.data == reason.as_bytes())
            );
            assert!(matches!(
                a.finish(deadline()).await,
                Err(service::Error::ProtocolError)
            ));
        }
        Failure::Rejections => unreachable!(),
    }
    b.shutdown().await;
}
