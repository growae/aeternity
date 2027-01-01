use super::*;
#[path = "funding_service/abort.rs"]
mod abort;
#[path = "funding_service/adjustment.rs"]
mod adjustment;
#[path = "funding_service/adjustment_flow.rs"]
mod adjustment_flow;
#[path = "funding_service/chain_events.rs"]
mod chain_events;
#[path = "funding_service/closing_timeout.rs"]
mod closing_timeout;
#[path = "funding_service/detached_peer.rs"]
mod detached_peer;
#[path = "funding_service/funding_termination.rs"]
mod funding_termination;
#[path = "funding_service/history.rs"]
mod history;
#[path = "funding_service/inbox.rs"]
mod inbox;
#[path = "funding_service/initial_funding.rs"]
mod initial_funding;
#[path = "funding_service/leave.rs"]
mod leave;
#[path = "funding_service/live_reestablish.rs"]
mod live_reestablish;
#[path = "funding_service/mutual.rs"]
mod mutual;
#[path = "funding_service/onchain_inputs.rs"]
mod onchain_inputs;
#[path = "funding_service/opening_service.rs"]
mod opening_service;
#[path = "funding_service/reconnect.rs"]
mod reconnect;
#[path = "funding_service/recovery.rs"]
mod recovery;
#[path = "funding_service/recovery_half.rs"]
mod recovery_half;
#[path = "funding_service/reestablish.rs"]
mod reestablish;
#[path = "funding_service/retained.rs"]
mod retained;
#[path = "funding_service/retained_start.rs"]
mod retained_start;
#[path = "funding_service/retirement_overlap.rs"]
mod retirement_overlap;
#[path = "funding_service/signatures.rs"]
mod signatures;
#[path = "funding_service/signed_lock.rs"]
mod signed_lock;
#[path = "funding_service/signed_shutdown.rs"]
mod signed_shutdown;
#[path = "funding_service/signing_messages.rs"]
mod signing_messages;
#[path = "funding_service/termination.rs"]
mod termination;
#[path = "funding_service/timers.rs"]
mod timers;
#[path = "funding_service/update_service.rs"]
mod update_service;
#[path = "funding_service/updates.rs"]
mod updates;
use ae_channels::{
    admission::Admission,
    funding::exchange::SignTag,
    listener::{Intake, manager::Manager},
    noise::session::Budget,
    opening::{self, Preference, Setup, Strategy, Terms},
    routing::{Initiator, Router},
    signing::Tag,
};
use ae_node::channels::{
    client::{Payload, Receiver},
    funding_service::{CommandError, Config, Error},
};

async fn signing(receiver: &mut Receiver, tag: Tag) -> Arc<ae_channels::signing::Request> {
    loop {
        let message = receiver.recv(deadline()).await.unwrap();
        if let Payload::Sign(request) = &message.message.info {
            assert_eq!(request.tag, tag);
            return request.clone();
        }
    }
}
async fn transaction_report(receiver: &mut Receiver, info: &str) -> Vec<u8> {
    loop {
        let message = receiver.recv(deadline()).await.unwrap();
        if let Payload::OnChain {
            transaction,
            transaction_type,
            info: actual,
        } = &message.message.info
        {
            assert_eq!(transaction_type, "channel_create_tx");
            if actual == info {
                return transaction.to_vec();
            }
        }
    }
}
fn sign(
    request: &ae_channels::signing::Request,
    network: &ae_protocol::NetworkProfile,
    both: bool,
) -> ae_execution::channels::state::Signed {
    let transaction = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let mut signatures = vec![payer().sign(&bytes)];
    if both {
        signatures.push(responder().sign(&bytes));
    }
    SignedTransaction::new(transaction, signatures)
}

type LateDepth = (&'static str, Hash256);

#[derive(Clone, Copy)]
enum Case {
    Abort(abort::Case),
    Inbox(inbox::Case),
    RetainedStart,
    SignatureZero,
    SignatureProtocol,
    SignatureMailbox,
    FundingTermination(funding_termination::Case),
    Termination(termination::Case),
    Complete,
    InitialFundingErrors,
    InitialProtocol(initial_funding::Protocol),
    SigningMessages(signing_messages::Options),
    SignedFundingErrors(ae_channels::noise::Role),
    SignedLock(signed_lock::Options),
    SignedShutdown(signed_shutdown::Options),
    FundingHistoryBackpressure,
    FundingTimer(timers::Case),
    Opening(opening_service::Case),
    UpdateTimeout,
    DetachedPeer(Option<ae_channels::adjustment::Kind>),
    TransferRejection(update_service::Rejection),
    ChainEvents,
    WatcherHistory {
        closing: bool,
    },
    ForceProgress,
    ForceProgressClosing,
    Closed,
    ClosingTimeout,
    DetachedClosing(ae_channels::unilateral::Kind),
    ClosedAdjustmentDepth {
        sequences: [&'static [LateDepth]; 2],
        info: bool,
        debug: bool,
    },
    ClosedZombie,
    MissingAtSignature {
        report_error: bool,
        cancel: bool,
    },
    UnilateralPreparation,
    AdjustmentPreparation,
    OnchainInputs,
    ReestablishChecks,
    RecoveryReplay,
    RecoveryHalf(bool),
    RecoveryPressure(recovery_half::Pressure),
    Reconnect(reconnect::Case),
    Retained(retained::Case),
    RetirementOverlap(bool),
    LiveReestablish(live_reestablish::Scenario),
    AdjustmentFlow,
    Leave(leave::Case),
    AdjustmentFailure(adjustment_flow::Failure),
    ImmediateSettlement,
    CancelledSettlement,
    RejectedUnlock,
    UnlockHistory,
    SoloRejections,
    MutualClose,
    MutualFallback(mutual::fallback::Scenario),
    MutualHistory {
        receipt_only: bool,
    },
    MutualClosing,
    MutualLate(mutual::Late),
    MutualTimeout,
    MutualDepthTimeout,
    MutualWrongChannel,
    MutualQueued,
    MutualDeadline,
    ClientDrop,
    Timeout,
    KeepRunning,
    Shutdown,
}
#[tokio::test]
async fn funding_history_survives_full_report_mailbox_and_abandoned_signature_receipt() {
    run(Case::FundingHistoryBackpressure).await;
}
#[tokio::test]
async fn reestablish_checks_bind_real_chain_pool_and_offchain_signatures() {
    run(Case::ReestablishChecks).await;
}
#[tokio::test]
async fn recovery_owner_restores_cache_pages_history_and_retains_backpressure() {
    run(Case::RecoveryReplay).await;
}
#[tokio::test]
async fn reconnect_restart_authenticates_noise_and_resumes_signed_updates() {
    run(Case::Reconnect(reconnect::Case::Pair)).await;
}
#[tokio::test]
async fn reconnect_restart_retains_listener_and_report_order_across_stop() {
    run(Case::Reconnect(reconnect::Case::Stopped)).await;
}
#[tokio::test]
async fn reconnect_restart_replays_registration_gap_before_handoff() {
    run(Case::Reconnect(reconnect::Case::Gap)).await;
}
#[tokio::test]
async fn reconnect_rejected_ack_preserves_recoverable_cache_ownership() {
    run(Case::Reconnect(reconnect::Case::BadAck)).await;
}
#[tokio::test]
async fn reconnect_rejected_ack_retains_close_across_backpressure_and_stop() {
    run(Case::Reconnect(reconnect::Case::BadAckSlow)).await;
}
#[tokio::test]
async fn reconnect_rejected_ack_retires_even_when_error_history_is_full() {
    run(Case::Reconnect(reconnect::Case::BadAckFullHistory)).await;
}
#[tokio::test]
async fn reconnect_rejected_ack_sends_peer_error_without_connected_client() {
    run(Case::Reconnect(reconnect::Case::BadAckNoClient)).await;
}
#[tokio::test]
async fn reconnect_malformed_ack_retires_without_protocol_error() {
    run(Case::Reconnect(reconnect::Case::DecodeAck)).await;
}
#[tokio::test]
async fn reconnect_rejected_request_retires_restarted_responder() {
    run(Case::Reconnect(reconnect::Case::BadRequest)).await;
}
#[tokio::test]
async fn reconnect_rejects_rolled_back_recovery_before_token_rotation() {
    run(Case::Reconnect(reconnect::Case::Rollback)).await;
}
#[tokio::test]
async fn retained_reconnect_reuses_live_owner_and_resumes_signed_updates() {
    run(Case::Retained(retained::Case::Pair)).await;
}
#[tokio::test]
async fn retained_reconnect_full_history_preserves_peer_notice_and_resumes_updates() {
    run(Case::Retained(retained::Case::History)).await;
}
#[tokio::test]
async fn terminal_disconnect_full_history_reports_died_and_debug_in_order() {
    run(Case::Retained(retained::Case::TerminalHistory)).await;
}
#[tokio::test]
async fn retained_reconnect_keeps_accepted_attachment_under_client_backpressure() {
    run(Case::Retained(retained::Case::Slow)).await;
}
#[tokio::test]
async fn retained_reconnect_survives_peer_loss_before_ack() {
    run(Case::Retained(retained::Case::LostBeforeAck)).await;
}
#[tokio::test]
async fn retained_reconnect_closing_preserves_reports_and_cache_token() {
    run(Case::Retained(retained::Case::Closing)).await;
}
#[tokio::test]
async fn retained_reconnect_watcher_survives_disconnect_and_attachment() {
    run(Case::Retained(retained::Case::Watch)).await;
}
#[tokio::test]
async fn retained_reconnect_invalid_request_reports_error_then_closes_peer() {
    run(Case::Retained(retained::Case::Invalid)).await;
}
#[tokio::test]
async fn retained_reconnect_invalid_request_retains_error_under_backpressure() {
    run(Case::Retained(retained::Case::InvalidSlow)).await;
}
#[tokio::test]
async fn leave_postpones_mutual_close_and_force_progress() {
    run(Case::Leave(leave::Case::PostponeCommands)).await;
}
#[tokio::test]
async fn solo_close_replaces_pending_leave() {
    run(Case::Leave(leave::Case::SoloClose)).await;
}
#[tokio::test]
async fn leave_closes_both_peers_from_either_participant() {
    for initiator in [false, true] {
        run(Case::Leave(leave::Case::Pair(initiator))).await;
    }
}
#[tokio::test]
async fn leave_retains_dropped_receipt_and_accepts_simultaneous_leave() {
    run(Case::Leave(leave::Case::Simultaneous)).await;
}
#[tokio::test]
async fn leave_wrong_ack_reports_and_sends_error_before_retiring() {
    for ack in [false, true] {
        run(Case::Leave(leave::Case::WrongAck(ack))).await;
    }
}
#[tokio::test]
async fn leave_keep_running_responder_persists_latest_chain_change() {
    run(Case::Leave(leave::Case::KeepResponder)).await;
}
#[tokio::test]
async fn leave_keep_running_preserves_ack_report_and_cache_at_history_limit() {
    // Fill the window completely, then leave room for only the received
    // frame. The latter exercises the report's separate reservation.
    for room in [0, 256 + 64 + 32] {
        run(Case::Leave(leave::Case::HistoryCapacity(room))).await;
    }
}
#[tokio::test]
async fn leave_full_history_preserves_local_send_and_peer_ack() {
    run(Case::Leave(leave::Case::TerminalCapacity)).await;
}
#[tokio::test]
async fn leave_reserves_died_and_debug_while_signed_report_is_queued() {
    run(Case::Leave(leave::Case::TerminalDelivery)).await;
}
#[tokio::test]
async fn leave_timeout_reports_without_generic_peer_error() {
    run(Case::Leave(leave::Case::Timeout)).await;
}
#[tokio::test]
async fn leave_postpones_behind_update_and_returns_latest_signed_state() {
    run(Case::Leave(leave::Case::AfterUpdate)).await;
}
#[tokio::test]
async fn adjustment_rejections_recover_original_round_and_pool_failures() {
    run(Case::AdjustmentFailure(
        adjustment_flow::Failure::Rejections,
    ))
    .await;
}
#[tokio::test]
async fn adjustment_outer_channel_errors_preserve_native_deposit_withdraw_difference() {
    for kind in [
        ae_channels::adjustment::Kind::Deposit,
        ae_channels::adjustment::Kind::Withdraw,
    ] {
        run(Case::AdjustmentFailure(adjustment_flow::Failure::Outer(
            kind,
        )))
        .await;
    }
}
#[tokio::test]
async fn adjustment_malformed_update_terminates_before_transaction_validation() {
    run(Case::AdjustmentFailure(adjustment_flow::Failure::Updates)).await;
}
#[tokio::test]
async fn adjustment_early_lock_waits_for_confirmation_and_bad_locks_send_fatal_errors() {
    use adjustment_flow::{Failure, Mismatch};
    use ae_channels::adjustment::Kind;
    for kind in [Kind::Deposit, Kind::Withdraw] {
        for mismatch in [
            Mismatch::LockHash,
            Mismatch::LockChannel,
            Mismatch::LockBoth,
            Mismatch::HalfSignedChannel,
        ] {
            for report_error in [true, false] {
                run(Case::AdjustmentFailure(Failure::Fatal {
                    kind,
                    mismatch,
                    report_error,
                    report_info: true,
                }))
                .await;
            }
        }
    }
}
#[tokio::test]
async fn adjustment_flow_owns_signatures_depth_peer_locks_and_cache_for_both_participants() {
    run(Case::AdjustmentFlow).await;
}
#[tokio::test]
async fn adjustment_preparation_uses_pinned_ledger_pending_nonce_and_real_chain_admission() {
    run(Case::AdjustmentPreparation).await;
}
#[tokio::test]
async fn mutual_close_owns_signing_rejection_peer_errors_pool_and_confirmation() {
    run(Case::MutualClose).await;
}
#[tokio::test]
async fn mutual_close_full_history_preserves_watch_and_confirmation() {
    run(Case::MutualHistory {
        receipt_only: false,
    })
    .await;
}
#[tokio::test]
async fn mutual_close_reserves_report_when_only_watcher_receipt_fits() {
    run(Case::MutualHistory { receipt_only: true }).await;
}
#[tokio::test]
async fn mutual_close_completes_after_unilateral_closing() {
    run(Case::MutualClosing).await;
}
#[tokio::test]
async fn mutual_close_timeout_retains_close_atom_without_timeout_report() {
    run(Case::MutualTimeout).await;
}
#[tokio::test]
async fn mutual_close_history_precedes_reports_and_depth_timeout() {
    run(Case::MutualDepthTimeout).await;
}
#[tokio::test]
async fn mutual_close_postpones_second_caller_through_signing_and_ack() {
    run(Case::MutualQueued).await;
}
#[tokio::test]
async fn mutual_close_replay_skips_expired_command_and_signs_after_receipt_drop() {
    run(Case::MutualDeadline).await;
}
#[tokio::test]
async fn mutual_close_wrong_outer_channel_stops_without_recovery() {
    run(Case::MutualWrongChannel).await;
}
#[tokio::test]
async fn service_drives_signatures_pool_watchers_and_persistent_open() {
    run(Case::Complete).await;
}
#[tokio::test]
async fn update_service_recovers_ack_timeout_without_a_native_peer_error() {
    run(Case::UpdateTimeout).await;
}
#[tokio::test]
async fn update_service_handles_snapshot_during_signing_and_solo_close() {
    run(Case::ChainEvents).await;
}
#[tokio::test]
async fn update_service_watcher_history_keeps_snapshot_report_and_depth() {
    run(Case::WatcherHistory { closing: false }).await;
}
#[tokio::test]
async fn update_service_watcher_history_keeps_slash_report_and_closing() {
    run(Case::WatcherHistory { closing: true }).await;
}
#[tokio::test]
async fn update_service_consumes_real_force_progress_and_preserves_native_cache_timing() {
    run(Case::ForceProgress).await;
}
#[tokio::test]
async fn force_progress_command_preserves_closing_and_native_rejection_recovery() {
    run(Case::ForceProgressClosing).await;
}
#[tokio::test]
async fn update_service_registers_close_confirmation_before_handoff() {
    run(Case::Closed).await;
}
#[tokio::test]
async fn update_service_discards_late_adjustment_depth_before_close_confirmation() {
    const DEPOSIT: LateDepth = ("deposit", Hash256([71; 32]));
    const WITHDRAW: LateDepth = ("withdraw", Hash256([72; 32]));
    // Each owner sees all five original sequences under every report policy.
    const PAIRS: [[&[LateDepth]; 2]; 5] = [
        [&[], &[]],
        [&[DEPOSIT], &[WITHDRAW]],
        [&[WITHDRAW], &[DEPOSIT]],
        [&[DEPOSIT, WITHDRAW], &[WITHDRAW, DEPOSIT]],
        [&[WITHDRAW, DEPOSIT], &[DEPOSIT, WITHDRAW]],
    ];
    for sequences in PAIRS {
        for info in [true, false] {
            for debug in [true, false] {
                run(Case::ClosedAdjustmentDepth {
                    sequences,
                    info,
                    debug,
                })
                .await;
            }
        }
    }
}
#[tokio::test]
async fn late_solo_reply_records_missing_channel_before_error_report() {
    run(Case::MissingAtSignature {
        report_error: true,
        cancel: false,
    })
    .await;
    run(Case::MissingAtSignature {
        report_error: false,
        cancel: false,
    })
    .await;
}
#[tokio::test]
async fn update_service_terminates_zombie_channel_after_real_rollback() {
    run(Case::ClosedZombie).await;
}
#[tokio::test]
async fn unilateral_preparation_uses_real_nonce_pool_pin_and_bounded_reads() {
    run(Case::UnilateralPreparation).await;
}
#[tokio::test]
async fn unilateral_commands_submit_immediate_settlement_after_unlock_height() {
    run(Case::ImmediateSettlement).await;
}
#[tokio::test]
async fn delayed_settlement_rejection_records_one_unlock_and_allows_a_fresh_settlement() {
    run(Case::RejectedUnlock).await;
}
#[tokio::test]
async fn delayed_settlement_full_history_submits_once_at_unlock_and_confirms() {
    run(Case::UnlockHistory).await;
}
#[tokio::test]
async fn unilateral_settlement_retains_accepted_pool_and_watch_work_after_cancellation() {
    run(Case::CancelledSettlement).await;
}
#[tokio::test]
async fn unilateral_commands_preserve_native_rejections_postponement_and_interrupted_signing() {
    run(Case::SoloRejections).await;
}
#[tokio::test]
async fn service_retires_on_client_loss_before_first_signature() {
    run(Case::ClientDrop).await;
}
#[tokio::test]
async fn service_expires_accepted_state_without_client_commands() {
    run(Case::Timeout).await;
}
#[tokio::test]
async fn service_responder_keep_running_timeout_remains_cancellable() {
    run(Case::KeepRunning).await;
}
#[tokio::test]
async fn service_retires_with_its_node_generation() {
    run(Case::Shutdown).await;
}

// Construct each large scenario future in its own frame. Without optimization,
// constructing every branch inline can exhaust the test thread's stack.
#[inline(never)]
fn boxed_case<F: std::future::Future>(build: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(build())
}

// Move the sessions into the selected case once. Capturing both full
// sessions in every possible closure makes the unoptimized dispatcher
// reserve stack space for all the alternatives, even on a single run.
#[inline(never)]
fn with_established<A, B, F: std::future::Future>(
    pair: Box<(A, B)>,
    build: impl FnOnce(A, B) -> F,
) -> std::pin::Pin<Box<F>> {
    let (a, b) = *pair;
    boxed_case(|| build(a, b))
}

#[inline(never)]
fn run(case: Case) -> impl std::future::Future<Output = ()> {
    boxed_case(|| {
        run_inner(
            case,
            #[cfg(feature = "test-support")]
            None,
        )
    })
}

fn funding_lab() -> Lab {
    let lab = Lab::new();
    lab.write("alloc.json",serde_json::to_vec(&json!({api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()):1_000_000_000_000_000_000u64,api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()):1_000_000_000_000_000_000u64})).unwrap());
    lab
}

async fn run_inner(
    case: Case,
    #[cfg(feature = "test-support")] blocked: Option<ae_channels::noise::Role>,
) {
    let lab = funding_lab();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let database = prepared.configured().chain().database().clone();
    let network = prepared.configured().chain().settings().profile().clone();
    let genesis = prepared.configured().chain().identity().genesis;
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    mine(&handle, Kind::Key).await;
    if matches!(case, Case::Reconnect(reconnect::Case::SocketPressure(true))) {
        // Consume one nonce before opening the other channel.
        let mut spend =
            ae_tx::Spend::new(payer().public_key(), Id::new(IdTag::Account, [43; 32])).unwrap();
        spend.set_nonce(1.into());
        spend.set_amount(7.into());
        spend.set_fee(100_000_000_000_000u64.into());
        let mut raw = network.signing_prefix(false);
        raw.extend(spend.encode());
        let tx = SignedTransaction::new(
            Transaction::new(TransactionLeaf::Spend(spend)),
            vec![payer().sign(&raw)],
        );
        admit(&handle, Arc::new(tx)).await;
        mine(&handle, Kind::Micro).await;
        mine(&handle, Kind::Key).await;
    }
    // Ceres starts at 1 and funding adds one key. Start closing cases
    // at 5 to retain the two-key solo lock. The peer boundary case starts
    // at 4 and resends the same proposal once activation reaches depth.
    let extra_keys = match case {
        Case::MutualLate(mutual::Late::Outer { closing: false, .. }) => 0,
        Case::MutualClosing | Case::MutualLate(_) => 3,
        Case::AdjustmentFailure(adjustment_flow::Failure::ShutdownControl { closing: true }) => 2,
        _ => 0,
    };
    for _ in 0..extra_keys {
        mine(&handle, Kind::Key).await;
    }
    let setup = Setup {
        chain_hash: genesis.0,
        minimum_depth: match case {
            Case::SignedLock(signed_lock::Options::FeeDepth { factor, .. }) => Preference {
                strategy: Some(Strategy::TxFee),
                value: Some(factor.into()),
            },
            Case::SignedLock(signed_lock::Options::Closed(_, signed_lock::Closure::Fork(_))) => {
                Preference {
                    strategy: Some(Strategy::TxFee),
                    value: Some(10.into()),
                }
            }
            // Leave one generation between funding inclusion and local lock
            // for the competing transaction cases.
            Case::SignedLock(
                signed_lock::Options::Change { .. }
                | signed_lock::Options::Snapshot(..)
                | signed_lock::Options::Force(..)
                | signed_lock::Options::Closing(..)
                | signed_lock::Options::Closed(..),
            ) => Preference {
                strategy: Some(Strategy::Plain),
                value: Some(2.into()),
            },
            _ => Preference {
                strategy: Some(Strategy::Plain),
                value: Some(1.into()),
            },
        },
        terms: Terms {
            initiator: payer().public_key().0,
            responder: responder().public_key().0,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            push_amount: 0.into(),
            channel_reserve: 10.into(),
            lock_period: 2.into(),
        },
    };
    let admission = Admission::new(4, 4);
    let mut routing = ae_channels::routing::Config::default();
    if matches!(case, Case::Opening(which) if which.expiring_route()) {
        routing.attach_timeout = Duration::from_millis(300);
    }
    let router = Router::new(routing).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let prologue = if matches!(case, Case::Reconnect(reconnect::Case::CachedPrologue)) {
        reconnect::SAVED_PROLOGUE.to_vec()
    } else {
        Vec::new()
    };
    // Withhold reply credit in one direction only. The peer still needs
    // to deliver its triggering input.
    let responder_budget = budget.clone();
    #[cfg(feature = "test-support")]
    let responder_budget = if blocked.is_some()
        || matches!(
            case,
            Case::Termination(termination::Case::BlockedUpdateError)
        ) {
        Budget::new(8 << 20, 8 << 20).unwrap()
    } else {
        responder_budget
    };
    #[cfg(feature = "test-support")]
    let gate = blocked.map(|role| match role {
        ae_channels::noise::Role::Initiator => budget.clone(),
        ae_channels::noise::Role::Responder => responder_budget.clone(),
    });
    let manager = Manager::new(
        router.clone(),
        responder_budget,
        Intake::new(4).unwrap(),
        ae_channels::listener::Config {
            prologue: prologue.clone(),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let listener = opening::Responder::listen(
        "127.0.0.1:0".parse().unwrap(),
        if matches!(case, Case::Opening(which) if which.wildcard()) {
            Initiator::Any
        } else {
            Initiator::Exact(payer().public_key().0)
        },
        setup.clone(),
        &admission,
        &manager.handle(),
        &router,
        Default::default(),
    )
    .unwrap();
    if let Case::Opening(which) = case {
        boxed_case(|| {
            opening_service::run(
                which,
                &handle,
                &network,
                opening_service::Input {
                    listener,
                    setup,
                    admission: admission.clone(),
                    budget,
                },
            )
        })
        .await;
        manager.shutdown().await;
        within(async {
            while admission.admitted().unwrap() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        handle.request_shutdown();
        let stopped = running.wait().await.unwrap().status();
        assert!(stopped.joined && stopped.failure.is_none(), "{stopped:?}");
        assert_eq!(handle.channel_watch_count(), 0);
        return;
    }
    let (initiator, responder) = tokio::join!(
        opening::connect(
            listener.local_addr(),
            [9; 32],
            setup,
            &admission,
            budget.clone(),
            opening::Config {
                prologue,
                session: if matches!(case, Case::RetirementOverlap(_)) {
                    ae_channels::noise::session::Config {
                        incoming_messages: 1,
                        ..Default::default()
                    }
                } else {
                    Default::default()
                },
                ..Default::default()
            },
            deadline()
        ),
        listener.wait(|_| async { panic!("exact initiator") }, deadline())
    );
    let initiator = initiator.unwrap();
    let initiator_sender = initiator.sender();
    let responder = responder.unwrap();
    let responder_sender = matches!(
        case,
        Case::SignedFundingErrors(ae_channels::noise::Role::Initiator)
            | Case::InitialProtocol(_)
            | Case::SigningMessages(_)
            | Case::SignedShutdown(_)
    )
    .then(|| responder.sender());
    let mut config = Config::default();
    if matches!(
        case,
        Case::Termination(_)
            | Case::AdjustmentFailure(adjustment_flow::Failure::Record(..))
            | Case::AdjustmentFailure(adjustment_flow::Failure::Fatal { .. })
            | Case::FundingTermination(_)
            | Case::Retained(retained::Case::TerminalHistory)
            | Case::Timeout
            | Case::Closed
            | Case::ClosingTimeout
            | Case::DetachedClosing(_)
            | Case::ClosedZombie
            | Case::MutualClose
            | Case::MutualFallback(_)
            | Case::MutualHistory { .. }
            | Case::MutualClosing
            | Case::MutualLate(_)
            | Case::MutualTimeout
            | Case::MutualDepthTimeout
            | Case::Leave(
                leave::Case::Pair(_)
                    | leave::Case::UnreadPair(_)
                    | leave::Case::TerminalCapacity
                    | leave::Case::TerminalDelivery
                    | leave::Case::Simultaneous
                    | leave::Case::WrongAck(_)
                    | leave::Case::Timeout
                    | leave::Case::AfterUpdate
            )
    ) {
        config.reports.flags.set("debug", true).unwrap();
        config.reports.log_keep = 64;
    }
    if let Case::AdjustmentFailure(adjustment_flow::Failure::Protocol { debug, .. }) = case {
        config.reports.flags.set("debug", debug).unwrap();
        config.reports.log_keep = 64;
    }
    if let Case::AdjustmentFailure(
        adjustment_flow::Failure::ShutdownAck { .. }
        | adjustment_flow::Failure::ShutdownAfterTransferRejection(_)
        | adjustment_flow::Failure::ShutdownControl { .. }
        | adjustment_flow::Failure::Transfer { .. },
    ) = case
    {
        config.reports.flags.set("debug", true).unwrap();
        config.reports.log_keep = 64;
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "awaiting_signature".into(),
                ae_channels::timers::Value::Milliseconds(10_000.into()),
            )]))
            .unwrap();
    }
    if let Case::AdjustmentFailure(adjustment_flow::Failure::Transfer {
        report,
        keep_running,
        ..
    }) = case
    {
        config.reports.flags.set("conflict", report).unwrap();
        config.reports.keep_running = Some(keep_running);
        config.reports.log_keep = 128;
    }
    #[cfg(feature = "test-support")]
    if let Case::Leave(leave::Case::Blocked { report_error, .. }) = case {
        config.reports.flags.set("error", report_error).unwrap();
        config.reports.flags.set("debug", true).unwrap();
        config.reports.log_keep = 64;
    }
    if let Case::ClosedAdjustmentDepth { info, debug, .. } = case {
        config.reports.flags.set("info", info).unwrap();
        config.reports.flags.set("debug", debug).unwrap();
        config.reports.log_keep = 64;
    }
    if let Case::AdjustmentFailure(adjustment_flow::Failure::Fatal { report_info, .. }) = case {
        config.reports.flags.set("info", report_info).unwrap();
    }
    if let Case::MissingAtSignature { report_error, .. }
    | Case::AdjustmentFailure(adjustment_flow::Failure::Fatal { report_error, .. }) = case
    {
        #[cfg(feature = "test-support")]
        if matches!(case, Case::MissingAtSignature { .. }) && gate.is_some() {
            config.reports.flags.set("debug", true).unwrap();
        }

        config.reports.flags.set("error", report_error).unwrap();
        config.reports.log_keep = 64;
    }
    config.create.fee = Some(100_000_000_000_000u64.into());
    if matches!(case, Case::Inbox(inbox::Case::Timer)) {
        config.reports.flags.set("debug", true).unwrap();
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "open".into(),
                ae_channels::timers::Value::Milliseconds(1500.into()),
            )]))
            .unwrap();
    }
    if matches!(
        case,
        Case::SignatureZero | Case::Inbox(inbox::Case::BusyTimeout { .. })
    ) {
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "open".into(),
                ae_channels::timers::Value::Milliseconds(0.into()),
            )]))
            .unwrap();
        config.reports.flags.set("debug", true).unwrap();
        config.reports.log_keep = 64;
    }
    if let Case::SigningMessages(options) = case {
        config.reports.flags.set("message", options.report).unwrap();
        config
            .reports
            .flags
            .set("debug", options.stop.is_some())
            .unwrap();
        config.message_forwarding = options.forwarding;
        config.reports.log_keep = if options.slow_client.is_some() {
            128
        } else {
            64
        };
        if options.slow_client.is_some() {
            config.operation_timeout = signing_messages::OPERATION_TIMEOUT;
        }
    }
    if let Case::InitialProtocol(which) = case {
        config.reports.flags.set("debug", which.debug).unwrap();
        config.reports.log_keep = 64;
    }
    if matches!(
        case,
        Case::FundingTermination(funding_termination::Case::PoolRejected)
    ) {
        // Both parties can sign this create, but the local pool rejects its future nonce.
        config.create.nonce = Some(100_000.into());
    }
    if matches!(case, Case::FundingTermination(_)) {
        config.operation_timeout = Duration::from_millis(500);
    }
    if matches!(
        case,
        Case::Complete
            | Case::InitialFundingErrors
            | Case::SignedFundingErrors(_)
            | Case::FundingHistoryBackpressure
            | Case::SignatureMailbox
            | Case::Inbox(_)
    ) {
        config.reports.log_keep = 64;
    }
    if matches!(
        case,
        Case::Leave(
            leave::Case::KeepResponder
                | leave::Case::HistoryCapacity(_)
                | leave::Case::Pair(false)
                | leave::Case::UnreadPair(false)
                | leave::Case::UnreadResponder
                | leave::Case::TerminalDelivery
        ) | Case::FundingTermination(funding_termination::Case::PeerAwaitingCreated)
            | Case::RetirementOverlap(false)
            | Case::Reconnect(reconnect::Case::Owned(reconnect::owned::Case::PeerLossOpen))
            | Case::Retained(
                retained::Case::Pair
                    | retained::Case::History
                    | retained::Case::Slow
                    | retained::Case::LostBeforeAck
                    | retained::Case::Watch
                    | retained::Case::Invalid
                    | retained::Case::InvalidSlow
            )
    ) {
        config.reports.keep_running = Some(true);
    }
    if matches!(case, Case::Leave(leave::Case::Timeout)) {
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "awaiting_leave_ack".into(),
                ae_channels::timers::Value::Milliseconds(200.into()),
            )]))
            .unwrap();
    }
    if matches!(case, Case::UpdateTimeout) {
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "awaiting_update_ack".into(),
                ae_channels::timers::Value::Milliseconds(300.into()),
            )]))
            .unwrap();
    }
    if let Case::SignedLock(options) = case {
        boxed_case(|| {
            signed_lock::run(
                options,
                &handle,
                &network,
                &database,
                (initiator, responder),
                config,
                #[cfg(feature = "test-support")]
                gate.as_ref(),
            )
        })
        .await;
    } else if matches!(case, Case::Timeout | Case::KeepRunning) {
        config.timeouts =
            ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                "accepted".into(),
                ae_channels::timers::Value::Milliseconds(0.into()),
            )]))
            .unwrap();
        config.reports.keep_running = Some(matches!(case, Case::KeepRunning));
        let (mut service, mut client) = handle.start_channel_funding(responder, config).unwrap();
        if matches!(case, Case::Timeout) {
            assert!(
                matches!(service.finish(deadline()).await,Err(Error::EventTimeout(state)) if state=="accepted")
            );
            assert!(matches!(
                &client.recv(deadline()).await.unwrap().message.info,
                Payload::FsmUp(_)
            ));
            funding_termination::timeout_reports(&mut client, "accepted").await;
        } else {
            assert!(matches!(
                service
                    .finish(Instant::now() + Duration::from_millis(20))
                    .await,
                Err(Error::Timeout)
            ));
            service.stop();
            assert!(matches!(
                service.finish(deadline()).await,
                Err(Error::Stopped)
            ));
        }
        drop(initiator);
    } else {
        let mut initiator_config = config.clone();
        let mut responder_config = config;
        if let Case::SignedShutdown(options) = case {
            options.configure(&mut initiator_config, &mut responder_config);
        }
        let timer = match case {
            Case::FundingTermination(funding_termination::Case::QueuedTimeout(_)) => {
                Some("awaiting_locked")
            }
            Case::ClosingTimeout => Some("channel_closing"),
            Case::MutualLate(mutual::Late::Timeout) => Some("mutual_closing"),
            Case::MutualDepthTimeout => Some("channel_closed"),
            Case::MutualTimeout => Some("mutual_closed"),
            _ => None,
        };
        if let Some(timer) = timer {
            initiator_config.timeouts =
                ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                    timer.into(),
                    ae_channels::timers::Value::Milliseconds(0.into()),
                )]))
                .unwrap();
        }
        if let Case::TransferRejection(which) = case {
            which.configure(&mut initiator_config, &mut responder_config);
        }
        if let Case::FundingTimer(which) = case {
            which.configure(&mut initiator_config, &mut responder_config);
        }
        if let Case::Reconnect(reconnect::Case::Owned(reconnect::owned::Case::PeerCast(which))) =
            case
        {
            which.configure(&mut initiator_config, &mut responder_config);
        }
        if let Case::Reconnect(reconnect::Case::Owned(reconnect::owned::Case::Timer(which))) = case
        {
            which.configure(&mut initiator_config, &mut responder_config);
        }
        let funding_errors_enabled = initiator_config.reports.flags.enabled("error");
        let funding_info = [
            initiator_config.reports.flags.enabled("info"),
            responder_config.reports.flags.enabled("info"),
        ];
        let (mut initiator, mut a_client) = handle
            .start_channel_funding(initiator, initiator_config)
            .unwrap();
        let (mut responder, mut b_client) = handle
            .start_channel_funding(responder, responder_config)
            .unwrap();
        let closing_client = if let Case::DetachedClosing(kind) = case {
            Some((kind, opening_service::up(&mut b_client).await))
        } else {
            None
        };
        let returned_client = if let Case::TransferRejection(
            which @ (update_service::Rejection::Continuation
            | update_service::Rejection::Detached { .. }
            | update_service::Rejection::DetachedContract { .. }),
        ) = case
        {
            Some((which, opening_service::up(&mut a_client).await))
        } else {
            None
        };
        let request = signing(&mut a_client, Tag::Create).await;
        match case {
            Case::SignatureZero => {
                boxed_case(|| {
                    signatures::zero(
                        &handle,
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                    )
                })
                .await
            }
            Case::SignatureProtocol => {
                boxed_case(|| {
                    signatures::protocol(
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                    )
                })
                .await
            }
            Case::SigningMessages(options) => {
                boxed_case(|| {
                    signing_messages::run(
                        options,
                        &handle,
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                        (initiator_sender, responder_sender.unwrap()),
                    )
                })
                .await;
            }
            Case::SignedShutdown(options) => {
                boxed_case(|| {
                    signed_shutdown::run(
                        options,
                        &handle,
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                        (initiator_sender, responder_sender.unwrap()),
                    )
                })
                .await;
            }
            Case::InitialProtocol(which) => {
                boxed_case(|| {
                    initial_funding::protocol(
                        which,
                        &handle,
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                        (initiator_sender, responder_sender.unwrap()),
                    )
                })
                .await;
            }
            Case::FundingTermination(which) => {
                boxed_case(|| {
                    funding_termination::run(
                        which,
                        &handle,
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                        initiator_sender,
                    )
                })
                .await;
            }
            Case::FundingTimer(which) => {
                boxed_case(|| {
                    timers::run(
                        which,
                        &network,
                        (initiator, a_client, responder, b_client),
                        request,
                    )
                })
                .await;
            }
            Case::ClientDrop => {
                let importer = handle.importer().unwrap();
                let held = importer.service_work_wait(128 << 20).await.unwrap();
                let invalid =
                    SignedTransaction::new(request.signed().transaction().clone(), vec![]);
                let mut ticket = initiator
                    .handle
                    .submit_signature(SignTag::Create, invalid, deadline())
                    .unwrap();
                assert!(matches!(
                    ticket
                        .wait(Instant::now() + Duration::from_millis(10))
                        .await,
                    Err(CommandError::Timeout)
                ));
                drop(a_client);
                drop(held);
                assert!(matches!(
                    initiator.finish(deadline()).await,
                    Err(Error::ClientDisconnected)
                ));
                responder.stop();
                let _ = responder.finish(deadline()).await;
            }
            Case::Shutdown => {
                handle.request_shutdown();
                assert!(matches!(
                    initiator.finish(deadline()).await,
                    Err(Error::Runtime(_))
                ));
                let _ = responder.finish(deadline()).await;
            }
            Case::Abort(_)
            | Case::Inbox(_)
            | Case::RetainedStart
            | Case::SignatureMailbox
            | Case::Termination(_)
            | Case::Complete
            | Case::InitialFundingErrors
            | Case::SignedFundingErrors(_)
            | Case::FundingHistoryBackpressure
            | Case::UpdateTimeout
            | Case::DetachedPeer(_)
            | Case::TransferRejection(_)
            | Case::ChainEvents
            | Case::WatcherHistory { .. }
            | Case::ForceProgress
            | Case::ForceProgressClosing
            | Case::Closed
            | Case::ClosingTimeout
            | Case::DetachedClosing(_)
            | Case::ClosedAdjustmentDepth { .. }
            | Case::ClosedZombie
            | Case::MissingAtSignature { .. }
            | Case::ReestablishChecks
            | Case::RecoveryHalf(_)
            | Case::RecoveryPressure(_)
            | Case::RecoveryReplay
            | Case::Reconnect(_)
            | Case::Retained(_)
            | Case::RetirementOverlap(_)
            | Case::LiveReestablish(_)
            | Case::OnchainInputs
            | Case::AdjustmentPreparation
            | Case::Leave(_)
            | Case::AdjustmentFlow
            | Case::AdjustmentFailure(_)
            | Case::UnilateralPreparation
            | Case::ImmediateSettlement
            | Case::CancelledSettlement
            | Case::RejectedUnlock
            | Case::UnlockHistory
            | Case::SoloRejections
            | Case::MutualClose
            | Case::MutualFallback(_)
            | Case::MutualHistory { .. }
            | Case::MutualClosing
            | Case::MutualLate(_)
            | Case::MutualTimeout
            | Case::MutualDepthTimeout
            | Case::MutualQueued
            | Case::MutualDeadline
            | Case::MutualWrongChannel => {
                let invalid =
                    SignedTransaction::new(request.signed().transaction().clone(), vec![]);
                assert!(matches!(
                    initiator
                        .handle
                        .submit_signature(SignTag::Create, invalid, deadline())
                        .unwrap()
                        .wait(deadline())
                        .await,
                    Err(CommandError::Signature(_))
                ));
                let mut funding_error = None;
                if !funding_errors_enabled {
                    assert!(matches!(
                        a_client
                            .recv(Instant::now() + Duration::from_millis(10))
                            .await,
                        Err(ae_node::channels::client::Error::Timeout)
                    ));
                } else {
                    let error = a_client.recv(deadline()).await.unwrap();
                    assert_eq!(error.message.tag, "error");
                    assert_eq!(error.message.info, Payload::Info("bad_signature".into()));
                    if matches!(
                        case,
                        Case::AdjustmentFailure(adjustment_flow::Failure::Fatal { .. })
                    ) {
                        funding_error = Some(error.message);
                    }
                }
                if matches!(case, Case::FundingHistoryBackpressure) {
                    for _ in 0..32 {
                        let invalid =
                            SignedTransaction::new(request.signed().transaction().clone(), vec![]);
                        assert!(matches!(
                            initiator
                                .handle
                                .submit_signature(SignTag::Create, invalid, deadline())
                                .unwrap()
                                .wait(deadline())
                                .await,
                            Err(CommandError::Signature(_))
                        ));
                    }
                }
                if matches!(case, Case::InitialFundingErrors) {
                    initial_funding::before_create(&initiator_sender).await;
                }
                let one_signed = sign(&request, &network, false);
                let block_hash = *request.block_hash();
                let importer = handle.importer().unwrap();
                let held = importer.service_work_wait(128 << 20).await.unwrap();
                let mut ticket = initiator
                    .handle
                    .submit_signature(SignTag::Create, one_signed.clone(), deadline())
                    .unwrap();
                assert!(matches!(
                    ticket
                        .wait(Instant::now() + Duration::from_millis(10))
                        .await,
                    Err(CommandError::Timeout)
                ));
                drop(held);
                ticket.wait(deadline()).await.unwrap();
                assert!(matches!(
                    ticket.wait(deadline()).await,
                    Err(CommandError::Completed)
                ));
                assert!(matches!(
                    initiator
                        .finish(Instant::now() + Duration::from_millis(10))
                        .await,
                    Err(Error::Timeout)
                ));
                let request = signing(&mut b_client, Tag::FundingCreated).await;
                if matches!(case, Case::InitialFundingErrors) {
                    initial_funding::while_signing(&handle).await;
                }
                let signed = sign(&request, &network, true);
                let hash = signed.hash();
                let held = importer.service_work_wait(128 << 20).await.unwrap();
                let ticket = responder
                    .handle
                    .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
                    .unwrap();
                drop(ticket); // Accepted work survives a caller abandoning its receipt.
                drop(held);
                assert_eq!(
                    transaction_report(&mut a_client, "funding_signed").await,
                    signed.encode()
                );
                assert_eq!(
                    transaction_report(&mut b_client, "funding_created").await,
                    signed.encode()
                );
                if matches!(case, Case::InitialFundingErrors) {
                    initial_funding::awaiting_locked(&handle, &initiator_sender, &signed).await;
                }
                mine(&handle, Kind::Micro).await;
                if let Case::SignedFundingErrors(role) = case {
                    let (sender, client) = match role {
                        ae_channels::noise::Role::Initiator => {
                            (responder_sender.as_ref().unwrap(), &mut a_client)
                        }
                        ae_channels::noise::Role::Responder => (&initiator_sender, &mut b_client),
                    };
                    assert_eq!(
                        transaction_report(client, "channel_changed").await,
                        signed.encode()
                    );
                    initial_funding::signed_wait(&handle, role, sender, &signed).await;
                }
                mine(&handle, Kind::Key).await;
                // Keep the join's two large session results in one separately
                // allocated future, outside the shared dispatcher's poll frame.
                let (a, b) = boxed_case(|| async {
                    tokio::join!(initiator.finish(deadline()), responder.finish(deadline()))
                })
                .await;
                let mut a = a.unwrap();
                let mut b = b.unwrap();
                if let Case::SignedFundingErrors(role) = case {
                    let owner = match role {
                        ae_channels::noise::Role::Initiator => &mut a,
                        ae_channels::noise::Role::Responder => &mut b,
                    };
                    initial_funding::signed_funding_handoff(owner);
                }
                if matches!(
                    case,
                    Case::Complete
                        | Case::InitialFundingErrors
                        | Case::SignedFundingErrors(_)
                        | Case::FundingHistoryBackpressure
                        | Case::SignatureMailbox
                        | Case::Inbox(_)
                ) {
                    if matches!(case, Case::Complete) {
                        history::funding_receipt(&a, &database, &signed);
                        history::funding_receipt(&b, &database, &signed);
                    }
                    history::check(&a, "initiator", &one_signed, &signed, block_hash);
                    history::check(&b, "responder", &one_signed, &signed, block_hash);
                }
                for established in [&a, &b] {
                    assert_eq!(
                        established
                            .channel
                            .negotiation()
                            .ledger()
                            .latest_signed()
                            .unwrap()
                            .1
                            .hash(),
                        hash
                    );
                    assert_eq!(established.pending_inputs(), 0);
                    let cached = established.channel.cache().fetch(deadline()).await.unwrap();
                    assert_eq!(cached.state.latest_signed().unwrap().1.hash(), hash);
                    assert_eq!(
                        cached.options["last_channel_change"],
                        [vec![1], hash.0.to_vec()].concat()
                    );
                }
                for (client, info_enabled) in
                    [&mut a_client, &mut b_client].into_iter().zip(funding_info)
                {
                    let mut infos = vec![];
                    loop {
                        let message = client.recv(deadline()).await.unwrap();
                        match &message.message.info {
                            Payload::Info(info) => infos.push(info.clone()),
                            Payload::Signed(raw) => {
                                assert_eq!(raw.as_ref(), signed.encode());
                                break;
                            }
                            _ => (),
                        }
                    }
                    if info_enabled {
                        assert_eq!(infos, vec!["own_funding_locked", "funding_locked", "open"]);
                    } else {
                        assert!(infos.is_empty());
                    }
                }
                let channel = a.channel.id();
                let pair = Box::new((a, b));
                if let Case::Abort(which) = case {
                    with_established(pair, |a, b| {
                        abort::run(
                            which,
                            &handle,
                            &database,
                            &network,
                            (a, b, a_client, b_client),
                        )
                    })
                    .await;
                } else if matches!(case, Case::RetainedStart) {
                    with_established(pair, |a, b| {
                        retained_start::run(&handle, a, b, initiator.handle.clone(), signed)
                    })
                    .await;
                } else if let Case::Inbox(which) = case {
                    with_established(pair, |a, b| {
                        inbox::run(
                            which,
                            &handle,
                            &network,
                            (a, b, a_client, b_client),
                            initiator.handle.clone(),
                            signed,
                        )
                    })
                    .await;
                } else if matches!(case, Case::SignatureMailbox) {
                    with_established(pair, |a, b| {
                        signatures::mailbox(
                            &handle,
                            &network,
                            (a, b, a_client, b_client),
                            initiator.handle.clone(),
                            signed,
                        )
                    })
                    .await;
                } else if let Case::Termination(which) = case {
                    with_established(pair, |a, b| {
                        termination::run(
                            which,
                            &handle,
                            &network,
                            a,
                            b,
                            (a_client, b_client),
                            #[cfg(feature = "test-support")]
                            &budget,
                        )
                    })
                    .await;
                } else if matches!(case, Case::Complete) {
                    let (a, b) = with_established(pair, |a, b| {
                        updates::run(&handle, &network, a, b, &mut a_client, &mut b_client)
                    })
                    .await;
                    boxed_case(|| update_service::run(&handle, &network, a, b, a_client, b_client))
                        .await;
                } else if matches!(
                    case,
                    Case::FundingHistoryBackpressure
                        | Case::InitialFundingErrors
                        | Case::SignedFundingErrors(_)
                ) {
                    let (a, b) = *pair;
                    if matches!(case, Case::InitialFundingErrors) {
                        initial_funding::after_open(&a, &b);
                    }
                    a.shutdown().await;
                    b.shutdown().await;
                } else if matches!(case, Case::OnchainInputs) {
                    let (a, b) = with_established(pair, |a, b| {
                        updates::run(&handle, &network, a, b, &mut a_client, &mut b_client)
                    })
                    .await;
                    boxed_case(|| onchain_inputs::run(&handle, a, b)).await;
                } else if matches!(case, Case::AdjustmentPreparation) {
                    with_established(pair, |a, b| {
                        adjustment::run(&handle, &database, &network, a, b)
                    })
                    .await;
                } else if matches!(case, Case::ReestablishChecks) {
                    with_established(pair, |a, b| {
                        reestablish::checks(&handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else if let Case::RecoveryHalf(owned) = case {
                    with_established(pair, |a, b| {
                        recovery_half::run(owned, &handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else if let Case::RecoveryPressure(pressure) = case {
                    with_established(pair, |a, b| {
                        recovery_half::pressure(pressure, &handle, &network, a, b, a_client)
                    })
                    .await;
                } else if matches!(case, Case::RecoveryReplay) {
                    with_established(pair, |a, b| {
                        recovery::run(&handle, &database, &network, a, b)
                    })
                    .await;
                } else if let Case::Reconnect(which) = case {
                    with_established(pair, |a, b| {
                        reconnect::run(which, &handle, &database, &network, a, b)
                    })
                    .await;
                } else if let Case::Retained(which) = case {
                    with_established(pair, |a, b| {
                        retained::run(which, &handle, &network, a, b, b_client)
                    })
                    .await;
                } else if let Case::LiveReestablish(scenario) = case {
                    with_established(pair, |a, b| {
                        live_reestablish::run(
                            scenario,
                            &handle,
                            &network,
                            a,
                            b,
                            (a_client, b_client),
                        )
                    })
                    .await;
                } else if let Case::RetirementOverlap(closing) = case {
                    with_established(pair, |a, b| {
                        retirement_overlap::run(
                            &handle,
                            &network,
                            a,
                            b,
                            b_client,
                            budget.clone(),
                            closing,
                        )
                    })
                    .await;
                } else if let Case::Leave(which) = case {
                    with_established(pair, |a, b| {
                        leave::run(
                            which,
                            &handle,
                            &network,
                            a,
                            b,
                            (a_client, b_client),
                            #[cfg(feature = "test-support")]
                            gate.as_ref(),
                        )
                    })
                    .await;
                } else if matches!(case, Case::AdjustmentFlow) {
                    with_established(pair, |a, b| {
                        adjustment_flow::run(&handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else if let Case::AdjustmentFailure(failure) = case {
                    with_established(pair, |a, b| {
                        adjustment_flow::failure(
                            failure,
                            &handle,
                            &network,
                            (a, b),
                            (a_client, b_client),
                            funding_error,
                            #[cfg(feature = "test-support")]
                            gate.as_ref(),
                        )
                    })
                    .await;
                } else if let Some((kind, token)) = closing_client {
                    with_established(pair, |a, b| {
                        closing_timeout::detached(
                            &handle,
                            &network,
                            (a, b, a_client, b_client),
                            kind,
                            token,
                        )
                    })
                    .await;
                } else if matches!(case, Case::ClosingTimeout) {
                    with_established(pair, |a, b| {
                        closing_timeout::run(&handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else if matches!(case, Case::MutualQueued) {
                    with_established(pair, |a, b| {
                        mutual::queued(&handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else if matches!(case, Case::MutualDeadline) {
                    with_established(pair, |a, b| {
                        mutual::queued_deadline(&handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else if let Case::MutualFallback(scenario) = case {
                    with_established(pair, |a, b| {
                        mutual::fallback::run(
                            scenario,
                            &handle,
                            &database,
                            &network,
                            (a, b, a_client, b_client),
                        )
                    })
                    .await;
                } else if matches!(case, Case::MutualWrongChannel) {
                    with_established(pair, |a, b| mutual::wrong_channel(&handle, a, b)).await;
                } else if matches!(
                    case,
                    Case::MutualClose
                        | Case::MutualHistory { .. }
                        | Case::MutualClosing
                        | Case::MutualLate(_)
                        | Case::MutualTimeout
                        | Case::MutualDepthTimeout
                ) {
                    with_established(pair, |a, b| {
                        mutual::run(&handle, &network, a, b, a_client, b_client, case)
                    })
                    .await;
                } else if let Some((which, token)) = returned_client {
                    with_established(pair, |a, b| {
                        update_service::continuation(
                            which,
                            &handle,
                            &network,
                            (a, b, a_client, b_client),
                            token,
                        )
                    })
                    .await;
                } else if let Case::TransferRejection(which) = case {
                    with_established(pair, |a, b| {
                        update_service::rejection(which, &handle, a, b, a_client, b_client)
                    })
                    .await;
                } else if let Case::DetachedPeer(change) = case {
                    with_established(pair, |a, b| {
                        detached_peer::run(change, &handle, &network, (a, b, a_client, b_client))
                    })
                    .await;
                } else if matches!(case, Case::UpdateTimeout) {
                    with_established(pair, |a, b| {
                        update_service::timeout(&handle, &network, a, b, a_client, b_client)
                    })
                    .await;
                } else {
                    with_established(pair, |a, b| {
                        chain_events::run(
                            case,
                            &database,
                            &handle,
                            &network,
                            a,
                            b,
                            a_client,
                            b_client,
                            #[cfg(feature = "test-support")]
                            gate.as_ref(),
                        )
                    })
                    .await;
                }
                // Owner retirement persists both recoverable states and starts
                // the cache's independent close watch. That watch belongs to
                // the node and must survive the channel sessions shutting down.
                if !matches!(
                    case,
                    Case::Termination(termination::Case::Runtime)
                        | Case::Inbox(inbox::Case::BusyTimeout {
                            action: inbox::Busy::ShutdownBeforeDebug
                        })
                        | Case::Reconnect(reconnect::Case::Owned(reconnect::owned::Case::Shutdown))
                ) {
                    let cached = handle
                        .channel_cache_status(channel, deadline())
                        .await
                        .unwrap();
                    assert!(cached.state.in_ram.is_empty());
                    assert_eq!(cached.state.on_disk.len(), 2);
                    assert!(cached.close_watch_pending);
                }
            }
            _ => unreachable!(),
        }
    }
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    handle.request_shutdown();
    let stopped = running.wait().await.unwrap().status();
    assert!(stopped.joined && stopped.failure.is_none(), "{stopped:?}");
    assert_eq!(handle.channel_watch_count(), 0);
}
