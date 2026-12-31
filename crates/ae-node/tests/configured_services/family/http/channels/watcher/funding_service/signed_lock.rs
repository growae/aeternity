use super::*;
use ae_channels::{
    codec::{self, Message},
    funding::exchange::Failure,
    noise::Role,
};
use ae_execution::channels::state::Signed;
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistoryValue},
    funding_service::{Established, Running},
    update_service::Reply,
};

const TEMPORARY: [u8; 32] = [9; 32];
const OTHER: [u8; 32] = [10; 32];

#[derive(Clone, Copy)]
pub(super) enum Options {
    Reject(Reject),
    Recovery(Recovery),
    Early(Early, bool),
    Change { after_depth: bool, report: bool },
    Snapshot(Role, Snapshot),
    Force(Role, Timing),
    Closing(Role, Timing),
    Closed(Role, Closure),
    FeeDepth { role: Role, factor: u64 },
}

#[derive(Clone, Copy)]
pub(super) enum Timing {
    BeforeDepth,
    AfterDepth,
    PeerFirst,
}

#[derive(Clone, Copy)]
pub(super) enum Closure {
    EarlyPeer,
    KeepRunning { info: bool },
    AssumeClose,
    AssumedFunding,
    Rollback,
    Fork(Fork),
    Timeout,
}

#[derive(Clone, Copy)]
pub(super) enum Fork {
    Reincluded,
    OtherClose,
    Deposit,
}

#[tokio::test]
async fn funding_closed_fork_reincluded_close_keeps_txfee_depth_at_its_new_height() {
    closure_cases(Closure::Fork(Fork::Reincluded)).await;
}

#[tokio::test]
async fn funding_closed_fork_other_close_does_not_replace_the_watch() {
    closure_cases(Closure::Fork(Fork::OtherClose)).await;
}

#[tokio::test]
async fn funding_closed_fork_restored_deposit_reports_the_actual_zombie_change() {
    closure_cases(Closure::Fork(Fork::Deposit)).await;
}

#[tokio::test]
async fn funding_closed_keep_running_responder_survives_repeated_idle_timeouts() {
    for info in [true, false] {
        super::run(Case::SignedLock(Options::Closed(
            Role::Responder,
            Closure::KeepRunning { info },
        )))
        .await;
    }
}

async fn closure_cases(case: Closure) {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Closed(role, case))).await;
    }
}

#[tokio::test]
async fn funding_closed_supersedes_funding_depth_and_an_early_peer_lock() {
    closure_cases(Closure::EarlyPeer).await;
}

#[tokio::test]
async fn funding_closed_after_local_lock_accepts_assumed_close_depth() {
    closure_cases(Closure::AssumeClose).await;
}

#[tokio::test]
async fn funding_closed_reports_late_assumed_funding_before_confirmation() {
    closure_cases(Closure::AssumedFunding).await;
}

#[tokio::test]
async fn funding_closed_rollback_reports_zombie_instead_of_reopening() {
    closure_cases(Closure::Rollback).await;
}

#[tokio::test]
async fn funding_closed_owns_its_timeout_even_for_the_responder() {
    closure_cases(Closure::Timeout).await;
}

#[tokio::test]
async fn funding_closing_before_depth_keeps_the_prior_termination_history() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Closing(
            role,
            Timing::BeforeDepth,
        )))
        .await;
    }
}

#[tokio::test]
async fn funding_closing_before_depth_does_not_replay_an_early_peer_lock() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Closing(role, Timing::PeerFirst))).await;
    }
}

#[tokio::test]
async fn funding_closing_after_depth_still_has_no_signed_round() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Closing(role, Timing::AfterDepth))).await;
    }
}

#[tokio::test]
async fn funding_force_before_depth_replays_in_signed() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Force(role, Timing::BeforeDepth))).await;
    }
}

#[tokio::test]
async fn funding_force_after_depth_keeps_the_pending_create() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Force(role, Timing::AfterDepth))).await;
    }
}

#[tokio::test]
async fn funding_force_after_early_peer_lock_replays_in_open() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Force(role, Timing::PeerFirst))).await;
    }
}

#[tokio::test]
async fn funding_snapshot_txfee_uses_new_price_and_fee_before_peer_lock() {
    super::run(Case::SignedLock(Options::FeeDepth {
        role: Role::Initiator,
        factor: 10,
    }))
    .await;
}

#[tokio::test]
async fn funding_snapshot_txfee_keeps_its_registered_depth_through_handoff() {
    super::run(Case::SignedLock(Options::FeeDepth {
        role: Role::Responder,
        factor: 10,
    }))
    .await;
}

#[tokio::test]
async fn funding_snapshot_txfee_zero_factor_still_requires_one_key() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::FeeDepth { role, factor: 0 })).await;
    }
}

#[derive(Clone, Copy)]
pub(super) enum Snapshot {
    Conflict,
    WhileSigned,
    AfterHandoff,
}

#[tokio::test]
async fn funding_snapshot_before_depth_is_a_conflicting_change() {
    super::run(Case::SignedLock(Options::Snapshot(
        Role::Initiator,
        Snapshot::Conflict,
    )))
    .await;
}

#[tokio::test]
async fn funding_snapshot_depth_reports_only_the_local_origin_while_waiting_for_peer() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Snapshot(
            role,
            Snapshot::WhileSigned,
        )))
        .await;
    }
}

#[tokio::test]
async fn funding_snapshot_depth_follows_the_watcher_into_the_open_channel() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Snapshot(
            role,
            Snapshot::AfterHandoff,
        )))
        .await;
    }
}

#[tokio::test]
async fn funding_change_before_depth_reports_and_sends_error_once() {
    for report in [true, false] {
        super::run(Case::SignedLock(Options::Change {
            after_depth: false,
            report,
        }))
        .await;
    }
}

#[tokio::test]
async fn funding_change_after_depth_preserves_the_pending_peer_lock() {
    super::run(Case::SignedLock(Options::Change {
        after_depth: true,
        report: true,
    }))
    .await;
}

#[derive(Clone, Copy)]
pub(super) enum Early {
    Unknown,
    Old,
    New,
    WrongState,
    WrongType,
    StaleCreated,
    StaleSigned,
    MissingGa(Role),
    Incomplete(Role),
    Envelope(Role, Envelope),
    WrongUpdate,
    UpdateRecord(adjustment_flow::Record),
}
#[derive(Clone, Copy)]
pub(super) enum Envelope {
    Bare,
    UnknownVersion,
    MissingTransaction,
}
impl Envelope {
    fn body(self, transaction: &Signed) -> Vec<u8> {
        use ae_codec::rlp::{self, Rlp};
        let bytes = transaction.encode();
        let Rlp::List(mut fields) = rlp::decode(&bytes).unwrap() else {
            panic!("transaction envelope")
        };
        match self {
            Self::Bare => return transaction.transaction().encode(),
            Self::UnknownVersion => fields[1] = Rlp::Bytes(&[2]),
            Self::MissingTransaction => {
                fields.pop().unwrap();
            }
        }
        rlp::encode(&Rlp::List(fields))
    }
    fn expected(self) -> ae_codec::object::ObjectError {
        use ae_codec::object::ObjectError;
        match self {
            Self::Bare => ObjectError::WrongTag,
            Self::UnknownVersion => ObjectError::WrongVersion,
            Self::MissingTransaction => ObjectError::FieldCount,
        }
    }
}

// OTP serialized a create wrapped by its initiator and then its responder.
// Both accounts are absent from this node. The outer lookup raises inside
// the callback's transaction check, before a signature decision or pin check.
fn nested_ga_create() -> Vec<u8> {
    hex::decode(concat!(
        "f8fb0b01c0b8f6f8f45102a1017422b9887598068e32c4448a949adb290d0f4e35b9e01b",
        "0ee5f1a1e600fe26748003865af3107a4000822710843b9aca00b8bdf8bb0b01c0b8b6f8",
        "b45102a1014cb5abf6ad79fbf5abbccafcc269d85cd2651ed4b885b5869f241aedf0a5ba",
        "298003865af3107a4000822710843b9aca00b87df87b0b01c0b876f8743201a1014cb5ab",
        "f6ad79fbf5abbccafcc269d85cd2651ed4b885b5869f241aedf0a5ba2964a1017422b988",
        "7598068e32c4448a949adb290d0f4e35b9e01b0ee5f1a1e600fe267432070a0085e8d4a5",
        "1000c0a009982093990927a60205cc22da6f5a44450b30e84d2f802d0fddd77d0b790b6a",
        "08",
    ))
    .unwrap()
}

#[tokio::test]
async fn funding_rejections_preserve_nested_ga_lookup_failures_in_both_callbacks() {
    for role in [Role::Responder, Role::Initiator] {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(
                Early::MissingGa(role),
                info,
            )))
            .await;
        }
    }
}

#[tokio::test]
async fn funding_rejections_report_incomplete_signing_and_close_normally() {
    for role in [Role::Responder, Role::Initiator] {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(
                Early::Incomplete(role),
                info,
            )))
            .await;
        }
    }
}

#[tokio::test]
async fn funding_rejections_distinguish_transaction_decode_errors_in_both_callbacks() {
    for role in [Role::Initiator, Role::Responder] {
        for envelope in [
            Envelope::Bare,
            Envelope::UnknownVersion,
            Envelope::MissingTransaction,
        ] {
            for info in [true, false] {
                super::run(Case::SignedLock(Options::Early(
                    Early::Envelope(role, envelope),
                    info,
                )))
                .await;
            }
        }
    }
}
#[tokio::test]
async fn nested_update_suffix_survives_funding_termination_with_or_without_info() {
    for record in adjustment_flow::Record::SUFFIXES {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(
                Early::UpdateRecord(record),
                info,
            )))
            .await;
        }
    }
}

#[tokio::test]
async fn peer_funding_update_frames_preserve_native_exit_and_history() {
    for record in adjustment_flow::Record::FRAMES {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(
                Early::UpdateRecord(record),
                info,
            )))
            .await;
        }
    }
}

#[tokio::test]
async fn funding_rejections_preserve_update_record_exceptions_before_transaction_decoding() {
    use adjustment_flow::Record;
    for record in [
        Record::LegacyMeta,
        Record::MissingMeta,
        Record::MissingAmount,
        Record::ExtraMeta,
    ] {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(
                Early::UpdateRecord(record),
                info,
            )))
            .await;
        }
    }
}
#[tokio::test]
async fn funding_rejections_decode_updates_outside_the_transaction_catch() {
    for info in [true, false] {
        super::run(Case::SignedLock(Options::Early(Early::WrongUpdate, info))).await;
    }
}

#[tokio::test]
async fn funding_rejections_preserve_the_close_atom_notice_and_prior_history() {
    for case in [
        Early::Unknown,
        Early::Old,
        Early::New,
        Early::WrongState,
        Early::WrongType,
        Early::StaleCreated,
        Early::StaleSigned,
    ] {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(case, info))).await;
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Reject {
    role: Role,
    temporary: bool,
    final_id: bool,
    queued: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Recovery {
    after_depth: bool,
    timeout: bool,
    keep_running: bool,
    info: bool,
    debug: bool,
}

#[tokio::test]
async fn initiator_rejects_mismatched_peer_lock_once() {
    cases(Role::Initiator).await;
}

#[tokio::test]
async fn responder_rejects_mismatched_peer_lock_once() {
    cases(Role::Responder).await;
}

async fn cases(role: Role) {
    for (temporary, final_id) in [(true, false), (false, true), (true, true)] {
        for queued in [false, true] {
            super::run(Case::SignedLock(Options::Reject(Reject {
                role,
                temporary,
                final_id,
                queued,
            })))
            .await;
        }
    }
}

#[tokio::test]
async fn responder_timeout_before_peer_lock_never_recovers_an_unsigned_state() {
    recovery_cases(true).await;
}

#[tokio::test]
async fn responder_peer_loss_before_both_locks_preserves_native_termination_history() {
    recovery_cases(false).await;
}

async fn recovery_cases(timeout: bool) {
    for after_depth in [false, true] {
        for keep_running in [false, true] {
            for info in [true, false] {
                for debug in [true, false] {
                    super::run(Case::SignedLock(Options::Recovery(Recovery {
                        after_depth,
                        timeout,
                        keep_running,
                        info,
                        debug,
                    })))
                    .await;
                }
            }
        }
    }
}

#[cfg(feature = "test-support")]
mod blocked {
    use super::*;
    use tokio::sync::OwnedSemaphorePermit;

    #[tokio::test]
    async fn initiator_reports_temporary_id_before_peer_credit() {
        reject(Role::Initiator, true, false).await;
    }

    #[tokio::test]
    async fn responder_reports_final_id_before_peer_credit() {
        reject(Role::Responder, false, true).await;
    }

    #[tokio::test]
    async fn responder_prefers_temporary_id_when_both_mismatch_and_info_is_muted() {
        reject(Role::Responder, true, true).await;
    }

    async fn reject(role: Role, temporary: bool, final_id: bool) {
        let case = Case::SignedLock(Options::Reject(Reject {
            role,
            temporary,
            final_id,
            queued: false,
        }));
        boxed_case(|| super::super::run_inner(case, Some(role))).await;
    }

    #[tokio::test]
    async fn unexpected_change_reports_before_peer_credit() {
        for report in [true, false] {
            let case = Case::SignedLock(Options::Change {
                after_depth: false,
                report,
            });
            boxed_case(|| super::super::run_inner(case, Some(Role::Initiator))).await;
        }
    }

    pub(super) async fn hold(gate: Option<&Budget>) -> Option<OwnedSemaphorePermit> {
        let budget = gate?;
        within(async {
            while budget.available().1 != 8 << 20 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        Some(budget.hold_all_but_one_outgoing_credit())
    }

    // The generic error is a cast. The local client must see termination
    // while the session is still waiting to write that frame.
    pub(super) async fn collect(
        gate: Option<&Budget>,
        held: Option<OwnedSemaphorePermit>,
        client: &mut Receiver,
        count: usize,
        early: &mut std::collections::VecDeque<client::Received>,
    ) -> Option<(usize, usize)> {
        let budget = gate?;
        assert!(held.is_some());
        let until = Instant::now() + Duration::from_secs(3);
        let ready = tokio::time::timeout_at(until, async {
            while budget.available().1 != 0 {
                tokio::task::yield_now().await;
            }
            for _ in 0..count {
                let Ok(item) = client.recv(until).await else {
                    return false;
                };
                early.push_back(item);
            }
            budget.available().1 == 0
        })
        .await
        .unwrap_or(false);
        // Drain the transport and owner even on the failing baseline.
        drop(held);
        (!ready).then_some((early.len(), count))
    }

    pub(super) async fn verify(gate: Option<&Budget>, late: Option<(usize, usize)>) {
        if let Some(budget) = gate {
            within(async {
                while budget.available() != (8 << 20, 8 << 20) {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            if let Some((seen, expected)) = late {
                panic!("before peer credit release received {seen} of {expected} reports");
            }
        }
    }
}

async fn notice(
    early: &mut std::collections::VecDeque<client::Received>,
    receiver: &mut Receiver,
) -> client::Received {
    match early.pop_front() {
        Some(item) => item,
        None => receiver.recv(deadline()).await.unwrap(),
    }
}

// Keep one real owner and observe its peer directly. This lets the test
// distinguish a generic error followed by EOF from a bare disconnect.
pub(super) async fn run(
    options: Options,
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    database: &Arc<ae_storage::Database>,
    (initiator, receiver): (opening::Accepted, opening::Accepted),
    mut config: Config,
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    let (role, report, info, debug) = match options {
        Options::Closed(role, Closure::KeepRunning { info }) => {
            config.reports.keep_running = Some(true);
            config.timeouts =
                ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                    "channel_closed".into(),
                    ae_channels::timers::Value::Milliseconds(10.into()),
                )]))
                .unwrap();
            (role, true, info, true)
        }
        Options::Closed(role, Closure::Fork(_)) | Options::FeeDepth { role, .. } => {
            miner_price(node, 1_000_000_000).await;
            config.create.fee = Some(CREATE_FEE.into());
            (role, true, true, true)
        }
        Options::Closed(role, case) => {
            if matches!(case, Closure::Timeout) {
                config.timeouts =
                    ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                        "channel_closed".into(),
                        ae_channels::timers::Value::Milliseconds(0.into()),
                    )]))
                    .unwrap();
            }
            (role, true, true, true)
        }
        Options::Change { report, .. } => (Role::Initiator, report, true, true),
        Options::Snapshot(role, _) | Options::Force(role, _) | Options::Closing(role, _) => {
            (role, true, true, true)
        }
        Options::Reject(o) => (o.role, !o.queued, !(o.temporary && o.final_id), true),
        Options::Early(case, info) => {
            let role = match case {
                Early::StaleSigned => Role::Initiator,
                Early::Envelope(role, _) | Early::Incomplete(role) | Early::MissingGa(role) => role,
                Early::Old => {
                    config.pin.not_older_than = 0.into();
                    Role::Responder
                }
                Early::New => {
                    config.pin.not_newer_than = 1.into();
                    Role::Responder
                }
                _ => Role::Responder,
            };
            (role, true, info, true)
        }
        Options::Recovery(o) => {
            config.reports.keep_running = Some(o.keep_running);
            if o.timeout {
                let state = if o.after_depth {
                    "signed"
                } else {
                    "awaiting_locked"
                };
                config.timeouts =
                    ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                        state.into(),
                        ae_channels::timers::Value::Milliseconds(0.into()),
                    )]))
                    .unwrap();
            }
            (Role::Responder, true, o.info, o.debug)
        }
    };
    let (local, mut peer) = match role {
        Role::Initiator => (initiator, receiver),
        Role::Responder => (receiver, initiator),
    };
    config.reports.log_keep = 64;
    config.reports.flags.set("debug", debug).unwrap();
    config.reports.flags.set("error", report).unwrap();
    config.reports.flags.set("info", info).unwrap();
    let (mut owner, mut client) = node.start_channel_funding(local, config).unwrap();
    let sender = peer.sender();
    let signed = match role {
        Role::Initiator => {
            let request = signing(&mut client, Tag::Create).await;
            let half = sign(&request, network, false);
            let both = sign(&request, network, true);
            owner
                .handle
                .submit_signature(SignTag::Create, half.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let created = within(peer.receive()).await.unwrap();
            let Message::FundingCreated(msg) = created.message().unwrap() else {
                panic!("missing funding_created")
            };
            assert_eq!(msg.channel_id, TEMPORARY);
            assert_eq!(msg.tx, half.encode());
            let stale = matches!(options, Options::Early(Early::StaleSigned, _));
            let bytes = match options {
                // The peer returned the proposal without adding its signature.
                Options::Early(Early::Incomplete(_), _) => half.encode(),
                Options::Early(Early::MissingGa(_), _) => nested_ga_create(),
                Options::Early(Early::Envelope(_, envelope), _) => envelope.body(&both),
                _ => both.encode(),
            };
            initial_funding::send(
                &sender,
                &Message::FundingSigned(codec::Signed {
                    channel_id: if stale { &OTHER } else { msg.channel_id },
                    block_hash: msg.block_hash,
                    tx: &bytes,
                }),
            )
            .await;
            if let Options::Early(case, _) = options {
                let channel = ae_execution::channels::channel_key(&both).unwrap();
                case.check(info, Some(channel), owner, client).await;
                assert!(within(peer.receive()).await.is_none());
                peer.shutdown().await;
                assert!(node.channel_by_role(TEMPORARY, role).unwrap().is_none());
                return;
            }
            assert_eq!(
                transaction_report(&mut client, "funding_signed").await,
                both.encode()
            );
            both
        }
        Role::Responder => {
            let request = node
                .prepare_channel_create(
                    &peer,
                    &ae_channels::funding::Options {
                        fee: Some(
                            if matches!(
                                options,
                                Options::FeeDepth { .. } | Options::Closed(_, Closure::Fork(_))
                            ) {
                                CREATE_FEE
                            } else {
                                100_000_000_000_000u64
                            }
                            .into(),
                        ),
                        ..Default::default()
                    },
                    &Default::default(),
                    Default::default(),
                    deadline(),
                )
                .await
                .unwrap();
            let mut tx = request.transaction().transaction().clone();
            let mut id = TEMPORARY;
            let mut block_hash = *request.block_hash();
            if let Options::Early(case, _) = options {
                match case {
                    Early::Unknown => block_hash = [99; 32],
                    Early::Old => block_hash = *peer.negotiation().chain_hash(),
                    Early::New => assert_ne!(block_hash, *peer.negotiation().chain_hash()),
                    Early::StaleCreated => id = OTHER,
                    Early::WrongState | Early::WrongType => tx = case.proposal(tx),
                    Early::WrongUpdate
                    | Early::UpdateRecord(_)
                    | Early::MissingGa(_)
                    | Early::Incomplete(_)
                    | Early::Envelope(_, _) => (),
                    Early::StaleSigned => unreachable!(),
                }
            }
            let mut bytes = network.signing_prefix(false);
            bytes.extend(tx.encode());
            let half = SignedTransaction::new(tx, vec![payer().sign(&bytes)]);
            let body = match options {
                // The create envelope is valid but still awaits the first signature.
                Options::Early(Early::Incomplete(_), _) => request.transaction().encode(),
                Options::Early(Early::MissingGa(_), _) => nested_ga_create(),
                Options::Early(Early::Envelope(_, envelope), _) => envelope.body(&half),
                _ => half.encode(),
            };
            let updates = match options {
                Options::Early(Early::WrongUpdate, _) => vec![half.transaction().encode()],
                Options::Early(Early::UpdateRecord(record), _) => vec![
                    ae_tx::channels::Update::Meta {
                        data: b"prior".to_vec(),
                    }
                    .encode(),
                    record.sample().0,
                ],
                _ => vec![],
            };
            initial_funding::send(
                &sender,
                &Message::FundingCreated(codec::Created {
                    channel_id: &id,
                    block_hash: &block_hash,
                    tx: &body,
                    updates: updates.iter().map(Vec::as_slice).collect(),
                }),
            )
            .await;
            if let Options::Early(case, _) = options {
                case.check(info, None, owner, client).await;
                assert!(within(peer.receive()).await.is_none());
                peer.shutdown().await;
                assert!(node.channel_by_role(TEMPORARY, role).unwrap().is_none());
                return;
            }
            let request = signing(&mut client, Tag::FundingCreated).await;
            let both = sign(&request, network, true);
            owner
                .handle
                .submit_signature(SignTag::FundingCreated, both.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let ack = within(peer.receive()).await.unwrap();
            let Message::FundingSigned(msg) = ack.message().unwrap() else {
                panic!("missing funding_signed")
            };
            assert_eq!(msg.channel_id, TEMPORARY);
            assert_eq!(msg.tx, both.encode());
            assert_eq!(
                transaction_report(&mut client, "funding_created").await,
                both.encode()
            );
            both
        }
    };
    let channel = ae_execution::channels::channel_key(&signed).unwrap();
    assert_ne!(channel, OTHER);
    assert_ne!(channel, TEMPORARY);
    let options = match options {
        Options::Reject(options) => options,
        Options::Early(..) => unreachable!(),
        Options::Closed(role, case) => {
            boxed_case(|| {
                pending_closed(
                    node,
                    network,
                    database,
                    (peer, owner, client),
                    channel,
                    signed,
                    (role, case),
                )
            })
            .await;
            return;
        }
        Options::FeeDepth { role, factor } => {
            boxed_case(|| {
                fee_depth(
                    node,
                    network,
                    (peer, owner, client),
                    channel,
                    signed,
                    role,
                    factor,
                )
            })
            .await;
            return;
        }
        Options::Change { .. }
        | Options::Snapshot(..)
        | Options::Force(..)
        | Options::Closing(..) => {
            boxed_case(|| {
                funding_change(
                    node,
                    network,
                    (peer, owner, client),
                    channel,
                    signed,
                    options,
                    #[cfg(feature = "test-support")]
                    gate,
                )
            })
            .await;
            return;
        }
        Options::Recovery(options) => {
            options
                .check(node, peer, owner, client, channel, signed.hash())
                .await;
            return;
        }
    };
    let commands = node
        .channel_by_role(TEMPORARY, role)
        .unwrap()
        .unwrap()
        .commands;
    let bad = Message::FundingLocked {
        temporary_channel_id: if options.temporary {
            &OTHER
        } else {
            &TEMPORARY
        },
        channel_id: if options.final_id { &OTHER } else { &channel },
    };
    if options.queued {
        initial_funding::send(&sender, &bad).await;
        pending_marker(&peer, &mut client, role, channel).await;
    }
    let Reply::History(before) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing funding history")
    };
    assert!(matches!(
        commands
            .assume_minimum_depth(signed.hash(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap(),
        Reply::Done
    ));
    let own = if info {
        let message = client.recv(deadline()).await.unwrap().message;
        assert_eq!(message.channel, Some(channel));
        assert_eq!(message.info, Payload::Info("own_funding_locked".into()));
        Some(message)
    } else {
        None
    };
    let lock = within(peer.receive()).await.unwrap();
    assert_eq!(
        lock.message().unwrap(),
        Message::FundingLocked {
            temporary_channel_id: &TEMPORARY,
            channel_id: &channel,
        }
    );
    #[cfg(feature = "test-support")]
    let held = blocked::hold(gate).await;
    if !options.queued {
        initial_funding::send(&sender, &bad).await;
    }

    let mut early = std::collections::VecDeque::new();
    #[cfg(feature = "test-support")]
    let late = blocked::collect(
        gate,
        held,
        &mut client,
        1 + usize::from(info) + usize::from(report),
        &mut early,
    )
    .await;
    // Native check_funding_locked_msg checks the temporary ID first.
    let reason = if options.temporary {
        "temporary_channel_id_mismatch"
    } else {
        "channel_id_mismatch"
    };
    let frame = within(peer.receive()).await.expect("generic peer error");
    let expected = Message::Error(codec::Data {
        channel_id: &channel,
        data: reason.as_bytes(),
    });
    assert_eq!(frame.message().unwrap(), expected);
    assert_eq!(frame.bytes(), expected.encode(Default::default()).unwrap());
    let error = if report {
        let message = notice(&mut early, &mut client).await.message;
        assert_eq!(message.channel, Some(channel));
        assert_eq!(message.tag, "error");
        assert_eq!(message.info, Payload::Info(reason.into()));
        Some(message)
    } else {
        None
    };
    if info {
        let died = notice(&mut early, &mut client).await.message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.tag, "info");
        assert_eq!(died.info, Payload::Died(ExitReason::Error(reason.into())));
    }
    let debug = notice(&mut early, &mut client).await.message;
    assert_eq!(debug.channel, Some(channel));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing terminal log")
    };
    let mut log = entries.iter();
    if let Some(error) = &error {
        assert_eq!(log.next().unwrap().entry.value.as_report(), Some(error));
    }
    let close = &log.next().unwrap().entry;
    assert_eq!(close.operation, "evt");
    assert_eq!(close.tag, "close");
    assert_eq!(
        close.value.as_ref(),
        &HistoryValue::Event(Event::CloseError(reason.into()))
    );
    let sent = &log.next().unwrap().entry;
    assert_eq!(sent.operation, "snd");
    assert_eq!(sent.tag, "funding_locked");
    assert!(
        matches!(sent.value.as_ref(), HistoryValue::Peer(msg) if msg.message().unwrap() == lock.message().unwrap())
    );
    if let Some(own) = &own {
        assert_eq!(log.next().unwrap().entry.value.as_report(), Some(own));
    }
    // No rcv entry for the rejected frame, no snd/error, no duplicate close.
    assert_eq!(log.as_slice(), before.entries());
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(within(peer.receive()).await.is_none());
    match owner.finish(deadline()).await {
        Err(Error::Exchange(Failure::TemporaryId)) if options.temporary => (),
        Err(Error::Exchange(Failure::ChannelId)) if !options.temporary => (),
        _ => panic!("wrong terminal funding error"),
    }
    peer.shutdown().await;
    for id in [TEMPORARY, channel] {
        assert!(node.channel_by_role(id, role).unwrap().is_none());
    }
    assert!(early.is_empty());
    #[cfg(feature = "test-support")]
    blocked::verify(gate, late).await;
}

async fn funding_change(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    signed: Signed,
    options: Options,
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    let (role, after_depth, report) = match options {
        Options::Change {
            after_depth,
            report,
        } => (Role::Initiator, after_depth, report),
        Options::Snapshot(role, stage) => (role, !matches!(stage, Snapshot::Conflict), true),
        Options::Force(role, stage) | Options::Closing(role, stage) => {
            (role, matches!(stage, Timing::AfterDepth), true)
        }
        _ => unreachable!(),
    };
    if role == Role::Responder {
        // The directly observed initiator publishes the co-signed create.
        admit(node, Arc::new(signed.clone())).await;
    }
    mine(node, Kind::Micro).await;
    assert_eq!(
        transaction_report(&mut client, "channel_changed").await,
        signed.encode()
    );
    mine(node, Kind::Key).await;
    let lock = Message::FundingLocked {
        temporary_channel_id: &TEMPORARY,
        channel_id: &channel,
    };
    if after_depth {
        mine(node, Kind::Key).await;
        let own = client.recv(deadline()).await.unwrap().message;
        assert_eq!(own.channel, Some(channel));
        assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
        assert_eq!(
            within(peer.receive()).await.unwrap().message().unwrap(),
            lock
        );
    }
    if let Options::Force(_, stage) = options {
        boxed_case(|| {
            forced_progress(
                node,
                network,
                (peer, owner, client),
                channel,
                signed,
                role,
                stage,
            )
        })
        .await;
        return;
    }
    if let Options::Snapshot(_, stage) = options
        && after_depth
    {
        boxed_case(|| {
            snapshots(
                node,
                network,
                (peer, owner, client),
                channel,
                signed,
                role,
                stage,
            )
        })
        .await;
        return;
    }
    if matches!(options, Options::Closing(_, Timing::PeerFirst)) {
        initial_funding::send(&peer.sender(), &lock).await;
        pending_marker(&peer, &mut client, role, channel).await;
    }
    let commands = node
        .channel_by_role(TEMPORARY, role)
        .unwrap()
        .unwrap()
        .commands;
    let Reply::History(before) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing funding history")
    };
    if matches!(options, Options::Closing(..)) {
        let close =
            boxed_case(|| chain_events::initial_close(node, network, &peer, channel, &signed))
                .await;
        admit(node, close).await;
        mine(node, Kind::Micro).await;
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.tag, "info");
        assert_eq!(
            died.info,
            Payload::Died(ExitReason::Exception("no_tx".into()))
        );
        let debug = client.recv(deadline()).await.unwrap().message;
        assert_eq!(debug.channel, Some(channel));
        assert_eq!(debug.tag, "debug");
        let Payload::Log(entries) = &debug.info else {
            panic!("missing termination history")
        };
        // The failed callback commits neither its change nor a close event.
        assert_eq!(entries.as_ref(), before.entries());
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        // No protocol error, lock acknowledgement or later peer traffic.
        assert!(within(peer.receive()).await.is_none());
        assert!(matches!(
            owner.finish(deadline()).await,
            Err(Error::NativeException("no_tx"))
        ));
        peer.shutdown().await;
        for id in [TEMPORARY, channel] {
            assert!(node.channel_by_role(id, role).unwrap().is_none());
        }
        return;
    }
    let change = if matches!(options, Options::Snapshot(..)) {
        snapshot(network, channel, Role::Initiator, 2)
    } else {
        chain_events::onchain(
            network,
            2,
            Operation::Deposit {
                channel,
                from: payer().public_key(),
                amount: 1.into(),
                state_hash: [2; 32],
                round: 2.into(),
            },
            true,
        )
    };
    #[cfg(feature = "test-support")]
    let held = blocked::hold(gate).await;
    admit(node, change.clone()).await;
    mine(node, Kind::Micro).await;
    if after_depth {
        let changed = client.recv(deadline()).await.unwrap().message;
        assert_eq!(changed.channel, Some(channel));
        assert_eq!(changed.tag, "on_chain_tx");
        assert_eq!(
            changed.info,
            Payload::OnChain {
                transaction: change.encode().into(),
                transaction_type: "channel_deposit_tx".into(),
                info: "channel_changed".into(),
            }
        );
        initial_funding::send(&peer.sender(), &lock).await;
        let established = owner.finish(deadline()).await.unwrap();
        assert_eq!(established.channel.id(), channel);
        let changes = established.reports.history(
            64,
            Some(&["rcv".into()]),
            Some(&["channel_changed".into()]),
        );
        assert_eq!(changes.len(), 2);
        for (row, hash) in changes.iter().zip([change.hash(), signed.hash()]) {
            assert!(
                matches!(row.entry.value.as_ref(), HistoryValue::ChannelChanged {transaction_hash, ..} if *transaction_hash == hash)
            );
        }
        established.shutdown().await;
    } else {
        let mut early = std::collections::VecDeque::new();
        #[cfg(feature = "test-support")]
        let late =
            blocked::collect(gate, held, &mut client, 2 + usize::from(report), &mut early).await;
        let reason = "unexpected_tx_on_chain";
        let frame = within(peer.receive()).await.expect("generic peer error");
        assert_eq!(
            frame.message().unwrap(),
            Message::Error(codec::Data {
                channel_id: &channel,
                data: reason.as_bytes(),
            })
        );
        let error = if report {
            let message = notice(&mut early, &mut client).await.message;
            assert_eq!(message.channel, Some(channel));
            assert_eq!(message.tag, "error");
            assert_eq!(message.info, Payload::Info(reason.into()));
            Some(message)
        } else {
            None
        };
        let died = notice(&mut early, &mut client).await.message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.info, Payload::Died(ExitReason::Error(reason.into())));
        let debug = notice(&mut early, &mut client).await.message;
        assert_eq!(debug.channel, Some(channel));
        let Payload::Log(entries) = &debug.info else {
            panic!("missing terminal log")
        };
        let mut log = entries.iter();
        if let Some(error) = &error {
            assert_eq!(log.next().unwrap().entry.value.as_report(), Some(error));
        }
        let close = &log.next().unwrap().entry;
        assert_eq!(
            (close.operation.as_str(), close.tag.as_str()),
            ("evt", "close")
        );
        assert_eq!(
            close.value.as_ref(),
            &HistoryValue::Event(Event::CloseError(reason.into()))
        );
        // The rejected transaction must not appear as an accepted change.
        assert_eq!(log.as_slice(), before.entries());
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        assert!(within(peer.receive()).await.is_none());
        assert!(matches!(
            owner.finish(deadline()).await,
            Err(Error::UnexpectedChainChange)
        ));
        for id in [TEMPORARY, channel] {
            assert!(node.channel_by_role(id, role).unwrap().is_none());
        }
        assert!(early.is_empty());
        #[cfg(feature = "test-support")]
        blocked::verify(gate, late).await;
    }
    peer.shutdown().await;
}

impl Early {
    fn proposal(self, tx: ae_tx::Transaction) -> ae_tx::Transaction {
        let TransactionLeaf::Channel(create) = tx.leaf() else {
            panic!("create")
        };
        let mut op = create.operation().clone();
        if matches!(self, Self::WrongType) {
            op = Operation::Settle {
                channel: OTHER,
                from: payer().public_key(),
                initiator_amount: 1.into(),
                responder_amount: 1.into(),
            };
        } else {
            let Operation::Create { state_hash, .. } = &mut op else {
                panic!("create")
            };
            state_hash[0] ^= 1;
        }
        let changed = ae_tx::channels::ChannelTransaction::new(
            op,
            create.nonce().clone(),
            create.fee().clone(),
            create.ttl().clone(),
            Default::default(),
        )
        .unwrap();
        ae_tx::Transaction::new(TransactionLeaf::Channel(Box::new(changed)))
    }

    async fn check(
        self,
        info: bool,
        channel: Option<[u8; 32]>,
        mut owner: ae_node::channels::funding_service::Running,
        mut client: Receiver,
    ) {
        use ae_chain::channel::{authentication::Error as Check, pin::Error as Pin};
        use ae_channels::funding::exchange::AsyncError;
        use ae_node::channels::authentication::Error::Verification;
        let (reason, notice) = match self {
            Self::Unknown => ("unknown_block_hash", false),
            Self::Old => ("block_hash_too_old", false),
            Self::New => ("block_hash_too_new", false),
            Self::WrongState => ("bad_state_hash", true),
            Self::WrongType => ("not_create_tx", true),
            Self::Incomplete(_) => ("bad_signature", true),
            Self::UpdateRecord(_) => ("update_record", false),
            Self::StaleCreated | Self::StaleSigned | Self::WrongUpdate => {
                ("function_clause", false)
            }
            Self::Envelope(Role::Responder, _) | Self::MissingGa(Role::Responder) => {
                ("invalid_funding", false)
            }
            Self::Envelope(Role::Initiator, _) | Self::MissingGa(Role::Initiator) => {
                ("invalid_funding_ack", false)
            }
        };
        let exception = matches!(
            self,
            Self::StaleCreated | Self::StaleSigned | Self::WrongUpdate | Self::UpdateRecord(_)
        );
        let up = if info && channel.is_none() {
            let up = client.recv(deadline()).await.unwrap().message;
            assert!(matches!(&up.info, Payload::FsmUp(_)));
            Some(up)
        } else {
            None
        };
        let report = if info && notice {
            let m = client.recv(deadline()).await.unwrap().message;
            assert_eq!(m.channel, channel);
            assert_eq!(m.tag, "info");
            assert_eq!(m.info, Payload::Info(reason.into()));
            Some(m)
        } else {
            None
        };
        if info {
            let died = client.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, channel);
            let exit = if let Self::UpdateRecord(record) = self {
                record.sample().1
            } else if exception {
                ExitReason::Exception(reason.into())
            } else {
                ExitReason::Atom(if notice { "normal" } else { reason }.into())
            };
            assert_eq!(died.info, Payload::Died(exit));
        }
        let debug = client.recv(deadline()).await.unwrap().message;
        assert_eq!(debug.channel, channel);
        let Payload::Log(log) = &debug.info else {
            panic!("missing history")
        };
        let mut rows = log.iter();
        if let Some(report) = &report {
            assert_eq!(rows.next().unwrap().entry.value.as_report(), Some(report));
        }
        if !exception {
            let close = &rows.next().unwrap().entry;
            assert_eq!(
                (close.operation.as_str(), close.tag.as_str()),
                ("evt", "close")
            );
            assert_eq!(
                close.value.as_ref(),
                &HistoryValue::Event(Event::CloseAtom(reason.into()))
            );
        }
        if channel.is_some() {
            let sent = &rows.next().unwrap().entry;
            assert_eq!(
                (sent.operation.as_str(), sent.tag.as_str()),
                ("snd", "funding_created")
            );
        } else {
            if let Some(up) = &up {
                assert_eq!(rows.next().unwrap().entry.value.as_report(), Some(up));
            }
            assert!(rows.next().is_none());
        }
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        let Err(Error::Authentication(error)) = owner.finish(deadline()).await else {
            panic!("missing structured peer funding rejection")
        };
        match (self, error.as_ref()) {
            (
                Self::MissingGa(Role::Responder),
                AsyncError::Validation(Verification(Check::NativeException)),
            )
            | (
                Self::MissingGa(Role::Initiator),
                AsyncError::Authentication(Verification(Check::NativeException)),
            )
            | (
                Self::Incomplete(Role::Responder),
                AsyncError::Validation(Verification(Check::Rejected(_))),
            )
            | (
                Self::Incomplete(Role::Initiator),
                AsyncError::Authentication(Verification(Check::Rejected(_))),
            )
            | (Self::Unknown, AsyncError::Validation(Verification(Check::Pin(Pin::UnknownHash))))
            | (Self::Old, AsyncError::Validation(Verification(Check::Pin(Pin::TooOld))))
            | (Self::New, AsyncError::Validation(Verification(Check::Pin(Pin::TooNew))))
            | (
                Self::WrongType,
                AsyncError::Validation(Verification(Check::NotCreateTransaction)),
            )
            | (
                Self::WrongState,
                AsyncError::Protocol(Failure::State(
                    ae_execution::channels::state::Error::Rejected("bad_state_hash"),
                )),
            )
            | (
                Self::StaleCreated | Self::StaleSigned,
                AsyncError::Protocol(Failure::TemporaryId),
            )
            | (
                Self::WrongUpdate | Self::UpdateRecord(adjustment_flow::Record::LegacyMeta),
                AsyncError::Protocol(Failure::Update(ae_tx::Error::UnsupportedVersion)),
            ) => (),
            (Self::UpdateRecord(record), AsyncError::Protocol(Failure::Update(error))) => {
                assert_eq!(
                    error,
                    &ae_tx::channels::Update::decode(&record.sample().0).unwrap_err()
                );
            }
            (Self::UpdateRecord(record), AsyncError::Protocol(Failure::UpdateFields(fields))) => {
                assert_eq!(
                    ExitReason::IllegalTemplateOrValues(fields.clone()),
                    record.sample().1
                );
            }
            (
                Self::Envelope(_, envelope),
                AsyncError::Protocol(Failure::Transaction(ae_tx::Error::Object(actual))),
            ) => assert_eq!(actual, &envelope.expected()),
            _ => panic!("unexpected peer funding outcome {error:?}"),
        }
    }
}

impl Recovery {
    async fn check(
        self,
        node: &node::Handle,
        mut peer: opening::Accepted,
        mut owner: ae_node::channels::funding_service::Running,
        mut client: Receiver,
        channel: [u8; 32],
        hash: Hash256,
    ) {
        // A zero awaiting_locked timer runs before any external command.
        let snapshot = if self.after_depth || !self.timeout {
            let commands = node
                .channel_by_role(TEMPORARY, Role::Responder)
                .unwrap()
                .unwrap()
                .commands;
            let Reply::History(before) = commands
                .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap()
            else {
                panic!("missing pre-lock history")
            };
            if self.after_depth {
                assert!(matches!(
                    commands
                        .assume_minimum_depth(hash, deadline())
                        .unwrap()
                        .wait(deadline())
                        .await
                        .unwrap(),
                    Reply::Done
                ));
                if self.info {
                    let own = client.recv(deadline()).await.unwrap().message;
                    assert_eq!(own.channel, Some(channel));
                    assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
                }
                let sent = within(peer.receive()).await.unwrap();
                assert_eq!(
                    sent.message().unwrap(),
                    Message::FundingLocked {
                        temporary_channel_id: &TEMPORARY,
                        channel_id: &channel,
                    }
                );
            }
            Some(before)
        } else {
            None
        };

        if self.timeout {
            // Neither a recoverable update error nor a generic peer error.
            assert!(within(peer.receive()).await.is_none());
        }
        peer.shutdown().await;
        let exception = self.timeout || self.keep_running;
        if self.info {
            if !self.timeout && self.keep_running {
                let notice = client.recv(deadline()).await.unwrap().message;
                assert_eq!(notice.channel, Some(channel));
                assert_eq!(notice.tag, "info");
                assert_eq!(notice.info, Payload::Info("peer_disconnected".into()));
            }
            let reason = if exception {
                ExitReason::Exception("function_clause".into())
            } else {
                ExitReason::Atom("disconnect".into())
            };
            let died = client.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, Some(channel));
            assert_eq!(died.tag, "info");
            assert_eq!(died.info, Payload::Died(reason));
        }
        if self.debug {
            let debug = client.recv(deadline()).await.unwrap().message;
            assert_eq!(debug.channel, Some(channel));
            assert_eq!(debug.tag, "debug");
            let Payload::Log(entries) = &debug.info else {
                panic!("missing responder history")
            };
            let mut rows = entries.iter();
            if !exception {
                assert_eq!(
                    rows.next().unwrap().entry.value.as_ref(),
                    &HistoryValue::Event(Event::CloseAtom("disconnect".into()))
                );
                assert_eq!(
                    rows.next().unwrap().entry.value.as_ref(),
                    &HistoryValue::Event(Event::PeerDisconnected)
                );
            }
            if self.after_depth {
                let lock = &rows.next().unwrap().entry;
                assert_eq!(
                    (lock.operation.as_str(), lock.tag.as_str()),
                    ("snd", "funding_locked")
                );
                if self.info {
                    let own = rows.next().unwrap().entry.value.as_report().unwrap();
                    assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
                }
            }
            // OTP calls terminate with the data from before the failed cast.
            // Even an already delivered peer_disconnected notice is absent.
            if let Some(before) = snapshot {
                assert_eq!(rows.as_slice(), before.entries());
            }
            let transaction = rows.next().unwrap().entry.value.as_report().unwrap();
            assert!(
                matches!(&transaction.info, Payload::OnChain { info, .. } if info == "funding_created")
            );
            let sent = &rows.next().unwrap().entry;
            assert_eq!(
                (sent.operation.as_str(), sent.tag.as_str()),
                ("snd", "funding_signed")
            );
        }
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        let result = owner.finish(deadline()).await;
        if exception {
            assert!(matches!(
                result,
                Err(Error::NativeException("function_clause"))
            ));
        } else {
            assert!(
                matches!(result, Err(Error::Funding(error)) if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed))
            );
        }
        for id in [TEMPORARY, channel] {
            assert!(node.channel_by_role(id, Role::Responder).unwrap().is_none());
        }
    }
}

pub(super) fn snapshot(
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    origin: Role,
    round: u64,
) -> Arc<Signed> {
    snapshot_with_fee(network, channel, origin, round, 100_000_000_000_000u64)
}

fn snapshot_with_fee(
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    origin: Role,
    round: u64,
    fee: u64,
) -> Arc<Signed> {
    let payload = chain_events::onchain(
        network,
        round,
        Operation::Offchain {
            channel,
            updates: None,
            state_hash: vec![round as u8; 32],
        },
        true,
    );
    let (account, nonce) = match origin {
        Role::Initiator => (payer(), 2u64),
        Role::Responder => (responder(), 1u64),
    };
    let snapshot = ChannelTransaction::new(
        Operation::SnapshotSolo {
            channel,
            from: account.public_key(),
            payload: payload.encode(),
        },
        nonce.into(),
        fee.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let tx = Transaction::new(TransactionLeaf::Channel(Box::new(snapshot)));
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    Arc::new(SignedTransaction::new(tx, vec![account.sign(&bytes)]))
}

// Fence a queued lock with a later peer message instead of a wall-clock delay.
async fn pending_marker(
    peer: &opening::Accepted,
    client: &mut Receiver,
    role: Role,
    channel: [u8; 32],
) {
    let sender = peer.sender();
    let (from, to) = match role {
        Role::Initiator => (responder().public_key(), payer().public_key()),
        Role::Responder => (payer().public_key(), responder().public_key()),
    };
    initial_funding::send(
        &sender,
        &Message::Inband {
            channel_id: &channel,
            from: &from.0,
            to: &to.0,
            info: b"pending",
        },
    )
    .await;
    let marker = client.recv(deadline()).await.unwrap().message;
    assert!(matches!(&marker.info, Payload::Message { info, .. } if info.as_ref() == b"pending"));
}

async fn force_history(
    commands: &ae_node::channels::update_service::Commands,
    force: &Signed,
    expected: usize,
) {
    within(async {
        loop {
            let Reply::History(history) = commands
                .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap()
            else {
                panic!("missing force history")
            };
            let mut count = 0;
            for row in history.entries() {
                if let HistoryValue::ChannelChanged {
                    transaction_hash,
                    transaction,
                    ..
                } = row.entry.value.as_ref()
                    && *transaction_hash == force.hash()
                {
                    assert_eq!(
                        (row.entry.operation.as_str(), row.entry.tag.as_str()),
                        ("rcv", "channel_changed")
                    );
                    assert_eq!(transaction.as_ref(), force.encode());
                    count += 1;
                }
            }
            assert!(count <= expected);
            if count == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn forced_progress(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    create: Signed,
    role: Role,
    stage: Timing,
) {
    let commands = node
        .channel_by_role(channel, role)
        .unwrap()
        .unwrap()
        .commands;
    let peer_first = matches!(stage, Timing::PeerFirst);
    let lock = Message::FundingLocked {
        temporary_channel_id: &TEMPORARY,
        channel_id: &channel,
    };
    if peer_first {
        initial_funding::send(&peer.sender(), &lock).await;
        pending_marker(&peer, &mut client, role, channel).await;
    }
    let force = chain_events::initial_force(node, network, &peer, channel, &create).await;
    admit(node, force.clone()).await;
    mine(node, Kind::Micro).await;
    force_history(&commands, &force, 1).await;
    if !matches!(stage, Timing::AfterDepth) {
        mine(node, Kind::Key).await;
        let own = client.recv(deadline()).await.unwrap().message;
        assert_eq!(own.channel, Some(channel));
        assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
        assert_eq!(
            within(peer.receive()).await.unwrap().message().unwrap(),
            lock
        );
    }
    if matches!(stage, Timing::BeforeDepth) {
        // The original watcher message is dispatched again in signed.
        force_history(&commands, &force, 2).await;
    }
    if !peer_first {
        initial_funding::send(&peer.sender(), &lock).await;
    }
    let established = finish_lock(&mut owner, &mut client, channel, &create, force.hash()).await;
    assert_eq!(established.pending_inputs(), usize::from(peer_first));
    if peer_first {
        // The earlier peer lock opened at round one. The deferred force
        // now refers to an unknown round-two payload and can be disputed.
        let running = node
            .start_channel_updates(established, Default::default())
            .unwrap();
        chain_events::report(&mut client, "can_snapshot", &force).await;
        update_service::open(&running.handle, 1).await;
        force_history(&running.handle, &force, 2).await;
        chain_events::take(running).await.session.shutdown().await;
    } else {
        established.shutdown().await;
    }
    assert!(within(peer.receive()).await.is_none());
    peer.shutdown().await;
}

async fn lock_after_snapshot(
    peer: &opening::Accepted,
    owner: &mut Running,
    client: &mut Receiver,
    channel: [u8; 32],
    create: &Signed,
    last: Hash256,
) -> Established {
    initial_funding::send(
        &peer.sender(),
        &Message::FundingLocked {
            temporary_channel_id: &TEMPORARY,
            channel_id: &channel,
        },
    )
    .await;
    finish_lock(owner, client, channel, create, last).await
}

async fn finish_lock(
    owner: &mut Running,
    client: &mut Receiver,
    channel: [u8; 32],
    create: &Signed,
    last: Hash256,
) -> Established {
    let established = owner.finish(deadline()).await.unwrap();
    assert_eq!(established.channel.id(), channel);
    for name in ["funding_locked", "open"] {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(name.into())
        );
    }
    assert_eq!(update_service::update(client, 1).await, create.encode());
    let cached = established.channel.cache().fetch(deadline()).await.unwrap();
    assert_eq!(
        cached.options["last_channel_change"],
        [vec![1], last.0.to_vec()].concat()
    );
    established
}

async fn snapshots(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    create: Signed,
    role: Role,
    stage: Snapshot,
) {
    let first = snapshot(network, channel, Role::Initiator, 2);
    let second = snapshot(network, channel, Role::Responder, 3);
    let commands = node
        .channel_by_role(channel, role)
        .unwrap()
        .unwrap()
        .commands;
    // The two depth windows overlap. The second snapshot must not conflict
    // with the first, and neither may replace the pending peer lock.
    for (i, tx) in [&first, &second].into_iter().enumerate() {
        if i == 1 {
            mine(node, Kind::Key).await;
        }
        admit(node, tx.clone()).await;
        mine(node, Kind::Micro).await;
        chain_events::report(&mut client, "channel_changed", tx).await;
        // A command completes only after the watcher request is installed.
        let Reply::History(history) = commands
            .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("missing snapshot history")
        };
        assert!(matches!(history.entries()[1].entry.value.as_ref(),
             HistoryValue::ChannelChanged{transaction_hash,..} if *transaction_hash==tx.hash()));
    }
    let updates = if matches!(stage, Snapshot::AfterHandoff) {
        let established = lock_after_snapshot(
            &peer,
            &mut owner,
            &mut client,
            channel,
            &create,
            second.hash(),
        )
        .await;
        let running = node
            .start_channel_updates(established, Default::default())
            .unwrap();
        update_service::open(&running.handle, 1).await;
        Some(running)
    } else {
        None
    };
    let mut last = second.hash();
    for (origin, tx, nonce) in [
        (Role::Initiator, &first, 3u64),
        (Role::Responder, &second, 4u64),
    ] {
        mine(node, Kind::Key).await;
        if role == origin {
            let receipt = client.recv(deadline()).await.unwrap().message;
            assert_eq!(receipt.channel, Some(channel));
            assert_eq!(receipt.tag, "info");
            assert_eq!(receipt.notice, None);
            assert_eq!(
                receipt.info,
                Payload::MinimumDepth {
                    event: "min_depth_achieved".into(),
                    transaction_type: "channel_snapshot_solo_tx".into(),
                    transaction: tx.hash(),
                }
            );
        }
        // A later change on the same watcher orders the negative assertion
        // without sleeps. Extra or misdirected depth reports fail here.
        let deposit = chain_events::onchain(
            network,
            nonce,
            Operation::Deposit {
                channel,
                from: payer().public_key(),
                amount: 1.into(),
                state_hash: [nonce as u8 + 1; 32],
                round: (nonce + 1).into(),
            },
            true,
        );
        admit(node, deposit.clone()).await;
        mine(node, Kind::Micro).await;
        chain_events::report(&mut client, "channel_changed", &deposit).await;
        last = deposit.hash();
    }
    if let Some(updates) = updates {
        chain_events::take(updates).await.session.shutdown().await;
    } else {
        lock_after_snapshot(&peer, &mut owner, &mut client, channel, &create, last)
            .await
            .shutdown()
            .await;
    }
    assert!(within(peer.receive()).await.is_none());
    peer.shutdown().await;
}

// Inputs from the original aesc_fsm:min_depth/3 vectors. At factor ten,
// (create fee, initial price) gives four, (snapshot fee, new price) ten.
// A stale fee alone would give eight and a stale price alone five.
const CREATE_FEE: u64 = 1_000_000_000_000_000;
const SNAPSHOT_FEE: u64 = 1 << 53;

async fn miner_price(node: &node::Handle, price: u64) {
    node.pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
        .set_minimum_miner_gas_price(price.into())
        .unwrap()
        .await
        .unwrap();
}

async fn depth_report(
    node: &node::Handle,
    commands: &ae_node::channels::update_service::Commands,
    client: &mut Receiver,
    channel: [u8; 32],
    depth: u64,
    expected: Payload,
) {
    // Fence each publication before asking for the owner's history. An
    // early receipt would otherwise also be queued at the expected height.
    let observer = node.watch_channels(deadline()).await.unwrap();
    for height in 0..depth {
        observer.barrier(deadline()).await.unwrap();
        let Reply::History(history) = commands
            .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("missing depth history")
        };
        assert!(
            !history.entries().iter().any(|row| row
                .entry
                .value
                .as_report()
                .is_some_and(|r| r.info == expected)),
            "early depth report at {height} of {depth}"
        );
        mine(node, Kind::Key).await;
    }
    let receipt = client.recv(deadline()).await.unwrap().message;
    assert_eq!(receipt.channel, Some(channel));
    assert_eq!(receipt.tag, "info");
    assert_eq!(receipt.notice, None);
    assert_eq!(receipt.info, expected);
}

async fn fee_depth(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    create: Signed,
    role: Role,
    factor: u64,
) {
    let (funding_depth, snapshot_depth) = match factor {
        0 => (1, 1),
        10 => (4, 10),
        _ => unreachable!(),
    };
    assert_eq!(create.transaction().view().fee(), &CREATE_FEE.into());
    if role == Role::Responder {
        admit(node, Arc::new(create.clone())).await;
    }
    mine(node, Kind::Micro).await;
    chain_events::report(&mut client, "channel_changed", &create).await;
    let commands = node
        .channel_by_role(channel, role)
        .unwrap()
        .unwrap()
        .commands;
    depth_report(
        node,
        &commands,
        &mut client,
        channel,
        funding_depth,
        Payload::Info("own_funding_locked".into()),
    )
    .await;
    assert_eq!(
        within(peer.receive()).await.unwrap().message().unwrap(),
        Message::FundingLocked {
            temporary_channel_id: &TEMPORARY,
            channel_id: &channel,
        }
    );
    miner_price(node, 1_000_000).await;
    let tx = snapshot_with_fee(network, channel, role, 2, SNAPSHOT_FEE);
    admit(node, tx.clone()).await;
    mine(node, Kind::Micro).await;
    chain_events::report(&mut client, "channel_changed", &tx).await;
    // The public report precedes request installation. A subsequent
    // history reply confirms installation before the miner price changes.
    let Reply::History(history) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing snapshot history")
    };
    assert!(matches!(history.entries()[1].entry.value.as_ref(),
        HistoryValue::ChannelChanged{transaction_hash,..} if *transaction_hash==tx.hash()));
    miner_price(node, 1_000_000_000).await;
    let expected = Payload::MinimumDepth {
        event: "min_depth_achieved".into(),
        transaction_type: "channel_snapshot_solo_tx".into(),
        transaction: tx.hash(),
    };
    if role == Role::Responder {
        let established =
            lock_after_snapshot(&peer, &mut owner, &mut client, channel, &create, tx.hash()).await;
        let updates = node
            .start_channel_updates(established, Default::default())
            .unwrap();
        update_service::open(&updates.handle, 1).await;
        depth_report(
            node,
            &updates.handle,
            &mut client,
            channel,
            snapshot_depth,
            expected,
        )
        .await;
        chain_events::take(updates).await.session.shutdown().await;
    } else {
        depth_report(
            node,
            &commands,
            &mut client,
            channel,
            snapshot_depth,
            expected,
        )
        .await;
        lock_after_snapshot(&peer, &mut owner, &mut client, channel, &create, tx.hash())
            .await
            .shutdown()
            .await;
    }
    assert!(within(peer.receive()).await.is_none());
    peer.shutdown().await;
}

async fn import_on_branch(node: &node::Handle, database: &ae_storage::Database, hash: Hash256) {
    let bytes = database
        .view()
        .unwrap()
        .block(hash)
        .unwrap()
        .unwrap()
        .encode()
        .unwrap();
    node.importer()
        .unwrap()
        .import_block(bytes, u64::MAX - 600_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
}

// Both branches contain the funding micro and key two. Branch A closes at
// two. Branch B reaches three before including its transaction. Import B
// while A has four keys, so the fork selects a tip above B's transaction.
async fn competing_branch(
    node: &node::Handle,
    database: &ae_storage::Database,
    created: Hash256,
    replacement: Arc<Signed>,
) {
    let lab = funding_lab();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut side = running.handle();
    ready(&mut side).await;
    let key = |h| database.view().unwrap().canonical_key(h).unwrap().unwrap();
    for hash in [key(1), created, key(2)] {
        import_on_branch(&side, database, hash).await;
    }
    assert_eq!(db.view().unwrap().status().tip, Some(key(2)));
    mine(&side, Kind::Key).await;
    let third = db.view().unwrap().status().tip.unwrap();
    admit(&side, replacement.clone()).await;
    mine(&side, Kind::Micro).await;
    let included = db
        .view()
        .unwrap()
        .location(replacement.hash())
        .unwrap()
        .unwrap();
    assert_eq!(db.view().unwrap().status().tip, Some(included));
    let old_tip = key(4);
    for hash in [third, included] {
        import_on_branch(node, &db, hash).await;
        assert_eq!(database.view().unwrap().status().tip, Some(old_tip));
    }
    for _ in 0..2 {
        mine(&side, Kind::Key).await;
        let hash = db.view().unwrap().status().tip.unwrap();
        import_on_branch(node, &db, hash).await;
    }
    assert_eq!(
        database.view().unwrap().status().tip,
        db.view().unwrap().status().tip
    );
    assert_eq!(
        database
            .view()
            .unwrap()
            .location(replacement.hash())
            .unwrap(),
        Some(included)
    );
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
}

async fn pending_closed(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    database: &Arc<ae_storage::Database>,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    create: Signed,
    (role, case): (Role, Closure),
) {
    use ae_node::channels::update_service::CommandError as ClientError;
    let commands = node
        .channel_by_role(channel, role)
        .unwrap()
        .unwrap()
        .commands;
    if role == Role::Responder {
        admit(node, Arc::new(create.clone())).await;
    }
    mine(node, Kind::Micro).await;
    chain_events::report(&mut client, "channel_changed", &create).await;
    let created = database
        .view()
        .unwrap()
        .location(create.hash())
        .unwrap()
        .unwrap();
    mine(node, Kind::Key).await;
    let lock = Message::FundingLocked {
        temporary_channel_id: &TEMPORARY,
        channel_id: &channel,
    };
    if matches!(case, Closure::EarlyPeer | Closure::KeepRunning { .. }) {
        initial_funding::send(&peer.sender(), &lock).await;
        pending_marker(&peer, &mut client, role, channel).await;
    }
    if matches!(case, Closure::AssumeClose | Closure::AssumedFunding) {
        if matches!(case, Closure::AssumeClose) {
            mine(node, Kind::Key).await;
        } else {
            assert!(matches!(
                commands
                    .assume_minimum_depth(create.hash(), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap(),
                Reply::Done
            ));
        }
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("own_funding_locked".into())
        );
        assert_eq!(
            within(peer.receive()).await.unwrap().message().unwrap(),
            lock
        );
    }
    let ledger = peer.negotiation().ledger();
    let close = chain_events::onchain(
        network,
        2,
        Operation::CloseMutual {
            channel,
            from: Id::new(IdTag::Account, payer().public_key().0),
            initiator_amount: ledger
                .balance(payer().public_key())
                .unwrap()
                .unwrap()
                .checked_sub(&100_000_000_000_000u64.into())
                .unwrap(),
            responder_amount: ledger.balance(responder().public_key()).unwrap().unwrap(),
        },
        true,
    );
    if matches!(case, Closure::Fork(_)) {
        // Factor ten gives four keys for the create at the initial price.
        // The close at the new price needs seven (eight with the create fee).
        assert_eq!(create.transaction().view().fee(), &CREATE_FEE.into());
        assert_eq!(
            close.transaction().view().fee(),
            &100_000_000_000_000u64.into()
        );
        miner_price(node, 1_000_000).await;
    }
    admit(node, close.clone()).await;
    mine(node, Kind::Micro).await;
    chain_events::report(&mut client, "channel_closed", &close).await;
    if !matches!(case, Closure::Timeout) {
        // The original create watch has been superseded, even if the actual
        // depth callback for that hash is still outstanding.
        assert!(matches!(
            commands
                .assume_minimum_depth(create.hash(), deadline())
                .unwrap()
                .wait(deadline())
                .await,
            Err(ClientError::UnknownRequest)
        ));
        if !matches!(case, Closure::EarlyPeer | Closure::KeepRunning { .. }) {
            initial_funding::send(&peer.sender(), &lock).await;
            pending_marker(&peer, &mut client, role, channel).await;
        }
        let Reply::History(snapshot) = commands
            .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("closed history")
        };
        let entries = snapshot.entries();
        assert_eq!(
            entries
                .iter()
                .filter(|row| row.entry.operation == "drop" && row.entry.tag == "funding_locked")
                .count(),
            1
        );
        if matches!(case, Closure::KeepRunning { .. }) {
            // Each quiet interval exceeds the ten-millisecond closed timer.
            // A subsequent history reply fences the owner after every expiry.
            for _ in 0..3 {
                tokio::time::pause();
                tokio::time::advance(Duration::from_millis(25)).await;
                tokio::task::yield_now().await;
                tokio::time::resume();
                let Reply::History(after) = commands
                    .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap()
                else {
                    panic!("lost the close watch during an idle timeout")
                };
                assert_eq!(after.entries(), entries);
            }
        }
        let idx = entries
            .iter()
            .position(|row| row.entry.tag == "channel_closed")
            .unwrap();
        assert_eq!(entries[idx].entry.operation, "rcv");
        assert!(
            matches!(entries[idx].entry.value.as_ref(),HistoryValue::ChannelClosed{fields,transaction,..}
            if fields.transaction_hash==close.hash() && transaction.as_ref()==close.encode())
        );
        assert!(
            matches!(entries[idx-1].entry.value.as_report().map(|r|&r.info),Some(Payload::OnChain{info,..}) if info=="channel_closed")
        );
    }
    let mut restored = create.hash();
    let reason = match case {
        Closure::Fork(fork) => {
            // Changing the price after registration must not change the watch.
            miner_price(node, 1_000_000_000).await;
            let observer = node.watch_channels(deadline()).await.unwrap();
            for _ in 0..2 {
                mine(node, Kind::Key).await;
                observer.barrier(deadline()).await.unwrap();
            }
            let replacement = match fork {
                Fork::Reincluded => close.clone(),
                Fork::OtherClose => chain_events::onchain(
                    network,
                    2,
                    Operation::CloseMutual {
                        channel,
                        from: Id::new(IdTag::Account, payer().public_key().0),
                        initiator_amount: 899_999_999_999_999u64.into(),
                        responder_amount: 2_000_000_000_000_001u64.into(),
                    },
                    true,
                ),
                Fork::Deposit => chain_events::onchain(
                    network,
                    2,
                    Operation::Deposit {
                        channel,
                        from: payer().public_key(),
                        amount: 1.into(),
                        state_hash: [13; 32],
                        round: 2.into(),
                    },
                    true,
                ),
            };
            boxed_case(|| competing_branch(node, database, created, replacement.clone())).await;
            observer.barrier(deadline()).await.unwrap();
            assert_eq!(
                database
                    .view()
                    .unwrap()
                    .location(close.hash())
                    .unwrap()
                    .is_some(),
                matches!(fork, Fork::Reincluded)
            );
            if matches!(fork, Fork::Deposit) {
                restored = replacement.hash();
                "zombie_channel"
            } else {
                let Reply::History(after) = commands
                    .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap()
                else {
                    panic!("missing post-fork history")
                };
                let hashes = after
                    .entries()
                    .iter()
                    .filter_map(|row| match row.entry.value.as_ref() {
                        HistoryValue::ChannelClosed { fields, .. } => Some(fields.transaction_hash),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    hashes,
                    [close.hash()],
                    "fork audit replayed a historical close"
                );
                // At nine the old inclusion would have reached depth seven.
                // Fence each publication before checking that the owner and
                // the original watch remain active without another report.
                for height in 5..=9 {
                    if height > 5 {
                        mine(node, Kind::Key).await;
                        observer.barrier(deadline()).await.unwrap();
                    }
                    pending_marker(&peer, &mut client, role, channel).await;
                }
                mine(node, Kind::Key).await;
                if matches!(fork, Fork::OtherClose) {
                    observer.barrier(deadline()).await.unwrap();
                    pending_marker(&peer, &mut client, role, channel).await;
                    assert!(matches!(
                        commands
                            .assume_minimum_depth(replacement.hash(), deadline())
                            .unwrap()
                            .wait(deadline())
                            .await,
                        Err(ClientError::UnknownRequest)
                    ));
                    assert!(matches!(
                        commands
                            .assume_minimum_depth(close.hash(), deadline())
                            .unwrap()
                            .wait(deadline())
                            .await
                            .unwrap(),
                        Reply::Done
                    ));
                }
                "closed_confirmed"
            }
        }
        Closure::Rollback => {
            database
                .rollback(
                    ae_chain::repository::rollback::Target::Micro(created),
                    Default::default(),
                )
                .unwrap();
            "zombie_channel"
        }
        Closure::AssumeClose => {
            assert!(matches!(
                commands
                    .assume_minimum_depth(close.hash(), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap(),
                Reply::Done
            ));
            "closed_confirmed"
        }
        Closure::Timeout => "timeout",
        Closure::EarlyPeer | Closure::KeepRunning { .. } | Closure::AssumedFunding => {
            mine(node, Kind::Key).await;
            if matches!(case, Closure::AssumedFunding) {
                let late = client.recv(deadline()).await.unwrap().message;
                assert_eq!(late.notice, Some("already_assumed".into()));
                assert_eq!(
                    late.info,
                    Payload::MinimumDepth {
                        event: "minimum_depth_achieved".into(),
                        transaction_type: "channel_create_tx".into(),
                        transaction: create.hash()
                    }
                );
            }
            // A live in-band round trip at depth one rules out early closure.
            pending_marker(&peer, &mut client, role, channel).await;
            mine(node, Kind::Key).await;
            "closed_confirmed"
        }
    };
    let zombie = matches!(case, Closure::Rollback | Closure::Fork(Fork::Deposit));
    let notice = if matches!(case, Closure::KeepRunning { info: false }) {
        None
    } else {
        let notice = client.recv(deadline()).await.unwrap().message;
        assert_eq!(notice.channel, Some(channel));
        assert_eq!(notice.info, Payload::Info(reason.into()));
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(
            died.info,
            Payload::Died(ExitReason::Atom(
                if zombie { "zombie_channel" } else { "normal" }.into()
            ))
        );
        Some(notice)
    };
    let debug = client.recv(deadline()).await.unwrap().message;
    let Payload::Log(entries) = &debug.info else {
        panic!("terminal closed history")
    };
    assert_eq!(
        entries
            .iter()
            .filter(|row| row.entry.tag == "close")
            .count(),
        1
    );
    assert_eq!(
        entries
            .iter()
            .filter(|row| row.entry.operation == "rcv" && row.entry.tag == "channel_closed")
            .count(),
        1
    );
    if zombie {
        assert_eq!(
            entries[0].entry.value.as_ref(),
            &HistoryValue::Event(Event::CloseAtom(reason.into()))
        );
        assert!(
            matches!(entries[1].entry.value.as_ref(),HistoryValue::ChannelChanged{transaction_hash,..} if *transaction_hash==restored)
        );
        assert_eq!(entries[2].entry.value.as_report(), notice.as_ref());
    } else {
        if let Some(notice) = &notice {
            assert_eq!(entries[0].entry.value.as_report(), Some(notice));
        } else {
            assert!(
                !entries
                    .iter()
                    .any(|row| row.entry.operation == "rpt" && row.entry.tag == "info")
            );
        }
        let stopped = if matches!(case, Closure::Timeout) {
            Event::CloseTimeout("channel_closed".into())
        } else {
            Event::CloseAtom(reason.into())
        };
        assert_eq!(
            entries[usize::from(notice.is_some())].entry.value.as_ref(),
            &HistoryValue::Event(stopped)
        );
    }
    if matches!(case, Closure::EarlyPeer | Closure::KeepRunning { .. }) {
        assert!(entries.iter().any(|row|matches!(row.entry.value.as_ref(),HistoryValue::DroppedDepth{transaction:Some(hash),tag,..}
            if *hash==create.hash() && tag=="funding")));
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(within(peer.receive()).await.is_none());
    let result = owner.finish(deadline()).await;
    match case {
        Closure::Rollback | Closure::Fork(Fork::Deposit) => {
            assert!(matches!(result, Err(Error::ZombieChannel)))
        }
        Closure::Timeout => assert!(
            matches!(result,Err(Error::Funding(e)) if matches!(e.as_ref(),ae_node::channels::funding::Error::EventTimeout{state} if state=="channel_closed"))
        ),
        _ => assert!(matches!(result, Err(Error::ClosedConfirmed))),
    }
    peer.shutdown().await;
    for id in [TEMPORARY, channel] {
        assert!(node.channel_by_role(id, role).unwrap().is_none());
    }
}
