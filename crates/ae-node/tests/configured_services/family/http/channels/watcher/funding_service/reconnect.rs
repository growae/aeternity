use super::*;
use ae_channels::{
    codec,
    opening::reconnect::{Binding, Listener},
};
use ae_node::channels::{
    cache::Token,
    funding_service::Established,
    reconnect::{self as owner, Peer},
    recovery as replay,
};
#[path = "reconnect/bound.rs"]
mod bound;
#[path = "reconnect/closing.rs"]
mod closing;
#[path = "reconnect/failure.rs"]
mod failure;
#[path = "reconnect/history.rs"]
pub(super) mod history;
#[path = "reconnect/owned.rs"]
pub(super) mod owned;
#[cfg(feature = "test-support")]
#[path = "reconnect/response.rs"]
mod response;
#[path = "reconnect/retry.rs"]
mod retry;
#[cfg(feature = "test-support")]
#[path = "reconnect/returned.rs"]
mod returned;

pub(super) const SAVED_PROLOGUE: &[u8] = b"saved channel connection";

#[derive(Clone, Copy)]
pub(super) enum Case {
    Owned(owned::Case),
    Pair,
    SocketPressure(bool),
    AttachedMessages(u8),
    #[cfg(feature = "test-support")]
    AttachedReject,
    #[cfg(feature = "test-support")]
    AttachedResume(u8),
    #[cfg(feature = "test-support")]
    AttachedReturn(returned::Mode, u8),
    AttachedSolo(Solo),
    #[cfg(feature = "test-support")]
    Pressure(ae_channels::noise::Role),
    ConflictBeforeAck,
    DelayedPeer,
    CachedPrologue,
    CachedTimeout,
    CachedBinding,
    CachedDefaultBinding,
    Stopped,
    Gap,
    #[cfg(feature = "test-support")]
    PressureBadAck,
    #[cfg(feature = "test-support")]
    PressureBadRequest,
    BadAck,
    BadAckMutedError,
    BadAckSlow,
    BadAckFullHistory,
    BadAckNoClient,
    DecodeAck,
    DecodeBytes(&'static [u8]),
    LostChannel,
    DecodeAckPolicy {
        info: bool,
        debug: bool,
    },
    BadRequest,
    #[cfg(feature = "test-support")]
    ResponderDisconnect(Option<bool>),
    #[cfg(feature = "test-support")]
    ResponderDelayedSignatures,
    #[cfg(feature = "test-support")]
    ResponderLeave {
        report: bool,
        keep: bool,
    },
    #[cfg(feature = "test-support")]
    ResponderUpdate(Proposal, bool),
    #[cfg(feature = "test-support")]
    ResponderProposal(Queued, Pause, Option<Queued>),
    #[cfg(feature = "test-support")]
    Response(Queued, Queued, response::Decision),
    Rollback,
}

#[cfg(feature = "test-support")]
#[derive(Clone, Copy)]
pub(super) enum Queued {
    Update,
    Shutdown,
    Adjustment(ae_channels::adjustment::Kind),
}

#[cfg(feature = "test-support")]
impl Queued {
    fn tags(self) -> (&'static str, Tag) {
        use ae_channels::adjustment::Kind;
        match self {
            Self::Update => ("update", Tag::UpdateAck),
            Self::Shutdown => ("shutdown", Tag::ShutdownAck),
            Self::Adjustment(Kind::Deposit) => ("deposit_created", Tag::DepositCreated),
            Self::Adjustment(Kind::Withdraw) => ("withdraw_created", Tag::WithdrawCreated),
        }
    }
}

#[cfg(feature = "test-support")]
#[derive(Clone, Copy)]
pub(super) enum Pause {
    Info,
    Signature,
}

#[cfg(feature = "test-support")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Proposal {
    Adjustment(ae_channels::adjustment::Kind, Timing),
    WrongChannel,
    EmptyTransaction,
    BadTransaction,
    BadOperation,
    WrongAmount,
    MissingOperation,
    NoOperations,
    Transfer,
    Overlap,
    Postponed,
}

#[cfg(feature = "test-support")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Timing {
    Open,
    Signing,
    LeaveFirst(bool),
    LeaveLast(bool),
}

#[cfg(feature = "test-support")]
impl Proposal {
    fn leave(self) -> Option<(bool, bool)> {
        match self {
            Self::Adjustment(_, Timing::LeaveFirst(keep) | Timing::LeaveLast(keep)) => {
                Some((true, keep))
            }
            _ => None,
        }
    }

    fn rejection(self, channel: &[u8; 32]) -> (&'static str, codec::Message<'_>) {
        use ae_channels::adjustment::Kind;
        let error = codec::Rejected {
            channel_id: channel,
            round: 1.into(),
            error_code: 2.into(),
        };
        match self {
            Self::Adjustment(Kind::Deposit, _) => {
                ("deposit_error", codec::Message::DepositError(error))
            }
            Self::Adjustment(Kind::Withdraw, _) => {
                ("withdraw_error", codec::Message::WithdrawError(error))
            }
            _ => ("update_error", codec::Message::UpdateError(error)),
        }
    }

    // The middle frame of an overlap interrupts the pending signature.
    fn accepted(self) -> &'static [bool] {
        match self {
            Self::Adjustment(_, Timing::Open) => &[false],
            Self::Adjustment(..) => &[true, false],
            Self::Overlap => &[true, false, true],
            Self::NoOperations | Self::Transfer | Self::Postponed => &[true],
            _ => &[false],
        }
    }
}

impl Case {
    fn interrupted_attachment(self) -> bool {
        #[cfg(feature = "test-support")]
        if matches!(self, Self::AttachedResume(_) | Self::AttachedReturn(..)) {
            return true;
        }
        false
    }

    fn attached_rejection(self) -> bool {
        #[cfg(feature = "test-support")]
        if matches!(self, Self::AttachedReject) {
            return true;
        }
        false
    }

    fn ack_exception(self) -> Option<(bool, bool)> {
        match self {
            Self::DecodeBytes(_) | Self::LostChannel => Some((true, true)),
            Self::DecodeAck => Some((true, false)),
            Self::DecodeAckPolicy { info, debug } => Some((info, debug)),
            _ => None,
        }
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_peer_error_pressure_rejected_ack_reports_before_credits_return() {
    super::run(super::Case::Reconnect(Case::PressureBadAck)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_peer_error_pressure_rejected_request_reports_before_credits_return() {
    super::run(super::Case::Reconnect(Case::PressureBadRequest)).await;
}

#[cfg(feature = "test-support")]
async fn blocked_rejection(
    running: &mut owner::Running,
    budget: &Budget,
    held: tokio::sync::OwnedSemaphorePermit,
    receiver: &mut Receiver,
    channel: [u8; 32],
    case: Case,
) {
    // A blocked peer cast must not delay the client's terminal snapshot.
    failure::terminal(receiver, channel, case).await;
    tokio::select! {
        biased;
        _ = running.finish(deadline()) => panic!("owner exited without waiting for its peer error"),
        _ = async {
            while budget.available().1 != 0 {tokio::task::yield_now().await;}
        } => (),
    }
    // The owner has committed to close. A late stop cannot erase this cast.
    running.stop();
    drop(held);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_pair_pressure_resumes_before_the_first_request() {
    super::run(super::Case::Reconnect(Case::Pressure(
        ae_channels::noise::Role::Initiator,
    )))
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_pair_pressure_resumes_before_the_first_acknowledgement() {
    super::run(super::Case::Reconnect(Case::Pressure(
        ae_channels::noise::Role::Responder,
    )))
    .await;
}

#[cfg(feature = "test-support")]
async fn interrupt_admission(
    running: &mut owner::Running,
    budget: &Budget,
    held: tokio::sync::OwnedSemaphorePermit,
) {
    // The competing owner left one byte available. The write reservation
    // consumes it while waiting for the remainder, before admission or logging.
    for round in 0..2 {
        within(async {
            while budget.available().1 != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        if round == 0 {
            running.stop();
            let owner::Outcome::Interrupted {
                mut session,
                error: owner::Error::Stopped,
            } = running.finish(deadline()).await.unwrap()
            else {
                panic!("credit pressure must leave the interrupted session resumable")
            };
            assert_eq!(budget.available().1, 1);
            let history = session.reports().unwrap().history(100, None, None);
            assert!(!history.iter().any(|entry| entry.entry.operation == "snd"
                && matches!(
                    entry.entry.tag.as_str(),
                    "channel_reestablish" | "channel_reest_ack"
                )));
            *running = session.resume(deadline()).unwrap();
        }
    }
    drop(held);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_disconnect_before_ack_retires_with_peer_history() {
    super::run(super::Case::Reconnect(Case::ResponderDisconnect(None))).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_resumes_queued_shutdown_before_disconnect() {
    for pause in [Pause::Info, Pause::Signature] {
        super::run(super::Case::Reconnect(Case::ResponderProposal(
            Queued::Shutdown,
            pause,
            None,
        )))
        .await;
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_resumes_queued_adjustment_before_disconnect() {
    use ae_channels::adjustment::Kind;
    for kind in [Kind::Deposit, Kind::Withdraw] {
        for pause in [Pause::Info, Pause::Signature] {
            super::run(super::Case::Reconnect(Case::ResponderProposal(
                Queued::Adjustment(kind),
                pause,
                None,
            )))
            .await;
        }
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_preserves_first_queued_signing_request() {
    for (first, second) in [
        (Queued::Update, Queued::Shutdown),
        (Queued::Shutdown, Queued::Update),
    ] {
        for pause in [Pause::Info, Pause::Signature] {
            super::run(super::Case::Reconnect(Case::ResponderProposal(
                first,
                pause,
                Some(second),
            )))
            .await;
        }
    }
}

#[cfg(feature = "test-support")]
struct PeerProposal {
    kind: Queued,
    tx: Vec<u8>,
    updates: Vec<ae_tx::channels::Update>,
    operations: Vec<Vec<u8>>,
}

#[cfg(feature = "test-support")]
impl PeerProposal {
    fn frame<'a>(&'a self, channel: &'a [u8; 32]) -> codec::Message<'a> {
        use ae_channels::adjustment::Kind;
        let body = || codec::Created {
            channel_id: channel,
            block_hash: &[0; 32],
            tx: &self.tx,
            updates: self.operations.iter().map(Vec::as_slice).collect(),
        };
        match self.kind {
            Queued::Update => codec::Message::Update(body()),
            Queued::Shutdown => codec::Message::Shutdown(codec::Signed {
                channel_id: channel,
                block_hash: &[0; 32],
                tx: &self.tx,
            }),
            Queued::Adjustment(Kind::Deposit) => codec::Message::DepositCreated(body()),
            Queued::Adjustment(Kind::Withdraw) => codec::Message::WithdrawCreated(body()),
        }
    }
}

#[cfg(feature = "test-support")]
fn transfer(amount: u64) -> ae_tx::channels::Update {
    ae_tx::channels::Update::Transfer {
        from: payer().public_key(),
        to: responder().public_key(),
        amount: amount.into(),
    }
}

#[cfg(feature = "test-support")]
async fn peer_update(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    recovered: &replay::Recovered,
    updates: &[ae_tx::channels::Update],
) -> Vec<u8> {
    use ae_node::channels::updates::{Action, Block, Input, Outcome};
    let input = Input {
        state: recovered.restored.state.clone(),
        updates: updates.into(),
        channel: binding.channel,
        reserve: 10.into(),
        block: Block::Hash(ae_types::Hash256::ZERO),
    };
    let prepared = handle
        .execute_channel_update(
            binding.chain,
            input,
            Action::Prepare,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    let Outcome::Prepared { signed, .. } = prepared.outcome else {
        panic!("expected an update")
    };
    let tx = signed.transaction().clone();
    let mut data = network.signing_prefix(false);
    data.extend(tx.encode());
    SignedTransaction::new(tx, vec![payer().sign(&data)]).encode()
}

#[cfg(feature = "test-support")]
async fn peer_proposal(
    kind: Queued,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    recovered: &replay::Recovered,
) -> PeerProposal {
    use ae_channels::adjustment::{RawOptions, RawTtl};
    use ae_node::channels::{adjustment, mutual::Input, updates::Block};
    let participants = [recovered.channel.initiator, recovered.channel.responder];
    let request = match kind {
        Queued::Update => {
            let updates = vec![transfer(3)];
            return PeerProposal {
                kind,
                tx: peer_update(handle, network, binding, recovered, &updates).await,
                operations: updates
                    .iter()
                    .map(ae_tx::channels::Update::encode)
                    .collect(),
                updates,
            };
        }
        Queued::Adjustment(change) => {
            let request = handle
                .prepare_channel_adjustment_raw(
                    binding.chain,
                    adjustment::Input {
                        kind: change,
                        channel: binding.channel,
                        account: participants[0],
                        amount: 3.into(),
                        metadata: vec![b"queued".to_vec(), vec![0, 255]].into(),
                        state: recovered.restored.state.clone(),
                        reserve: 10.into(),
                        options: RawOptions {
                            default_ttl: RawTtl::Undefined,
                            ..Default::default()
                        },
                        block: Block::Hash(ae_types::Hash256::ZERO),
                    },
                    Default::default(),
                    deadline(),
                )
                .await
                .unwrap();
            assert_eq!(request.tag, change.tag());
            assert_eq!(request.updates().len(), 3);
            assert_eq!(
                request.updates()[0],
                change.update(participants[0], 3.into())
            );
            request
        }
        Queued::Shutdown => {
            let request = handle
                .prepare_channel_mutual_close(
                    binding.chain,
                    Input {
                        channel: binding.channel,
                        account: participants[0],
                        participants,
                        state: recovered.restored.state.clone(),
                        options: ae_channels::mutual::Options {
                            pricing: ae_channels::funding::Options {
                                nonce: Some(2.into()),
                                fee: Some(20_000_000_000_000u64.into()),
                                ..Default::default()
                            },
                            ttl: ae_channels::mutual::Ttl::Zero,
                        },
                        block: Block::Hash(ae_types::Hash256::ZERO),
                    },
                    Default::default(),
                    deadline(),
                )
                .await
                .unwrap();
            assert_eq!(request.tag, Tag::Shutdown);
            assert!(request.updates().is_empty());
            request
        }
    };
    assert_eq!(request.block_hash(), &[0; 32]);
    PeerProposal {
        kind,
        tx: sign(&request, network, false).encode(),
        updates: request.updates().to_vec(),
        operations: request
            .updates()
            .iter()
            .map(ae_tx::channels::Update::encode)
            .collect(),
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_resolves_queued_adjustment_during_signing() {
    use ae_channels::adjustment::Kind;
    for kind in [Kind::Deposit, Kind::Withdraw] {
        for timing in [
            Timing::Signing,
            Timing::Open,
            Timing::LeaveFirst(false),
            Timing::LeaveFirst(true),
            Timing::LeaveLast(false),
            Timing::LeaveLast(true),
        ] {
            for conflict in [true, false] {
                super::run(super::Case::Reconnect(Case::ResponderUpdate(
                    Proposal::Adjustment(kind, timing),
                    conflict,
                )))
                .await;
            }
        }
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_processes_queued_update_before_disconnect() {
    use Proposal::*;
    for proposal in [
        WrongChannel,
        EmptyTransaction,
        BadTransaction,
        BadOperation,
        WrongAmount,
        MissingOperation,
        NoOperations,
        Transfer,
        Overlap,
        Postponed,
    ] {
        for conflict in [true, false] {
            super::run(super::Case::Reconnect(Case::ResponderUpdate(
                proposal, conflict,
            )))
            .await;
        }
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_processes_queued_leave_before_disconnect() {
    for keep in [false, true] {
        for report in [false, true] {
            super::run(super::Case::Reconnect(Case::ResponderLeave {
                report,
                keep,
            }))
            .await;
        }
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_accounts_for_postponed_signatures_before_disconnect() {
    super::run(super::Case::Reconnect(Case::ResponderDelayedSignatures)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_responder_processes_queued_peer_messages_before_disconnect() {
    for enabled in [false, true] {
        super::run(super::Case::Reconnect(Case::ResponderDisconnect(Some(
            enabled,
        ))))
        .await;
    }
}

#[tokio::test]
async fn reconnect_malformed_ack_reports_death_before_the_original_history() {
    super::run(super::Case::Reconnect(Case::DecodeAckPolicy {
        info: true,
        debug: true,
    }))
    .await;
}
#[tokio::test]
async fn reconnect_malformed_ack_muted_info_keeps_the_debug_snapshot() {
    super::run(super::Case::Reconnect(Case::DecodeAckPolicy {
        info: false,
        debug: true,
    }))
    .await;
}
#[tokio::test]
async fn reconnect_malformed_ack_both_reports_muted_still_retires() {
    super::run(super::Case::Reconnect(Case::DecodeAckPolicy {
        info: false,
        debug: false,
    }))
    .await;
}

#[tokio::test]
async fn reconnect_rejected_ack_muted_error_still_reports_death_and_closes_peer() {
    super::run(super::Case::Reconnect(Case::BadAckMutedError)).await;
}

#[tokio::test]
async fn reestablish_ack_consumes_matching_conflicts_and_preserves_other_errors_in_order() {
    super::run(super::Case::Reconnect(Case::ConflictBeforeAck)).await;
}

pub(super) async fn recovered(
    handle: &node::Handle,
    id: ae_node::channels::cache::Id,
    token: Token,
) -> (Box<replay::Recovered>, Receiver) {
    let (restored, receiver) = handle
        .restore_channel_session(id, token, deadline())
        .await
        .unwrap();
    let mut running = handle
        .start_channel_recovery(restored, Default::default(), deadline())
        .unwrap();
    match running.finish(deadline()).await.unwrap() {
        replay::Outcome::Recovered(recovered) => (recovered, receiver),
        replay::Outcome::Interrupted { error, .. } => panic!("recovery: {error:?}"),
    }
}
pub(super) async fn connected(
    running: &mut owner::Running,
) -> Box<ae_node::channels::update_session::Session> {
    match running.finish(deadline()).await.unwrap() {
        owner::Outcome::Reconnected(session) => session,
        owner::Outcome::Stopped(stopped) => panic!("unexpected stop: {stopped:?}"),
        owner::Outcome::Interrupted { error, .. } | owner::Outcome::Failed(error) => {
            panic!("reconnect: {error:?}")
        }
    }
}
pub(super) async fn up(receiver: &mut Receiver, token: &Token) {
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::FsmUp(token.clone())
    );
}
pub(super) async fn reports(receiver: &mut Receiver, raw: &[u8]) {
    for info in ["channel_reestablished", "open"] {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info(info.into())
        );
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Signed(raw.into())
    );
}

pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
) {
    let (case, block_error) = match case {
        #[cfg(feature = "test-support")]
        Case::PressureBadAck => (Case::BadAck, true),
        #[cfg(feature = "test-support")]
        Case::PressureBadRequest => (Case::BadRequest, true),
        _ => (case, false),
    };
    let binding = Binding {
        chain: *a.channel.negotiation().chain_hash(),
        channel: a.channel.id(),
    };
    let ids = [a.channel.cache().id(), b.channel.cache().id()];
    let old = Token::from_bytes([31; 32]);
    for established in [&a, &b] {
        established
            .channel
            .cache()
            .change_token(old.clone(), deadline())
            .await
            .unwrap();
    }
    match case {
        Case::AttachedSolo(Solo::Closing(arrival)) => {
            closing::configure(b.channel.cache(), arrival).await;
        }
        Case::SocketPressure(_) => failure::debug_on_restart(a.channel.cache(), true).await,
        Case::BadAck | Case::BadAckMutedError => {
            failure::debug_on_restart(a.channel.cache(), matches!(case, Case::BadAck)).await;
        }
        Case::DecodeBytes(_) | Case::LostChannel => {
            failure::debug_on_restart(a.channel.cache(), true).await
        }
        Case::DecodeAckPolicy { info, debug } => {
            failure::reports_on_restart(a.channel.cache(), true, info, debug).await
        }
        #[cfg(feature = "test-support")]
        Case::AttachedReject | Case::AttachedResume(_) | Case::AttachedReturn(..) => {
            failure::debug_on_restart(b.channel.cache(), true).await
        }
        Case::BadRequest | Case::Owned(owned::Case::QueuedExit(_)) => {
            failure::debug_on_restart(b.channel.cache(), true).await
        }
        #[cfg(feature = "test-support")]
        Case::ResponderDisconnect(_)
        | Case::ResponderDelayedSignatures
        | Case::ResponderLeave { .. }
        | Case::ResponderUpdate(..)
        | Case::Response(..)
        | Case::ResponderProposal(..) => {
            let lease = b.channel.cache();
            failure::debug_on_restart(lease, true).await;
            if !matches!(case, Case::ResponderDisconnect(None)) {
                let mut saved = lease.fetch(deadline()).await.unwrap();
                let mut policy = ae_channels::options::Cached::from_cache(&saved.options)
                    .unwrap()
                    .report;
                match case {
                    Case::ResponderProposal(..)
                    | Case::Response(..)
                    | Case::ResponderDelayedSignatures => {
                        policy.flags.set("message", true).unwrap()
                    }
                    Case::ResponderDisconnect(Some(enabled)) => {
                        policy.flags.set("message", enabled).unwrap()
                    }
                    Case::ResponderUpdate(proposal, enabled) => {
                        if let Some((report, keep)) = proposal.leave() {
                            policy.keep_running = Some(keep);
                            policy.flags.set("leave", report).unwrap();
                        }
                        policy.flags.set("conflict", enabled).unwrap()
                    }
                    Case::ResponderLeave { report, keep } => {
                        policy.keep_running = Some(keep);
                        policy.flags.set("leave", report).unwrap()
                    }
                    _ => unreachable!(),
                };
                if let Case::Response(_, _, response::Decision::SignFirst(muted)) = case {
                    policy.keep_running = Some(false);
                    policy.flags.set("conflict", true).unwrap();
                    for tag in muted {
                        policy.flags.set(tag, false).unwrap();
                    }
                }
                if matches!(case, Case::Response(_, _, response::Decision::SignSecond)) {
                    // Reconnect restores the depth value with the txfee strategy.
                    // A zero factor asks the watcher for one real confirmation.
                    saved.options.insert(
                        "minimum_depth".into(),
                        ae_channels::options::Value::integer(0).encode().unwrap(),
                    );
                }
                policy.write_cache(&mut saved.options).unwrap();
                lease
                    .update_options_if_current(saved.state, saved.options, deadline())
                    .await
                    .unwrap();
            }
        }
        _ => (),
    }
    let source_binding = if matches!(case, Case::CachedBinding | Case::CachedDefaultBinding) {
        Some(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap())
    } else {
        None
    };
    if matches!(
        case,
        Case::CachedTimeout | Case::CachedBinding | Case::CachedDefaultBinding
    ) {
        use ae_channels::options::{Cached, Value, term_map};
        let fetched = a.channel.cache().fetch(deadline()).await.unwrap();
        let mut saved = Cached::from_cache(&fetched.options).unwrap();
        let Some(Value::List(properties)) = &mut saved.connection.noise else {
            panic!()
        };
        if let Some(source) = &source_binding {
            let mut tcp = vec![
                Value::atom("inet"),
                Value::atom("inet6"),
                Value::atom("local"),
                Value::Tuple(vec![Value::atom("tcp_module"), Value::atom("undefined")]),
                Value::Tuple(vec![Value::atom("ifaddr"), Value::atom("undefined")]),
                Value::Tuple(vec![Value::atom("ip"), Value::atom("loopback")]),
                Value::Tuple(vec![Value::atom("port"), Value::integer(-1)]),
                Value::Tuple(vec![
                    Value::atom("port"),
                    Value::integer(source.local_addr().unwrap().port()),
                ]),
                Value::Tuple(vec![
                    Value::atom("ifaddr"),
                    Value::Map(std::collections::BTreeMap::from([
                        (Value::atom("family"), Value::atom("inet6")),
                        (Value::atom("port"), Value::integer(0)),
                        (Value::atom("scope_id"), Value::atom("unused")),
                    ])),
                ]),
                Value::Tuple(vec![Value::atom("port"), Value::integer(-1)]),
                Value::Tuple(vec![Value::atom("ip"), Value::atom("loopback")]),
                Value::Tuple(vec![Value::atom("ifaddr"), Value::atom("loopback")]),
            ];
            if matches!(case, Case::CachedDefaultBinding) {
                tcp.push(Value::Tuple(vec![
                    Value::atom("ip"),
                    Value::atom("undefined"),
                ]));
            }
            properties.push(Value::Tuple(vec![Value::atom("tcp"), Value::List(tcp)]));
        } else {
            properties.extend([
                Value::Tuple(vec![Value::atom("timeout"), Value::integer(40)]),
                Value::Tuple(vec![Value::atom("timeout"), Value::integer(1000)]),
            ]);
        }
        let mut options = fetched.options;
        options.insert(
            "connection".into(),
            term_map(&saved.connection.terms()).encode().unwrap(),
        );
        a.channel
            .cache()
            .update_options_if_current(fetched.state, options, deadline())
            .await
            .unwrap();
    }
    if let Case::Owned(which) = case {
        let blocker = if matches!(which, owned::Case::Duplicate) {
            let id = handle
                .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
                .unwrap()
                .unwrap()
                .id;
            let reports = b.reports;
            b.channel.shutdown().await;
            Some((reports, id))
        } else {
            b.shutdown().await;
            None
        };
        a.shutdown().await;
        boxed_case(|| owned::run(which, handle, network, binding, ids, old, blocker)).await;
        return;
    }
    tokio::join!(a.shutdown(), b.shutdown());
    let ((mut a, mut ac), (b, mut bc)) = match case {
        #[cfg(feature = "test-support")]
        Case::Pressure(_) => {
            boxed_case(|| async {
                tokio::join!(
                    recovered(handle, ids[0], old.clone()),
                    recovered(handle, ids[1], old.clone())
                )
            })
            .await
        }
        _ => (
            recovered(handle, ids[0], old.clone()).await,
            recovered(handle, ids[1], old.clone()).await,
        ),
    };
    if let Case::SocketPressure(debug) = case {
        drop((b, bc));
        boxed_case(|| socket_pressure::run(debug, handle, binding, a, ac)).await;
        return;
    }
    let raw = a.restored.state.latest_signed().unwrap().1.encode();
    if case.attached_rejection()
        || case.interrupted_attachment()
        || matches!(case, Case::AttachedMessages(_) | Case::AttachedSolo(_))
    {
        drop((a, ac));
        boxed_case(|| attached_messages(handle, database, network, binding, (b, bc), raw, case))
            .await;
        return;
    }
    let before = a.restored.state.serialize(Default::default()).unwrap();
    if let Some(blocker) = source_binding {
        boxed_case(|| {
            bound::run(
                handle,
                network,
                binding,
                (a, b, ac, bc),
                old,
                blocker,
                matches!(case, Case::CachedDefaultBinding),
            )
        })
        .await;
        return;
    }
    if matches!(
        case,
        Case::DelayedPeer | Case::CachedPrologue | Case::CachedTimeout
    ) {
        boxed_case(|| retry::run(handle, network, binding, (a, b, ac, bc), old, case)).await;
        return;
    }
    let mut gap = vec![];
    if matches!(case, Case::Gap) {
        for n in 2..=3 {
            let tx = chain_events::onchain(
                network,
                n,
                Operation::Deposit {
                    channel: binding.channel,
                    from: payer().public_key(),
                    amount: 1.into(),
                    state_hash: [n as u8; 32],
                    round: n.into(),
                },
                true,
            );
            mine(handle, Kind::Key).await;
            admit(handle, tx.clone()).await;
            mine(handle, Kind::Micro).await;
            gap.push(tx);
        }
    }
    let admission = Admission::new(8, 8);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let listener = Listener::listen(
        "127.0.0.1:0".parse().unwrap(),
        binding,
        &admission,
        &manager.handle(),
        &router,
    )
    .unwrap();
    let initiator_budget = match case {
        _ if block_error => Budget::new(8 << 20, 8 << 20).unwrap(),
        #[cfg(feature = "test-support")]
        Case::Pressure(_) => Budget::new(8 << 20, 8 << 20).unwrap(),
        _ => budget.clone(),
    };
    #[cfg(feature = "test-support")]
    let pressure = if let Case::Pressure(role) = case {
        let selected = match role {
            ae_channels::noise::Role::Initiator => initiator_budget.clone(),
            ae_channels::noise::Role::Responder => budget.clone(),
        };
        let held = selected.hold_all_but_one_outgoing_credit();
        assert_eq!(selected.available().1, 1);
        Some((role, selected, held))
    } else {
        None
    };
    #[cfg(feature = "test-support")]
    let reject_budget = if matches!(case, Case::BadRequest) {
        budget.clone()
    } else {
        initiator_budget.clone()
    };
    let peer = Peer::Connect {
        address: listener.local_addr(),
        admission: admission.clone(),
        budget: initiator_budget,
        config: Default::default(),
    };
    let at = Token::from_bytes([32; 32]);
    let bt = Token::from_bytes([33; 32]);
    let config = owner::Config {
        page_blocks: 1,
        page_results: 1,
        ..Default::default()
    };
    #[cfg(feature = "test-support")]
    if let Case::Response(first, second, decision) = case {
        boxed_case(|| async {
            let proposals = [
                peer_proposal(first, handle, network, binding, &b).await,
                peer_proposal(second, handle, network, binding, &b).await,
            ];
            let address = listener.local_addr();
            let mut running = handle
                .start_channel_reconnect(b, Peer::Accept(listener), bt.clone(), config, deadline())
                .unwrap();
            if decision.enabled("info") {
                up(&mut bc, &bt).await;
            }
            let mut remote = ae_channels::opening::reconnect::connect(
                address,
                binding,
                &admission,
                budget.clone(),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            let open = codec::Reestablish {
                chain_hash: &binding.chain,
                channel_id: &binding.channel,
                tx: &raw,
            };
            initial_funding::send(
                &remote.sender(),
                &codec::Message::ChannelReestablish(open.clone()),
            )
            .await;
            assert_eq!(
                remote.receive(deadline()).await.unwrap().message().unwrap(),
                codec::Message::ChannelReestablishAck(open)
            );
            if decision.enabled("info") {
                for name in ["channel_reestablished", "open"] {
                    assert_eq!(
                        bc.recv(deadline()).await.unwrap().message.info,
                        Payload::Info(name.into())
                    );
                }
            }
            if decision.enabled("update") {
                assert_eq!(
                    bc.recv(deadline()).await.unwrap().message.info,
                    Payload::Signed(raw.as_slice().into())
                );
            }
            let session = connected(&mut running).await;
            let expected = response::exercise(
                handle, network, session, &mut bc, remote, proposals, decision,
            )
            .await;
            assert!(
                handle
                    .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
                    .unwrap()
                    .is_none()
            );
            let (restored, _) = handle
                .restore_channel_session(ids[1], bt, deadline())
                .await
                .unwrap();
            assert_eq!(
                restored.state.serialize(Default::default()).unwrap(),
                expected
            );
            drop(a);
        })
        .await;
        manager.shutdown().await;
        within(async {
            while admission.admitted().unwrap() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(budget.available(), (8 << 20, 8 << 20));
        return;
    }
    #[cfg(feature = "test-support")]
    if let Case::ResponderDisconnect(_)
    | Case::ResponderDelayedSignatures
    | Case::ResponderLeave { .. }
    | Case::ResponderUpdate(..)
    | Case::ResponderProposal(..) = case
    {
        let (buffered, leave) = match case {
            Case::ResponderUpdate(proposal, _) => (Some(true), proposal.leave()),
            Case::ResponderProposal(..) | Case::ResponderDelayedSignatures => (Some(true), None),
            Case::ResponderDisconnect(flags) => (flags, None),
            Case::ResponderLeave { report, keep } => (Some(true), Some((report, keep))),
            _ => unreachable!(),
        };
        let normal = matches!(leave, Some((_, false)));
        boxed_case(|| async {
            use ae_node::channels::client::{Event, ExitReason, HistoryValue};

            // Hold channel_reestablished behind 31 notices and fsm_up until
            // the validated peer request and the transport exit are both visible.
            let round = b.restored.state.latest_signed().unwrap().0;
            let state_hash = b.restored.state.hash();
            let from=b.channel.initiator.0;
            let to=b.channel.responder.0;
            let queued = if let Case::ResponderProposal(kind, _, _) = case {
                Some(Box::pin(peer_proposal(kind, handle, network, binding, &b)).await)
            } else {
                None
            };
            let competing = if let Case::ResponderProposal(_, _, Some(kind)) = case {
                Some(Box::pin(peer_proposal(kind, handle, network, binding, &b)).await)
            } else {
                None
            };
            let update = if let Case::ResponderUpdate(proposal, enabled) = case {
                use ae_tx::channels::Update;
                let updates: Vec<_> = if proposal == Proposal::NoOperations { vec![] } else { vec![transfer(3)] };
                let signed = Box::pin(peer_update(handle, network, binding, &b, &updates)).await;
                let operations = match proposal {
                    Proposal::BadOperation => vec![vec![]],
                    Proposal::WrongAmount => vec![transfer(4).encode()],
                    Proposal::MissingOperation => vec![],
                    _ => updates.iter().map(Update::encode).collect(),
                };
                Some((proposal, enabled, signed, updates, operations))
            } else { None };
            let mut b = b;
            for _ in 0..31 {
                assert!(
                    b.restored
                        .reports
                        .report("info", Payload::Info("hold".into()), None, deadline())
                        .await
                        .unwrap()
                );
            }
            let postponed = matches!(case, Case::ResponderDelayedSignatures).then(|| {
                let commands = b.restored.commands(1 << 20);
                let signed = b.restored.state.latest_signed().unwrap().1.clone();
                (commands, signed)
            });
            let address = listener.local_addr();
            let mut running = handle
                .start_channel_reconnect(b, Peer::Accept(listener), bt.clone(), config, deadline())
                .unwrap();
            let tickets = if let Some((commands, signed)) = postponed {
                let first = commands.submit_signature(Tag::Update, signed, deadline()).unwrap();
                let expires = Instant::now() + Duration::from_millis(100);
                let expired = commands.reject_signature(Tag::Withdraw, 17, expires).unwrap();
                let last = commands.reject_signature(Tag::UpdateAck, 42, deadline()).unwrap();
                // This synchronous call crosses the same mailbox before the peer attaches.
                commands.change_log_keep(64, deadline()).unwrap().wait(deadline()).await.unwrap();
                tokio::time::sleep_until(expires).await;
                Some((first, expired, last))
            } else {
                None
            };
            let peer = ae_channels::opening::reconnect::connect(
                address,
                binding,
                &admission,
                budget.clone(),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            let request = codec::Message::ChannelReestablish(codec::Reestablish {
                chain_hash: &binding.chain,
                channel_id: &binding.channel,
                tx: &raw,
            });
            peer.sender()
                .try_send(&request, deadline())
                .unwrap()
                .wait()
                .await
                .unwrap();

            // Pause the same owner at its blocked report. No request, listener
            // or client is recreated while waiting for the callback.
            let session = within(async {
                loop {
                    assert!(matches!(
                        running
                            .finish(Instant::now() + Duration::from_millis(10))
                            .await,
                        Err(owner::Error::Timeout)
                    ));
                    running.stop();
                    let owner::Outcome::Interrupted {
                        session,
                        error: owner::Error::Stopped,
                    } = running.finish(deadline()).await.unwrap()
                    else {
                        panic!("blocked responder report must retain its owner")
                    };
                    if let Some(live) = session.pending_responder_report_peer_running() {
                        assert!(live);
                        break session;
                    }
                    running = session.resume(deadline()).unwrap();
                }
            })
            .await;
            if buffered.is_some() {
                let sender=peer.sender();
                for byte in [31,33,32] {
                    if byte == 33 && let Some(proposal) = &queued {
                        initial_funding::send(&sender, &proposal.frame(&binding.channel)).await;
                        // Keep the first request outstanding. The later cast must
                        // leave the first signature and its history intact.
                        if let Some(other) = &competing {
                            initial_funding::send(&sender, &other.frame(&binding.channel)).await;
                        }
                        continue;
                    }
                    if byte == 33 && let Some((proposal, _, signed, _, operations)) = &update {
                        let frame = codec::Message::Update(codec::Created {
                            channel_id: if *proposal == Proposal::WrongChannel { &[5; 32] } else { &binding.channel },
                            block_hash: &[0; 32],
                            tx: match proposal {
                                Proposal::EmptyTransaction => &[],
                                Proposal::BadTransaction => &[1],
                                _ => signed,
                            },
                            updates: operations.iter().map(Vec::as_slice).collect(),
                        });
                        if let Proposal::Adjustment(kind, timing) = proposal {
                            use ae_channels::adjustment::Kind;
                            if *timing != Timing::Open {
                                initial_funding::send(&sender, &frame).await;
                            }
                            let leave = codec::Message::Leave { channel_id: &binding.channel };
                            if matches!(timing, Timing::LeaveFirst(_)) {
                                initial_funding::send(&sender, &codec::Message::Error(codec::Data {
                                    channel_id: &binding.channel, data: b"offline",
                                })).await;
                                initial_funding::send(&sender, &leave).await;
                            }
                            // Reuse the transfer body. During signing the incoming
                            // cast decides the conflict before decoding the body.
                            let codec::Message::Update(body) = frame else { unreachable!() };
                            let adjustment = match kind {
                                Kind::Deposit => codec::Message::DepositCreated(body),
                                Kind::Withdraw => codec::Message::WithdrawCreated(body),
                            };
                            initial_funding::send(&sender, &adjustment).await;
                            if matches!(timing, Timing::LeaveLast(_)) {
                                initial_funding::send(&sender, &leave).await;
                            }
                            continue;
                        }
                        for _ in proposal.accepted() {
                            initial_funding::send(&sender, &frame).await;
                        }
                        if *proposal == Proposal::Postponed {
                            initial_funding::send(&sender, &codec::Message::Leave { channel_id: &binding.channel }).await;
                            initial_funding::send(&sender, &codec::Message::Error(codec::Data {channel_id: &binding.channel, data: b"offline"})).await;
                        }
                        continue;
                    }
                    if byte==33 && leave.is_some() {
                        initial_funding::send(&sender, &codec::Message::Leave { channel_id: &[5;32] }).await;
                        initial_funding::send(&sender, &codec::Message::Leave { channel_id: &binding.channel }).await;
                        continue;
                    }
                    if byte==33 {
                        initial_funding::send(&sender,&codec::Message::Error(codec::Data{channel_id:&binding.channel,data:b"offline"})).await;
                    }
                    initial_funding::send(&sender,&codec::Message::Inband{
                        channel_id:&binding.channel,from:&from,to:if byte==33 { &[4;32] }else{ &to },info:&[byte]
                    }).await;
                }
            }
            peer.shutdown().await;
            within(async {
                while session.pending_responder_report_peer_running() == Some(true) {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert_eq!(session.pending_responder_report_peer_running(), Some(false));
            // Allow through the reports before the one we want to interrupt.
            let (freed, operation, blocked) = match case {
                Case::ResponderLeave { report: true, .. } => (4, "rcv", "leave"),
                // Three reopen reports and the first in-band message precede the proposal.
                Case::ResponderProposal(kind, Pause::Info, _) => (4, "rcv", kind.tags().0),
                Case::ResponderProposal(_, Pause::Signature, _) => (5, "req", "sign"),
                Case::ResponderUpdate(Proposal::Transfer, _) => (4, "rcv", "update"),
                Case::ResponderUpdate(Proposal::NoOperations, _) => (5, "req", "sign"),
                Case::ResponderUpdate(Proposal::Adjustment(_, Timing::Open), true) => (4, "rpt", "message"),
                Case::ResponderUpdate(Proposal::Overlap | Proposal::Adjustment(..), true) => (6, "req", "sign"),
                Case::ResponderUpdate(Proposal::Postponed, true) => (5, "req", "sign"),
                Case::ResponderUpdate(_, true) => (4, "rpt", "message"),
                _ if buffered == Some(true) => (3, "rcv", "inband_msg"),
                _ => (0, "", ""),
            };
            if freed > 0 {
                for _ in 0..freed {
                    assert_eq!(bc.recv(deadline()).await.unwrap().message.info,Payload::Info("hold".into()));
                }
            }
            let session=if freed > 0 {
                let mut running=session.resume(deadline()).unwrap();
                within(async {
                    loop {
                        assert!(matches!(running.finish(Instant::now()+Duration::from_millis(10)).await,Err(owner::Error::Timeout)));
                        running.stop();
                        let owner::Outcome::Interrupted {mut session,error:owner::Error::Stopped}=running.finish(deadline()).await.unwrap() else {panic!("blocked message must retain its owner")};
                        let reports = session.reports().unwrap();
                        let rows = reports.history(3, None, None);
                        if let Some(expected) = &queued {
                            assert!(
                                !rows.iter().any(|r| r.entry.operation == "drop" && r.entry.tag == expected.kind.tags().0),
                                "restored responder dropped a queued proposal"
                            );
                        }
                        if rows.first().is_some_and(|row|row.entry.operation==operation && row.entry.tag==blocked) {
                            if let Case::ResponderProposal(kind, pause, _) = case {
                                let pending = reports.signing_request().map(|req| req.tag);
                                assert_eq!(
                                    pending,
                                    matches!(pause, Pause::Signature).then_some(kind.tags().1)
                                );
                            }
                            break session;
                        }
                        running=session.resume(deadline()).unwrap();
                    }
                }).await
            } else {session};
            for _ in 0..31-freed {
                assert_eq!(
                    bc.recv(deadline()).await.unwrap().message.info,
                    Payload::Info("hold".into())
                );
            }
            up(&mut bc, &bt).await;
            let mut running = session.resume(deadline()).unwrap();
            assert_eq!(
                bc.recv(deadline()).await.unwrap().message.info,
                Payload::Info("channel_reestablished".into())
            );
            let outcome = running.finish(deadline()).await.unwrap();
            if normal {
                let owner::Outcome::Stopped(stopped) = outcome else { panic!("leave must stop normally") };
                assert_eq!(stopped.reason, ae_node::channels::update_session::Stop::Leave);
                assert_eq!(stopped.channel, binding.channel);
                assert_eq!(stopped.round, round);
                assert_eq!(stopped.state_hash, state_hash);
            } else {
                assert!(matches!(outcome, owner::Outcome::Failed(owner::Error::Peer(
                    ae_channels::noise::session::Error::Closed
                ))));
            }

            // The session forwarded the request before disconnect. Its
            // successful callback casts the ACK and enters open first.
            for (tag, info) in [
                ("info", Payload::Info("open".into())),
                ("update", Payload::Signed(raw.as_slice().into())),
            ] {
                let report = bc.recv(deadline()).await.unwrap().message;
                assert_eq!(report.channel, Some(binding.channel));
                assert_eq!(report.tag, tag);
                assert_eq!(report.info, info);
            }
            let conflict = Payload::Conflict { channel: binding.channel, round: 1.into(), code: 2 };
            let mut requests = Vec::new();
            if buffered==Some(true) {
                for byte in [31,32] {
                    if byte == 32 && let Some(expected) = &queued {
                        let (info, tag) = expected.kind.tags();
                        let report = bc.recv(deadline()).await.unwrap().message;
                        assert_eq!(report.channel, Some(binding.channel));
                        assert_eq!(report.tag, "info");
                        assert_eq!(report.notice, None);
                        assert_eq!(report.info, Payload::Info(info.into()));
                        let sign = bc.recv(deadline()).await.unwrap().message;
                        assert_eq!(sign.channel, Some(binding.channel));
                        assert_eq!(sign.tag, tag.name());
                        assert_eq!(sign.notice, None);
                        let Payload::Sign(req) = &sign.info else { panic!("missing signature request") };
                        assert_eq!(req.tag, tag);
                        assert_eq!(req.signed_bytes(), expected.tx);
                        assert_eq!(req.block_hash(), &[0; 32]);
                        assert_eq!(req.updates(), expected.updates);
                        requests.push(sign);
                    }
                    if byte == 32 && let Some((proposal, enabled, signed, updates, _)) = &update {
                        for accepted in proposal.accepted() {
                            if !accepted && !enabled { continue; }
                            let message = bc.recv(deadline()).await.unwrap().message;
                            assert_eq!(message.channel, Some(binding.channel));
                            assert_eq!(message.notice, None);
                            if *accepted {
                                assert_eq!(message.tag, "info");
                                assert_eq!(message.info, Payload::Info("update".into()));
                                let sign = bc.recv(deadline()).await.unwrap().message;
                                assert_eq!(sign.channel, Some(binding.channel));
                                assert_eq!(sign.tag, "update_ack");
                                let Payload::Sign(req) = &sign.info else { panic!("missing signing request") };
                                assert_eq!(req.tag, Tag::UpdateAck);
                                assert_eq!(req.signed().encode(), *signed);
                                assert_eq!(req.updates(), updates);
                                assert_eq!(req.block_hash(), &[0; 32]);
                                requests.push(sign);
                            } else {
                                assert_eq!(message.tag, "conflict");
                                assert_eq!(message.info, conflict);
                            }
                        }
                    }
                    if byte == 32 && let Some((report, keep)) = leave {
                        if report {
                            let message = bc.recv(deadline()).await.unwrap().message;
                            assert_eq!(message.channel, Some(binding.channel));
                            assert_eq!(message.tag, "leave");
                            assert_eq!(message.notice.as_deref(), keep.then_some("keep_running"));
                            assert_eq!(message.info, Payload::Signed(raw.as_slice().into()));
                        }
                        if !keep { break; }
                    }
                    let message=bc.recv(deadline()).await.unwrap().message;
                    assert_eq!(message.channel,Some(binding.channel));
                    assert_eq!(message.tag,"message");
                    assert_eq!(message.notice.as_deref(),Some("direct"));
                    assert_eq!(message.info,Payload::Message{from:from.as_slice().into(),to:to.as_slice().into(),info:[byte].as_slice().into()});
                }
            }
            let died = bc.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, Some(binding.channel));
            assert_eq!(died.info, Payload::Died(ExitReason::Atom(if normal { "normal" } else { "disconnect" }.into())));
            let snapshot = bc.recv(deadline()).await.unwrap().message;
            let Payload::Log(rows) = &snapshot.info else {
                panic!("missing disconnect history")
            };
            assert_eq!((rows[0].entry.operation.as_str(), rows[0].entry.tag.as_str()), ("evt", "close"));
            let reason = if normal { "leave" } else { "disconnect" };
            assert_eq!(*rows[0].entry.value, HistoryValue::Event(Event::CloseAtom(reason.into())));
            let mut offset = 1;
            if !normal {
                assert_eq!((rows[1].entry.operation.as_str(), rows[1].entry.tag.as_str()), ("rcv", "disconnect"));
                assert_eq!(*rows[1].entry.value, HistoryValue::Event(Event::PeerDisconnected));
                offset += 1;
            }
            if let Some(enabled)=buffered {
                for byte in [32,31] {
                    if byte == 32 && normal { continue; }
                    if byte == 31 && let Some((report, keep)) = leave {
                        if report {
                            let row = &rows[offset].entry;
                            assert_eq!((row.operation.as_str(), row.tag.as_str()), ("rpt", "leave"));
                            let saved = row.value.as_report().unwrap();
                            assert_eq!(saved.notice.as_deref(), keep.then_some("keep_running"));
                            assert_eq!(saved.info, Payload::Signed(raw.as_slice().into()));
                            offset += 1;
                        }
                        let row = &rows[offset].entry;
                        assert_eq!((row.operation.as_str(), row.tag.as_str()), ("rcv", "leave"));
                        let HistoryValue::Peer(peer) = row.value.as_ref() else { panic!("missing leave") };
                        assert_eq!(peer.message().unwrap(), codec::Message::Leave { channel_id: &binding.channel });
                        offset += 1;
                    }
                    if byte == 31 && let Some(expected) = &queued {
                        let (name, _) = expected.kind.tags();
                        let sign = &rows[offset].entry;
                        assert_eq!((sign.operation.as_str(), sign.tag.as_str()), ("req", "sign"));
                        assert_eq!(sign.value.as_report().unwrap().info, requests.pop().unwrap().info);
                        let info = &rows[offset + 1].entry;
                        assert_eq!((info.operation.as_str(), info.tag.as_str()), ("rpt", "info"));
                        assert_eq!(info.value.as_report().unwrap().info, Payload::Info(name.into()));
                        let received = &rows[offset + 2].entry;
                        assert_eq!((received.operation.as_str(), received.tag.as_str()), ("rcv", name));
                        let HistoryValue::Peer(peer) = received.value.as_ref() else { panic!("missing queued frame") };
                        assert_eq!(peer.message().unwrap(), expected.frame(&binding.channel));
                        offset += 3;
                    }
                    if byte == 31 && (update.is_none() && leave.is_none() && queued.is_none()
                        || matches!(case, Case::ResponderUpdate(Proposal::Adjustment(_, Timing::LeaveFirst(_)), _))) {
                        let drop=&rows[offset].entry;
                        assert_eq!((drop.operation.as_str(),drop.tag.as_str()),("drop","error"));
                        let HistoryValue::Peer(peer)=drop.value.as_ref() else {panic!("missing peer error")};
                        assert_eq!(peer.message().unwrap(),codec::Message::Error(codec::Data{channel_id:&binding.channel,data:b"offline"}));
                        offset+=1;
                    }
                    if byte == 31 && let Some((proposal, enabled, signed, _, operations)) = &update {
                        for accepted in proposal.accepted().iter().rev() {
                            if *accepted {
                                let row = &rows[offset].entry;
                                assert_eq!((row.operation.as_str(), row.tag.as_str()), ("req", "sign"));
                                assert_eq!(row.value.as_report().unwrap().info, requests.pop().unwrap().info);
                                let row = &rows[offset + 1].entry;
                                assert_eq!((row.operation.as_str(), row.tag.as_str()), ("rpt", "info"));
                                assert_eq!(row.value.as_report().unwrap().info, Payload::Info("update".into()));
                                let row = &rows[offset + 2].entry;
                                assert_eq!((row.operation.as_str(), row.tag.as_str()), ("rcv", "update"));
                                let HistoryValue::Peer(peer) = row.value.as_ref() else { panic!("missing proposal") };
                                assert_eq!(peer.message().unwrap(), codec::Message::Update(codec::Created {
                                    channel_id: &binding.channel, block_hash: &[0; 32], tx: signed,
                                    updates: operations.iter().map(Vec::as_slice).collect(),
                                }));
                                offset += 3;
                            } else {
                                let row = &rows[offset].entry;
                                let (tag, expected) = proposal.rejection(&binding.channel);
                                assert_eq!((row.operation.as_str(), row.tag.as_str()), ("snd", tag));
                                let HistoryValue::Peer(peer) = row.value.as_ref() else { panic!("missing rejection") };
                                assert_eq!(peer.message().unwrap(), expected);
                                offset += 1;
                                if *enabled {
                                    let row = &rows[offset].entry;
                                    assert_eq!((row.operation.as_str(), row.tag.as_str()), ("rpt", "conflict"));
                                    assert_eq!(row.value.as_report().unwrap().info, conflict);
                                    offset += 1;
                                }
                            }
                        }
                        assert!(requests.is_empty());
                    }
                    if enabled {
                        let row=&rows[offset].entry;
                        assert_eq!((row.operation.as_str(),row.tag.as_str()),("rpt","message"));
                        assert!(matches!(&row.value.as_report().unwrap().info,Payload::Message{info,..} if info.as_ref()==[byte]));
                        offset+=1;
                    }
                    let row=&rows[offset].entry;
                    assert_eq!((row.operation.as_str(),row.tag.as_str()),("rcv","inband_msg"));
                    let HistoryValue::Peer(peer)=row.value.as_ref() else {panic!("missing received frame")};
                    assert_eq!(peer.message().unwrap(),codec::Message::Inband{channel_id:&binding.channel,from:&from,to:&to,info:&[byte]});
                    offset+=1;
                }
            }
            if let Some((mut first, mut expired, mut last)) = tickets {
                use ae_node::channels::update_service::{CommandError, Reply};
                assert!(matches!(first.wait(deadline()).await.unwrap(), Reply::Done));
                assert!(matches!(expired.wait(deadline()).await, Err(CommandError::Timeout)));
                assert!(matches!(last.wait(deadline()).await.unwrap(), Reply::Done));
                // Newest first. Both casts follow the open report and precede
                // the first in-band message. Expiry leaves no history entry.
                for value in [
                    HistoryValue::SignatureError { tag: Tag::UpdateAck, code: 42 },
                    HistoryValue::Signature { tag: Tag::Update, transaction: raw.as_slice().into() },
                ] {
                    let row = &rows[offset].entry;
                    assert_eq!((row.operation.as_str(), row.tag.as_str()), ("drop", "signed"));
                    assert_eq!(*row.value, value);
                    offset += 1;
                }
            }
            let rows = &rows[offset..];
            assert_eq!(rows.len(), 37);
            assert_eq!(
                rows.iter()
                    .take(6)
                    .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
                    .collect::<Vec<_>>(),
                [
                    ("rpt", "update"),
                    ("rpt", "info"),
                    ("snd", "channel_reest_ack"),
                    ("rpt", "info"),
                    ("rcv", "channel_reestablish"),
                    ("rpt", "info")
                ]
            );
            assert_eq!(
                rows[0].entry.value.as_report().unwrap().info,
                Payload::Signed(raw.as_slice().into())
            );
            assert_eq!(
                rows[1].entry.value.as_report().unwrap().info,
                Payload::Info("open".into())
            );
            let HistoryValue::Peer(ack) = rows[2].entry.value.as_ref() else {
                panic!("missing cast to the disconnected session")
            };
            assert_eq!(
                ack.message().unwrap(),
                codec::Message::ChannelReestablishAck(codec::Reestablish {
                    chain_hash: &binding.chain,
                    channel_id: &binding.channel,
                    tx: &raw,
                })
            );
            let HistoryValue::Peer(saved) = rows[4].entry.value.as_ref() else {
                panic!("request")
            };
            assert_eq!(saved.message().unwrap(), request);
            assert!(matches!(
                bc.recv(deadline()).await,
                Err(ae_node::channels::client::Error::Closed)
            ));
            assert!(
                handle
                    .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
                    .unwrap()
                    .is_none()
            );
            let (restored, _) = handle
                .restore_channel_session(ids[1], bt, deadline())
                .await
                .unwrap();
            if queued.is_some() {
                assert_eq!(restored.state.latest_signed().unwrap().0, round);
                assert_eq!(restored.state.hash(), state_hash);
            }
            assert_eq!(
                restored.state.serialize(Default::default()).unwrap(),
                before
            );
            drop(a);
        })
        .await;
        manager.shutdown().await;
        within(async {
            while admission.admitted().unwrap() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(budget.available(), (8 << 20, 8 << 20));
        return;
    }
    if matches!(case, Case::ConflictBeforeAck) {
        boxed_case(|| async {
            // Of seven ordinary peer errors only four should survive to
            // open. The waiting queue has exactly that much room.
            let config = owner::Config {
                maximum_postponed: 4,
                ..config
            };
            let mut running = handle
                .start_channel_reconnect(a, peer, at.clone(), config, deadline())
                .unwrap();
            up(&mut ac, &at).await;
            let (transport, request) = listener.wait(deadline()).await.unwrap();
            assert!(matches!(
                request.message().unwrap(),
                codec::Message::ChannelReestablish(m) if m.tx == raw
            ));
            let sender = transport.sender();
            for (error, _) in initial_funding::signed_errors(&binding.channel) {
                initial_funding::send(&sender, &error).await;
            }
            let ack = codec::Message::ChannelReestablishAck(codec::Reestablish {
                chain_hash: &binding.chain,
                channel_id: &binding.channel,
                tx: &raw,
            });
            initial_funding::send(&sender, &ack).await;
            let mut session = connected(&mut running).await;
            reports(&mut ac, &raw).await;
            history::check(&mut session, "restart_initiator", binding, &raw);
            let mut established = session.into_established().ok().unwrap();
            initial_funding::signed_handoff(&mut established);
            assert_eq!(
                established
                    .channel
                    .cache()
                    .fetch(deadline())
                    .await
                    .unwrap()
                    .state
                    .serialize(Default::default())
                    .unwrap(),
                before
            );
            drop(sender);
            drop(request);
            drop(b);
            tokio::join!(established.shutdown(), transport.shutdown());
        })
        .await;
    } else if matches!(case, Case::Rollback) {
        boxed_case(|| async {
            let created = database
                .view()
                .unwrap()
                .location(a.restored.state.latest_signed().unwrap().1.hash())
                .unwrap()
                .unwrap();
            database
                .rollback(
                    ae_chain::repository::rollback::Target::Micro(created),
                    Default::default(),
                )
                .unwrap();
            let mut running = handle
                .start_channel_reconnect(a, peer, at, config, deadline())
                .unwrap();
            let owner::Outcome::Interrupted { session, error } =
                running.finish(deadline()).await.unwrap()
            else {
                panic!("invalidated recovery accepted");
            };
            assert!(matches!(error, owner::Error::Recovery(_)), "{error:?}");
            let restored = match session.into_restored(deadline()).await {
                Ok(restored) => restored,
                Err((_, error)) => panic!("restore ownership: {error:?}"),
            };
            assert!(restored.owner.authenticate(old, deadline()).await.unwrap());
            assert!(matches!(
                ac.recv(Instant::now() + Duration::from_millis(10)).await,
                Err(ae_node::channels::client::Error::Timeout)
            ));
            let mut recovery = handle
                .start_channel_recovery(restored, Default::default(), deadline())
                .unwrap();
            assert!(matches!(
                recovery.finish(deadline()).await.unwrap(),
                replay::Outcome::Recovered(_)
            ));
            drop(b);
            drop(listener);
        })
        .await;
    } else if matches!(case, Case::BadRequest) {
        boxed_case(|| async {
            let address = listener.local_addr();
            let mut running = handle
                .start_channel_reconnect(b, Peer::Accept(listener), bt.clone(), config, deadline())
                .unwrap();
            up(&mut bc, &bt).await;
            let mut transport = ae_channels::opening::reconnect::connect(
                address,
                binding,
                &admission,
                if block_error {
                    Budget::new(8 << 20, 8 << 20).unwrap()
                } else {
                    budget.clone()
                },
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            #[cfg(feature = "test-support")]
            let held = block_error.then(|| reject_budget.hold_all_but_one_outgoing_credit());
            transport
                .sender()
                .try_send(
                    &codec::Message::ChannelReestablish(codec::Reestablish {
                        chain_hash: &binding.chain,
                        channel_id: &binding.channel,
                        tx: b"malformed",
                    }),
                    deadline(),
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            failure::reported(&mut bc, "invalid_reestablish").await;
            #[cfg(feature = "test-support")]
            if let Some(held) = held {
                boxed_case(|| {
                    blocked_rejection(
                        &mut running,
                        &reject_budget,
                        held,
                        &mut bc,
                        binding.channel,
                        case,
                    )
                })
                .await;
            }
            failure::peer_error(&mut transport, binding.channel, "invalid_reestablish").await;
            failure::failed(&mut running, Some("invalid_reestablish")).await;
            if !block_error {
                failure::terminal(&mut bc, binding.channel, case).await;
            }
            failure::retired(&mut transport, &mut bc).await;
            let (restored, _) = handle
                .restore_channel_session(ids[1], bt, deadline())
                .await
                .unwrap();
            assert_eq!(
                restored.state.serialize(Default::default()).unwrap(),
                before
            );
            assert!(!restored.owner.authenticate(old, deadline()).await.unwrap());
            drop(a);
            transport.shutdown().await;
        })
        .await;
    } else if matches!(
        case,
        Case::BadAck
            | Case::BadAckMutedError
            | Case::BadAckSlow
            | Case::BadAckFullHistory
            | Case::BadAckNoClient
            | Case::DecodeAck
            | Case::DecodeBytes(_)
            | Case::LostChannel
            | Case::DecodeAckPolicy { .. }
    ) {
        boxed_case(|| async {
            if matches!(case, Case::BadAckSlow | Case::BadAckFullHistory) {
                for _ in 0..31 {
                    a.restored
                        .reports
                        .report("info", Payload::Info("hold".into()), None, deadline())
                        .await
                        .unwrap();
                }
            }
            if matches!(case, Case::BadAckNoClient) {
                a.restored.reports.disconnect();
            }
            let mut running = handle
                .start_channel_reconnect(a, peer, at.clone(), config, deadline())
                .unwrap();
            if !matches!(
                case,
                Case::BadAckSlow
                    | Case::BadAckFullHistory
                    | Case::BadAckNoClient
                    | Case::DecodeAckPolicy { info: false, .. }
            ) {
                up(&mut ac, &at).await;
            }
            let (mut transport, frame) = listener.wait(deadline()).await.unwrap();
            assert!(matches!(
                frame.message().unwrap(),
                codec::Message::ChannelReestablish(m) if m.tx == raw
            ));
            if matches!(case, Case::LostChannel) {
                // The request was already sent before the funding block was detached.
                database
                    .rollback(
                        ae_chain::repository::rollback::Target::Height(0),
                        Default::default(),
                    )
                    .unwrap();
            }
            #[cfg(feature = "test-support")]
            let held = block_error.then(|| reject_budget.hold_all_but_one_outgoing_credit());
            transport
                .sender()
                .try_send(
                    &codec::Message::ChannelReestablishAck(codec::Reestablish {
                        chain_hash: if matches!(case, Case::LostChannel) {
                            &binding.chain
                        } else {
                            &[0xee; 32]
                        },
                        channel_id: &binding.channel,
                        tx: match case {
                            Case::DecodeBytes(bytes) => bytes,
                            Case::LostChannel => &raw,
                            _ if case.ack_exception().is_some() => b"malformed",
                            _ => &raw,
                        },
                    }),
                    deadline(),
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            if matches!(case, Case::BadAckSlow | Case::BadAckFullHistory) {
                for _ in 0..2 {
                    let session = failure::interrupted_after_close(&mut running).await;
                    let session = match session.into_restored(deadline()).await {
                        Err((session, owner::Error::Terminal)) => session,
                        _ => panic!("a native rejection cannot restart before completing close"),
                    };
                    running = session.resume(deadline()).unwrap();
                }
                assert!(matches!(
                    transport
                        .receive(Instant::now() + Duration::from_millis(10))
                        .await,
                    Err(opening::Error::Timeout)
                ));
                if matches!(case, Case::BadAckFullHistory) {
                    let mut session = failure::interrupted_after_close(&mut running).await;
                    failure::fill_history(session.reports().unwrap()).await;
                    running = session.resume(deadline()).unwrap();
                }
                for _ in 0..31 {
                    assert_eq!(
                        ac.recv(deadline()).await.unwrap().message.info,
                        Payload::Info("hold".into())
                    );
                }
                up(&mut ac, &at).await;
            }
            if case.ack_exception().is_none() && !matches!(case, Case::BadAckFullHistory) {
                if !matches!(case, Case::BadAckNoClient | Case::BadAckMutedError) {
                    failure::reported(&mut ac, "chain_hash_mismatch").await;
                }
                #[cfg(feature = "test-support")]
                if let Some(held) = held {
                    boxed_case(|| {
                        blocked_rejection(
                            &mut running,
                            &reject_budget,
                            held,
                            &mut ac,
                            binding.channel,
                            case,
                        )
                    })
                    .await;
                }
                failure::peer_error(&mut transport, binding.channel, "chain_hash_mismatch").await;
            }
            if matches!(case, Case::BadAckFullHistory) {
                failure::delivery_failed(&mut running).await;
            } else if matches!(case, Case::LostChannel) {
                failure::lost_channel(&mut running).await;
            } else {
                failure::failed(
                    &mut running,
                    if case.ack_exception().is_some() {
                        None
                    } else {
                        Some("chain_hash_mismatch")
                    },
                )
                .await;
            }
            if matches!(
                case,
                Case::BadAck | Case::BadAckSlow | Case::BadAckMutedError
            ) {
                if !block_error {
                    failure::terminal(&mut ac, binding.channel, case).await;
                }
            }
            if let Some((info, debug)) = case.ack_exception() {
                failure::ack_exception(&mut ac, binding.channel, &at, info, debug, case).await;
            }
            failure::retired(&mut transport, &mut ac).await;
            let (restored, _) = handle
                .restore_channel_session(ids[0], at.clone(), deadline())
                .await
                .unwrap();
            assert_eq!(
                restored.state.serialize(Default::default()).unwrap(),
                before
            );
            assert!(restored.owner.authenticate(at, deadline()).await.unwrap());
            assert!(!restored.owner.authenticate(old, deadline()).await.unwrap());
            if matches!(case, Case::LostChannel) {
                // Cache ownership survives even though the canonical funding transaction is gone.
                drop(restored);
                drop(b);
                transport.shutdown().await;
                return;
            }
            // The failed actor has retired; a fresh owner uses the rotated token.
            let mut recovery = handle
                .start_channel_recovery(restored, Default::default(), deadline())
                .unwrap();
            assert!(matches!(
                recovery.finish(deadline()).await.unwrap(),
                replay::Outcome::Recovered(_)
            ));
            drop(b);
            transport.shutdown().await;
        })
        .await;
    } else {
        let mut br = handle
            .start_channel_reconnect(
                b,
                Peer::Accept(listener),
                bt.clone(),
                config.clone(),
                deadline(),
            )
            .unwrap();
        up(&mut bc, &bt).await;
        if matches!(case, Case::Stopped) {
            assert!(matches!(
                br.finish(Instant::now() + Duration::from_millis(10)).await,
                Err(owner::Error::Timeout)
            ));
            br.stop();
            let owner::Outcome::Interrupted { session, error } =
                br.finish(deadline()).await.unwrap()
            else {
                panic!("retained listener");
            };
            assert!(matches!(error, owner::Error::Stopped));
            br = session.resume(deadline()).unwrap();
        }
        let mut ar = handle
            .start_channel_reconnect(a, peer, at.clone(), config, deadline())
            .unwrap();
        up(&mut ac, &at).await;
        #[cfg(feature = "test-support")]
        if let Some((role, selected, held)) = pressure {
            let waiting = match role {
                ae_channels::noise::Role::Initiator => &mut ar,
                ae_channels::noise::Role::Responder => &mut br,
            };
            boxed_case(|| interrupt_admission(waiting, &selected, held)).await;
        }
        reports(&mut ac, &raw).await;
        reports(&mut bc, &raw).await;
        for receiver in [&mut ac, &mut bc] {
            for tx in &gap {
                let message = receiver.recv(deadline()).await.unwrap();
                assert_eq!(
                    message.message.info,
                    Payload::OnChain {
                        transaction: tx.encode().into(),
                        transaction_type: "channel_deposit_tx".into(),
                        info: "channel_changed".into()
                    }
                );
            }
        }
        let (mut a, mut b) = tokio::join!(connected(&mut ar), connected(&mut br));
        if !matches!(case, Case::Gap) {
            history::check(&mut a, "restart_initiator", binding, &raw);
            history::check(&mut b, "restart_responder", binding, &raw);
        }
        for (session, token) in [(&a, at), (&b, bt)] {
            assert_eq!(
                session.phase(),
                ae_node::channels::update_session::Phase::Open
            );
            assert!(
                session
                    .cache()
                    .authenticate(token, deadline())
                    .await
                    .unwrap()
            );
            assert!(
                !session
                    .cache()
                    .authenticate(old.clone(), deadline())
                    .await
                    .unwrap()
            );
            assert_eq!(
                session
                    .cache()
                    .fetch(deadline())
                    .await
                    .unwrap()
                    .state
                    .serialize(Default::default())
                    .unwrap(),
                before
            );
        }
        if matches!(case, Case::Gap) {
            tokio::join!(a.shutdown(), b.shutdown());
        } else {
            let (a, b) = boxed_case(|| {
                updates::run(
                    handle,
                    network,
                    a.into_established().ok().unwrap(),
                    b.into_established().ok().unwrap(),
                    &mut ac,
                    &mut bc,
                )
            })
            .await;
            tokio::join!(a.shutdown(), b.shutdown());
        }
    }
    manager.shutdown().await;
    within(async {
        while admission.admitted().unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn reconnect_raised_ack_tracks_nested_rlp_boundaries_and_list_terms() {
    for bytes in failure::ACK_INPUTS {
        super::run(super::Case::Reconnect(Case::DecodeBytes(bytes))).await;
    }
}
#[tokio::test]
async fn reconnect_raised_ack_preserves_missing_channel_after_rollback() {
    super::run(super::Case::Reconnect(Case::LostChannel)).await;
}

#[tokio::test]
async fn reconnect_nested_ack_signature_size_preserves_the_first_mismatch() {
    for (case, bytes) in failure::NESTED_ACKS.iter() {
        if case.contains("signature") || case == "payer_ga" {
            super::run(super::Case::Reconnect(Case::DecodeBytes(bytes))).await;
        }
    }
}
#[tokio::test]
async fn reconnect_nested_ack_transaction_uses_the_failing_payload() {
    for (case, bytes) in failure::NESTED_ACKS.iter() {
        if !case.contains("signature") && case != "payer_ga" {
            super::run(super::Case::Reconnect(Case::DecodeBytes(bytes))).await;
        }
    }
}

#[tokio::test]
async fn reconnect_envelope_fields_preserve_otp_order() {
    for (_, bytes) in &failure::ENVELOPES[..15] {
        super::run(super::Case::Reconnect(Case::DecodeBytes(bytes))).await;
    }
}
#[tokio::test]
async fn reconnect_envelope_wrappers_report_the_failing_signed_envelope() {
    for (_, bytes) in &failure::ENVELOPES[15..] {
        super::run(super::Case::Reconnect(Case::DecodeBytes(bytes))).await;
    }
}

// Two isolated funding fixtures use different nonces and stay blocked at
// the same time. Neither peer drains its socket before both reach the gate.
mod socket_pressure {
    use super::*;
    use ae_channels::{
        noise::{Role, connection::Connection},
        opening::reconnect::Connecting,
        options::Value,
    };
    use ae_node::channels::client::{ExitReason, Received};
    use tokio::{
        net::TcpSocket,
        sync::Barrier,
        time::{timeout, timeout_at},
    };

    tokio::task_local! { static BOTH: Arc<Barrier>; }
    const OUT: usize = 2 << 20;
    const FRAMES: u8 = 8;
    const REASON: &str = "chain_hash_mismatch";

    #[tokio::test]
    async fn restored_socket_pressure_releases_dropped_clients_at_error_and_debug() {
        BOTH.scope(Arc::new(Barrier::new(2)), async {
            tokio::join!(
                super::super::run(super::super::Case::Reconnect(Case::SocketPressure(false))),
                super::super::run(super::super::Case::Reconnect(Case::SocketPressure(true)))
            );
        })
        .await;
    }

    async fn retain(
        reports: &mut ae_node::channels::client::Session,
        receiver: &mut Receiver,
        debug: bool,
    ) -> Vec<Received> {
        // Keep the receipts, not the receiver slots. Leave a single spare
        // byte after fsm_up, or after the error and death reports as well.
        let up = 256 + "info".len() + 32;
        let error = 256 + "error".len() + REASON.len();
        let died = 256 + "info".len() + 64 + REASON.len();
        let remaining = 1 + up + if debug { error + died } else { 0 };
        reports.change_log_keep(1).unwrap();
        let mut held = Vec::new();
        let size = (1 << 20) - 256 - "info".len();
        let large: Arc<[u8]> = vec![1; size].into();
        for i in 0..16 {
            let bytes = if i == 15 {
                Arc::from(&large[..size - remaining])
            } else {
                large.clone()
            };
            assert!(
                reports
                    .report("info", Payload::Signed(bytes), None, deadline())
                    .await
                    .unwrap()
            );
            held.push(receiver.recv(deadline()).await.unwrap());
        }
        reports.change_log_keep(64).unwrap();
        held
    }

    pub(super) async fn run(
        debug: bool,
        handle: &node::Handle,
        binding: Binding,
        mut a: Box<replay::Recovered>,
        mut receiver: Receiver,
    ) {
        let nonce = if debug { 2u64 } else { 1 };
        assert_eq!(
            binding.channel,
            channel_id(
                payer().public_key(),
                Nonce::Number(&nonce.into()),
                responder().public_key()
            )
            .0
        );
        let before = a.restored.state.serialize(Default::default()).unwrap();
        let raw = a.restored.state.latest_signed().unwrap().1.encode();
        let id = a.restored.owner.id();
        let commands = a.restored.commands(1 << 20);
        let mut held = retain(&mut a.restored.reports, &mut receiver, debug).await;
        let listener = TcpSocket::new_v4().unwrap();
        listener.set_recv_buffer_size(16384).unwrap();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(1).unwrap();
        let admission = Admission::new(4, 4);
        let budget = Budget::new(OUT, OUT).unwrap();
        let mut options = a.restored.options.connection.clone();
        options.noise = Some(Value::List(vec![Value::Tuple(vec![
            Value::atom("tcp"),
            Value::List(vec![
                Value::Tuple(vec![Value::atom("sndbuf"), Value::integer(16384)]),
                Value::Tuple(vec![Value::atom("nodelay"), Value::atom("true")]),
            ]),
        ])]));
        let peer = Peer::ConnectConfigured(Box::new(owner::Connect {
            transport: Connecting::new(binding, &admission, Default::default()).unwrap(),
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port().into(),
            options,
            budget: budget.clone(),
        }));
        let token = Token::from_bytes([32; 32]);
        let mut running = handle
            .start_channel_reconnect(a, peer, token.clone(), Default::default(), deadline())
            .unwrap();
        let up = receiver.recv(deadline()).await.unwrap();
        assert_eq!(up.message.info, Payload::FsmUp(token.clone()));
        held.push(up);
        let (socket, _) = timeout_at(deadline(), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut remote =
            Connection::handshake(socket, Role::Responder, b"", Default::default(), deadline())
                .await
                .unwrap();
        let request = remote.receive(deadline()).await.unwrap();
        assert!(
            matches!(request.message().unwrap(),codec::Message::ChannelReestablish(m) if m.tx==raw)
        );
        for i in 0..FRAMES {
            commands
                .message(
                    None,
                    Arc::from(responder().public_key().as_ref()),
                    vec![i; 65000].into(),
                    deadline(),
                )
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
        }
        remote
            .send(
                &codec::Message::ChannelReestablishAck(codec::Reestablish {
                    chain_hash: &[0xee; 32],
                    channel_id: &binding.channel,
                    tx: &raw,
                }),
                deadline(),
            )
            .await
            .unwrap();
        if debug {
            let error = receiver.recv(deadline()).await.unwrap();
            assert_eq!(error.message.info, Payload::Info(REASON.into()));
            let died = receiver.recv(deadline()).await.unwrap();
            assert_eq!(
                died.message.info,
                Payload::Died(ExitReason::Error(REASON.into()))
            );
            held.extend([error, died]);
        } else {
            // Observe the pending error through its retained stage. A stop
            // and resume must neither repeat the close nor drop the owner.
            within(async {
                loop {
                    assert!(matches!(
                        running
                            .finish(Instant::now() + Duration::from_millis(10))
                            .await,
                        Err(owner::Error::Timeout)
                    ));
                    running.stop();
                    let owner::Outcome::Interrupted {
                        mut session,
                        error: owner::Error::Stopped,
                    } = running.finish(deadline()).await.unwrap()
                    else {
                        panic!("blocked local error lost its owner")
                    };
                    let reports = session.reports().unwrap();
                    let closed = reports
                        .history(100, Some(&["evt".into()]), Some(&["close".into()]))
                        .len();
                    assert!(closed <= 1);
                    running = session.resume(deadline()).unwrap();
                    if closed == 1 {
                        break;
                    }
                }
            })
            .await;
        }
        let both = BOTH.with(Arc::clone);
        timeout_at(deadline(), both.wait()).await.unwrap();
        assert!(matches!(
            running
                .finish(Instant::now() + Duration::from_millis(20))
                .await,
            Err(owner::Error::Timeout)
        ));
        assert!(
            budget.available().1 < OUT - 65000,
            "paused peer must hold real outgoing frames"
        );
        drop(receiver);
        // Retained messages keep almost the entire client budget charged.
        // The peer must still receive its FIFO tail and exactly one error.
        timeout(Duration::from_secs(5),async {
            for i in 0..FRAMES {
                let frame=remote.receive(deadline()).await.unwrap();
                assert!(matches!(frame.message().unwrap(),codec::Message::Inband{channel_id,info,..}
                    if channel_id==binding.channel && info.len()==65000 && info.iter().all(|byte| *byte==i)));
            }
            let frame=remote.receive(deadline()).await.unwrap();
            assert!(matches!(frame.message().unwrap(),codec::Message::Error(m)
                if m.channel_id==binding.channel && m.data==REASON.as_bytes()));
            failure::failed(&mut running,Some(REASON)).await;
            assert!(remote.receive(deadline()).await.is_err());
        }).await.expect("dropped client stranded restored owner");
        drop(held);
        let (restored, _) = handle
            .restore_channel_session(id, token, deadline())
            .await
            .unwrap();
        assert_eq!(
            restored.state.serialize(Default::default()).unwrap(),
            before
        );
        within(async {
            while budget.available() != (OUT, OUT) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

#[tokio::test]
async fn restored_attached_message_before_attach_is_only_logged() {
    super::run(super::Case::Reconnect(Case::AttachedMessages(0))).await;
}
#[tokio::test]
async fn restored_attached_message_reaches_peer_before_ack() {
    super::run(super::Case::Reconnect(Case::AttachedMessages(3))).await;
}
#[tokio::test]
async fn restored_attached_message_full_queue_preserves_order() {
    super::run(super::Case::Reconnect(Case::AttachedMessages(32))).await;
}

#[derive(Clone, Copy)]
pub(super) enum Solo {
    Closing(closing::Arrival),
    StopBeforePoll,
    AbortBeforeTransfer,
    AbortAfterTransfer,
    Signing,
    SingleSlot,
    Shutdown,
}

#[tokio::test]
async fn restored_attached_solo_preserves_messages_on_both_sides_of_signing() {
    super::run(super::Case::Reconnect(Case::AttachedSolo(Solo::Signing))).await;
}
#[tokio::test]
async fn restored_attached_solo_drains_on_a_single_transport_slot() {
    super::run(super::Case::Reconnect(Case::AttachedSolo(Solo::SingleSlot))).await;
}
#[tokio::test]
async fn restored_attached_solo_shutdown_finishes_prior_messages_without_ack() {
    super::run(super::Case::Reconnect(Case::AttachedSolo(Solo::Shutdown))).await;
}

#[tokio::test]
async fn restored_attached_solo_abort_before_transport_publishes_first_open_and_update() {
    super::run(super::Case::Reconnect(Case::AttachedSolo(
        Solo::AbortBeforeTransfer,
    )))
    .await;
}

#[tokio::test]
async fn restored_attached_solo_abort_after_transport_publishes_first_open_and_update() {
    super::run(super::Case::Reconnect(Case::AttachedSolo(
        Solo::AbortAfterTransfer,
    )))
    .await;
}

#[tokio::test]
async fn restored_attached_solo_stop_before_first_poll_delivers_sign_before_death() {
    super::run(super::Case::Reconnect(Case::AttachedSolo(
        Solo::StopBeforePoll,
    )))
    .await;
}
async fn abort_first_solo(
    commands: &ae_node::channels::update_service::Commands,
    client: &mut Receiver,
    raw: &[u8],
) {
    use ae_channels::signing::abort::Code;
    use ae_node::channels::update_service::Reply;
    assert!(matches!(
        commands
            .abort_signature(Some(Tag::CloseSolo), Code::Integer(42), deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Ok(Reply::Done)
    ));
    for expected in [
        Payload::Info("aborted_update".into()),
        Payload::Info("open".into()),
        Payload::Signed(raw.into()),
    ] {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            expected
        );
    }
}

async fn attached_messages(
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    (recovered, mut client): (Box<replay::Recovered>, Receiver),
    raw: Vec<u8>,
    case: Case,
) {
    use ae_channels::{
        noise::{Role, connection::Connection, session::Session},
        routing,
    };
    use ae_node::channels::update_service::Reply;
    use tokio::{
        net::{TcpListener, TcpStream},
        time::timeout_at,
    };
    let (count, solo) = match case {
        Case::AttachedMessages(n) => (n, None),
        #[cfg(feature = "test-support")]
        Case::AttachedReject => (1, None),
        #[cfg(feature = "test-support")]
        Case::AttachedResume(n) | Case::AttachedReturn(_, n) => (n, None),
        Case::AttachedSolo(s) => (3, Some(s)),
        _ => unreachable!(),
    };
    #[cfg(feature = "test-support")]
    let returning = if let Case::AttachedReturn(mode, _) = case {
        let before = returned::Before::new(&recovered, mode, count);
        if matches!(mode, returned::Mode::Checkpoint) {
            // Keep the recovery anchor on the retained branch while the
            // responder registers against a newer tip.
            mine(handle, Kind::Key).await;
        }
        Some(before)
    } else {
        None
    };
    let commands = recovered.restored.commands(1 << 20);
    let initiator = recovered.channel.initiator.0;
    let responder = recovered.channel.responder.0;
    let admission = Admission::new(8, 8);
    let router = Router::new(routing::Config {
        registrations: 1,
        attach_timeout: Duration::from_secs(15),
        ..Default::default()
    })
    .unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    use closing::Arrival;
    let reopen = match solo {
        Some(Solo::Closing(Arrival::Reopen(scenario))) => Some(scenario.prepare(database)),
        _ => None,
    };
    let listen = || {
        Listener::listen(
            "127.0.0.1:0".parse().unwrap(),
            binding,
            &admission,
            &manager.handle(),
            &router,
        )
        .unwrap()
    };
    // Route the direct peer separately, before registering the restored
    // listener. The test controls when the owner receives this attach call.
    let mut direct = if matches!(
        solo,
        Some(Solo::Closing(
            Arrival::Replace | Arrival::ReplaceEmpty | Arrival::DirectFirst | Arrival::Reopen(_)
        ))
    ) {
        Some(Box::pin(closing::direct(listen(), &admission, budget.clone(), &raw)).await)
    } else {
        None
    };
    let listener = listen();
    let port = listener.local_addr().port();
    let key = routing::Key::Reestablish {
        chain: binding.chain,
        channel: binding.channel,
        port,
    };
    assert!(matches!(
        router.register(key),
        Err(routing::Error::Capacity)
    ));
    let token = Token::from_bytes([33; 32]);
    let mut running = handle
        .start_channel_reconnect(
            recovered,
            Peer::Accept(listener),
            token.clone(),
            Default::default(),
            deadline(),
        )
        .unwrap();
    let quiet = matches!(solo, Some(Solo::Closing(arrival)) if !arrival.info());
    if !quiet {
        up(&mut client, &token).await;
    }
    let send = |n: u8| {
        commands
            .message(None, Arc::from(initiator), Arc::from([n]), deadline())
            .unwrap()
    };
    // Report tests inspect the entire history, without an extra client message.
    if reopen.is_none() && !quiet && !matches!(solo, Some(Solo::Closing(Arrival::Reports(_)))) {
        assert!(matches!(send(255).wait(deadline()).await, Ok(Reply::Done)));
    }
    let mut closing_live = None;
    let mut attached = None;
    if let Some(Solo::Closing(arrival)) = solo
        && !matches!(arrival, Arrival::Accepted)
    {
        let mut live = Box::pin(closing::start(handle, &mut running, &commands)).await;
        if matches!(arrival, Arrival::DirectFirst) {
            attached = Some(direct.take().unwrap().attach(&live));
            Box::pin(closing::postponed(handle, &mut live, 1)).await;
        }
        if !arrival.deferred() {
            Box::pin(closing::enter(
                handle,
                network,
                &live,
                &mut client,
                &raw,
                arrival,
            ))
            .await;
        }
        closing_live = Some(live);
    }

    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (outgoing, incoming) = tokio::join!(
        TcpStream::connect(socket.local_addr().unwrap()),
        socket.accept()
    );
    let (peer, local) = tokio::join!(
        Connection::handshake(
            outgoing.unwrap(),
            Role::Initiator,
            b"",
            Default::default(),
            deadline()
        ),
        Connection::handshake(
            incoming.unwrap().0,
            Role::Responder,
            b"",
            Default::default(),
            deadline()
        )
    );
    let mut peer = peer.unwrap();
    let mut config = ae_channels::noise::session::Config::default();
    if matches!(
        solo,
        Some(Solo::SingleSlot | Solo::Shutdown | Solo::Closing(Arrival::Replace))
    ) {
        config.queued_messages = 1;
    }
    #[cfg(feature = "test-support")]
    let (mut local, queued) = if case.interrupted_attachment()
        || matches!(solo, Some(Solo::Closing(Arrival::Reports(case))) if case.queued())
    {
        let (session, gate) = closing::reports::Gate::spawn(local.unwrap(), budget.clone(), config);
        (session, Some(gate))
    } else {
        (
            Session::spawn(local.unwrap(), budget.clone(), config).unwrap(),
            None,
        )
    };
    #[cfg(not(feature = "test-support"))]
    let mut local = Session::spawn(local.unwrap(), budget.clone(), config).unwrap();
    let candidate = match solo {
        Some(Solo::Closing(Arrival::Reports(case))) => case.candidate(binding),
        Some(Solo::Closing(Arrival::Ga {
            distinct: Some(distinct),
            ..
        })) => Some(closing::candidate(binding, distinct)),
        _ => None,
    };
    let request = codec::Reestablish {
        chain_hash: &binding.chain,
        channel_id: &binding.channel,
        // If the retired frame is ever validated it cannot pass as
        // the direct peer's valid request, even with the same binding.
        tx: if case.attached_rejection() {
            b"malformed"
        } else if matches!(
            solo,
            Some(Solo::Closing(
                Arrival::Replace | Arrival::ReplaceEmpty | Arrival::DirectFirst
            ))
        ) {
            b"retired"
        } else if let Some(tx) = &candidate {
            tx
        } else {
            &raw
        },
    };
    peer.send(&codec::Message::ChannelReestablish(request), deadline())
        .await
        .unwrap();
    let first = timeout_at(deadline(), local.receive())
        .await
        .unwrap()
        .unwrap();

    // Poll the real route only up to issuing the attach request. Its one
    // registration slot becomes available when the responder accepts it.
    // Keep the transfer parked until every client message has a receipt.
    let mut route = std::pin::pin!(router.route(local, first, port, deadline()));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(route.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    if let Some(Solo::Closing(arrival)) = solo
        && arrival.deferred()
    {
        let live = closing_live.as_mut().unwrap();
        // A direct call, when present, must precede the routed request
        // in the same postponed batch.
        Box::pin(closing::postponed(
            handle,
            live,
            1 + usize::from(attached.is_some()),
        ))
        .await;
        assert!(matches!(
            router.register(key),
            Err(routing::Error::Capacity)
        ));
        Box::pin(closing::enter(
            handle,
            network,
            live,
            &mut client,
            &raw,
            arrival,
        ))
        .await;
    }
    timeout_at(deadline(), async {
        loop {
            match router.register(key) {
                Ok(slot) => {
                    drop(slot);
                    break;
                }
                Err(routing::Error::Capacity) => tokio::task::yield_now().await,
                Err(error) => panic!("attach probe {error:?}"),
            }
        }
    })
    .await
    .unwrap();
    if let Some(Solo::Closing(arrival)) = solo {
        let live = if let Some(live) = closing_live {
            live
        } else {
            // Attachment won before CloseSolo. Retain the accepted route
            // through the handoff to the live dispatcher.
            let live = Box::pin(closing::start(handle, &mut running, &commands)).await;
            Box::pin(closing::enter(
                handle,
                network,
                &live,
                &mut client,
                &raw,
                arrival,
            ))
            .await;
            live
        };
        let shutdown = |budget: Budget| async move {
            manager.shutdown().await;
            within(async {
                while admission.admitted().unwrap() != 0 || budget.available() != (8 << 20, 8 << 20)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        };
        if let Arrival::Reports(case) = arrival {
            closing::settle(&live.handle, &mut client).await;
            route.await.unwrap();
            // Confirm the postponed request without adding a barrier message.
            let mut live = live;
            Box::pin(closing::postponed(handle, &mut live, 1)).await;
            #[cfg(feature = "test-support")]
            let (queued, driver) = queued.unzip();
            let result = Box::pin(case.finish(
                &budget,
                live,
                &mut client,
                (binding, &raw),
                peer,
                #[cfg(feature = "test-support")]
                queued,
            ))
            .await;
            shutdown(budget).await;
            #[cfg(feature = "test-support")]
            if let Some(driver) = driver {
                driver.join().await;
            }
            result.expect("closing responder terminal delivery");
            return;
        }
        if let Some(probe) = reopen {
            Box::pin(probe.finish(live, &mut client, &raw, direct.unwrap(), peer, route)).await;
            shutdown(budget).await;
            return;
        }
        if !matches!(arrival, Arrival::ReplaceEmpty | Arrival::DirectFirst) {
            Box::pin(closing::paused(&live, &mut client)).await;
        }
        if let Some(direct) = direct {
            if matches!(arrival, Arrival::Replace) {
                Box::pin(closing::cancel(&live.handle, &mut client, Tag::Settle)).await;
            }
            attached = Some(direct.attach(&live));
        }
        // The direct attach must be acknowledged before the first router
        // can deliver its session, even with old messages still to flush.
        let replacement = if let Some((peer, mut receipt)) = attached {
            assert!(matches!(receipt.wait(deadline()).await, Ok(Reply::Done)));
            Some(peer)
        } else {
            None
        };
        if matches!(arrival, Arrival::Stop) {
            live.stop();
        }
        match arrival {
            Arrival::ReplaceEmpty => assert_eq!(route.await, Err(routing::Error::Closed)),
            Arrival::DirectFirst => assert_eq!(route.await, Err(routing::Error::CannotLocate)),
            _ => route.await.unwrap(),
        }
        Box::pin(closing::finish(
            live,
            &mut client,
            &mut peer,
            binding,
            &raw,
            arrival,
            replacement,
        ))
        .await;
        drop(peer);
        shutdown(budget).await;
        return;
    }
    for n in 0..count {
        assert!(matches!(send(n).wait(deadline()).await, Ok(Reply::Done)));
    }
    #[cfg(feature = "test-support")]
    if case.interrupted_attachment() {
        let (gate, driver) = queued.unwrap();
        let parked = gate.park().await;
        assert_eq!(budget.available().1, 8 << 20);
        route.await.unwrap();
        let result = if let Some(before) = returning {
            let restored = boxed_case(|| {
                before.retire(
                    (handle, database),
                    (&budget, || parked.release()),
                    running,
                    &mut client,
                    (binding, &raw),
                    peer,
                )
            })
            .await;
            boxed_case(|| {
                before.replace(
                    handle,
                    (&admission, &budget, listen()),
                    restored,
                    client,
                    (binding, &raw),
                )
            })
            .await;
            Ok(())
        } else {
            Box::pin(interrupted_attachment(
                (&budget, || parked.release()),
                running,
                client,
                (binding, &raw),
                (responder, initiator),
                peer,
                count,
            ))
            .await
        };
        manager.shutdown().await;
        within(async {
            while admission.admitted().unwrap() != 0 || budget.available() != (8 << 20, 8 << 20) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        driver.join().await;
        result.expect("cached responder resumption");
        return;
    }
    #[cfg(feature = "test-support")]
    if case.attached_rejection() {
        let held = budget.hold_all_but_one_outgoing_credit();
        route.await.unwrap();
        let result = Box::pin(queued_rejection(
            (&budget, held),
            running,
            client,
            binding,
            (responder, initiator),
            peer,
        ))
        .await;
        manager.shutdown().await;
        within(async {
            while admission.admitted().unwrap() != 0 || budget.available() != (8 << 20, 8 << 20) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        result.expect("cached responder terminal delivery");
        return;
    }
    let mut live = None;
    let mut expected = count;
    if let Some(mode) = solo {
        use ae_node::channels::update_service as updates;
        commands
            .unilateral(
                ae_channels::unilateral::Kind::CloseSolo,
                Default::default(),
                ae_node::channels::updates::Block::Hash(ae_types::Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let session = connected(&mut running).await;
        if matches!(mode, Solo::Shutdown) {
            // Begin retirement before the router can hand over the transport.
            let ((), attached) = tokio::join!(biased; session.shutdown(), route.as_mut());
            attached.unwrap();
        } else {
            let resumed = handle
                .resume_channel_updates(
                    updates::Handoff {
                        session: *session,
                        reason: updates::Reason::Requested,
                    },
                    Default::default(),
                )
                .unwrap();
            // Stop on this current-thread runtime before the resumed task
            // gets its first poll. The client already received its reply.
            if matches!(mode, Solo::StopBeforePoll) {
                resumed.stop();
                route.await.unwrap();
                signing(&mut client, Tag::CloseSolo).await;
                assert!(matches!(
                    &client.recv(deadline()).await.unwrap().message.info,
                    Payload::Died(_)
                ));
                let mut stopped = resumed;
                assert!(matches!(
                    stopped.finish(deadline()).await,
                    Err(updates::Error::Stopped)
                ));
            } else {
                signing(&mut client, Tag::CloseSolo).await;
                if matches!(mode, Solo::Signing) {
                    for n in count..count + 2 {
                        assert!(matches!(send(n).wait(deadline()).await, Ok(Reply::Done)));
                    }
                    expected += 2;
                }
                if matches!(mode, Solo::AbortBeforeTransfer) {
                    Box::pin(abort_first_solo(&commands, &mut client, &raw)).await;
                }
                live = Some(resumed);
                route.await.unwrap();
            }
        }
    } else {
        route.await.unwrap();
    }
    for n in 0..expected {
        let frame = peer.receive(deadline()).await.unwrap();
        let message = frame.message().unwrap();
        assert!(
            matches!(message,codec::Message::Inband{channel_id,from,to,info}
            if channel_id==binding.channel && from==responder && to==initiator && info==[n]),
            "missing attached message {n} before acknowledgement"
        );
    }
    if solo.is_some() {
        if let Some(mut resumed) = live {
            use ae_node::channels::update_session::Phase;
            let aborting = matches!(
                solo,
                Some(Solo::AbortBeforeTransfer | Solo::AbortAfterTransfer)
            );
            if matches!(solo, Some(Solo::AbortAfterTransfer)) {
                // Force a later peer frame through the same session, so the
                // reestablish request has reached the signing state first.
                peer.send(
                    &codec::Message::Inband {
                        channel_id: &binding.channel,
                        from: &initiator,
                        to: &responder,
                        info: b"pending",
                    },
                    deadline(),
                )
                .await
                .unwrap();
                assert!(
                    matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Message{info,..} if info.as_ref()==b"pending")
                );
                assert_eq!(resumed.handle.status().phase, Phase::AwaitingSignature);
                Box::pin(abort_first_solo(&commands, &mut client, &raw)).await;
            }
            if aborting {
                // A subsequent in-band barrier detects duplicate reports and
                // proves the request was not still parked after open.
                peer.send(
                    &codec::Message::Inband {
                        channel_id: &binding.channel,
                        from: &initiator,
                        to: &responder,
                        info: b"resumed",
                    },
                    deadline(),
                )
                .await
                .unwrap();
                assert!(
                    matches!(&client.recv(deadline()).await.unwrap().message.info,Payload::Message{info,..} if info.as_ref()==b"resumed")
                );
                assert_eq!(resumed.handle.status().phase, Phase::Open);
                let Reply::History(history) = commands
                    .history(
                        ae_node::channels::client::HistoryQuery::new(64, None, None).unwrap(),
                        deadline(),
                    )
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap()
                else {
                    panic!("missing history")
                };
                let entries: Vec<_> = history
                    .entries()
                    .iter()
                    .filter(|item| {
                        let e = &item.entry;
                        (e.operation == "drop" && e.tag == "channel_reestablish")
                            || (e.operation == "rpt" && e.tag == "update")
                    })
                    .map(|item| item.entry.tag.as_str())
                    .collect();
                assert_eq!(entries, ["channel_reestablish", "update"]);
            } else {
                assert_eq!(resumed.handle.status().phase, Phase::AwaitingSignature);
            }
            resumed.stop();
            assert!(matches!(
                resumed.finish(deadline()).await,
                Err(ae_node::channels::update_service::Error::Stopped)
            ));
        }
        // No duplicate, ACK or other frame can overtake shutdown. A read
        // timeout is not evidence that the peer actually closed.
        assert!(matches!(
            peer.receive(deadline()).await,
            Err(ae_channels::noise::connection::Error::Io(_))
        ));
        drop(peer);
        manager.shutdown().await;
        return;
    }
    let ack = peer.receive(deadline()).await.unwrap();
    assert!(
        matches!(ack.message().unwrap(),codec::Message::ChannelReestablishAck(m) if m.tx==raw && m.channel_id==binding.channel)
    );
    let session = connected(&mut running).await;
    reports(&mut client, &raw).await;
    session.shutdown().await;
    drop(peer);
    manager.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_attached_rejection_reports_while_an_earlier_message_waits_for_credit() {
    super::run(super::Case::Reconnect(Case::AttachedReject)).await;
}

#[cfg(feature = "test-support")]
async fn queued_rejection(
    (budget, held): (&Budget, tokio::sync::OwnedSemaphorePermit),
    mut running: owner::Running,
    mut client: Receiver,
    binding: Binding,
    (responder, initiator): ([u8; 32], [u8; 32]),
    mut peer: ae_channels::noise::connection::Connection,
) -> Result<(), &'static str> {
    use ae_node::channels::client::{Error, Event, ExitReason, HistoryValue};
    const REASON: &str = "invalid_reestablish";

    // The blocked reservation consumes the final byte. Do not mistake an
    // unpolled route or an unread report for evidence of delivery ordering.
    let barrier = tokio::time::timeout(Duration::from_secs(3), async {
        while budget.available().1 != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let until = Instant::now() + Duration::from_secs(3);
    let mut reports = Vec::new();
    for _ in 0..3 {
        let Ok(received) = client.recv(until).await else {
            break;
        };
        reports.push(received.message);
    }
    let before_release = budget.available().1;
    drop(held);

    // Always release the gate and collect both frames and the owner outcome,
    // including on the parent where the report deadline is expected to elapse.
    let first = peer.receive(deadline()).await;
    let error = peer.receive(deadline()).await;
    let eof = peer.receive(deadline()).await;
    failure::failed(&mut running, Some(REASON)).await;
    let mut expected = vec![0x60];
    expected.extend(binding.channel);
    expected.extend(responder);
    expected.extend(initiator);
    expected.extend([0, 1, 0]);
    assert_eq!(first.unwrap().bytes(), expected.as_slice());
    let mut generic = vec![0x61];
    generic.extend(binding.channel);
    generic.extend((REASON.len() as u16).to_be_bytes());
    generic.extend(REASON.as_bytes());
    assert_eq!(error.unwrap().bytes(), generic.as_slice());
    assert!(
        matches!(eof, Err(ae_channels::noise::connection::Error::Io(e))
        if e.kind() == std::io::ErrorKind::UnexpectedEof)
    );
    barrier.map_err(|_| "the earlier cast never waited for outgoing credit")?;
    assert_eq!(before_release, 0);
    let [report, died, debug] = reports.as_slice() else {
        return Err("cached rejection reports stalled behind the earlier attached cast");
    };
    assert!(reports.iter().all(|r| r.channel == Some(binding.channel)));
    assert_eq!(report.tag, "error");
    assert_eq!(report.info, Payload::Info(REASON.into()));
    assert_eq!(died.tag, "info");
    assert_eq!(died.info, Payload::Died(ExitReason::Error(REASON.into())));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(rows) = &debug.info else {
        return Err("missing terminal log");
    };
    let tags = rows
        .iter()
        .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        tags,
        [
            ("rpt", "error"),
            ("evt", "close"),
            ("snd", "inband_msg"),
            ("snd", "inband_msg"),
            ("rpt", "info")
        ]
    );
    assert_eq!(rows[0].entry.value.as_report().unwrap().info, report.info);
    assert_eq!(
        *rows[1].entry.value,
        HistoryValue::Event(Event::CloseError(REASON.into()))
    );
    // The existing harness also sends 255 before attachment. That call is
    // logged, but only the later payload 0 can reach this session.
    for (index, info) in [(2, 0), (3, 255)] {
        *expected.last_mut().unwrap() = info;
        assert!(
            matches!(rows[index].entry.value.as_ref(), HistoryValue::Peer(m)
            if m.encoded().unwrap() == expected)
        );
    }
    assert!(matches!(
        rows[4].entry.value.as_report().unwrap().info,
        Payload::FsmUp(_)
    ));
    assert!(matches!(client.recv(deadline()).await, Err(Error::Closed)));
    Ok(())
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_attached_acceptance_reports_before_an_interrupted_cast_finishes() {
    super::run(super::Case::Reconnect(Case::AttachedResume(3))).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn restored_direct_ack_reports_before_an_interrupted_write_finishes() {
    super::run(super::Case::Reconnect(Case::AttachedResume(0))).await;
}

#[cfg(feature = "test-support")]
async fn interrupted_attachment(
    (budget, release): (&Budget, impl FnOnce()),
    mut running: owner::Running,
    mut client: Receiver,
    (binding, raw): (Binding, &[u8]),
    (responder, initiator): ([u8; 32], [u8; 32]),
    mut peer: ae_channels::noise::connection::Connection,
    count: u8,
) -> Result<(), &'static str> {
    use ae_node::channels::client::HistoryValue;
    // The driver is parked with two empty slots and a full byte budget.
    // Detect admission independently of the channel_reestablished report.
    let full = 8 << 20;
    let admitted = tokio::time::timeout(Duration::from_secs(3), async {
        while budget.available().1 == full {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // The original FSM casts its ACK and reports both open and the
    // signed update even while the first transport write is blocked.
    let until = Instant::now() + Duration::from_secs(3);
    let mut received = Vec::new();
    for _ in 0..3 {
        let Ok(item) = client.recv(until).await else {
            break;
        };
        received.push(item.message);
    }
    let early = received.len();
    running.stop();
    let owner::Outcome::Interrupted {
        session,
        error: owner::Error::Stopped,
    } = running.finish(deadline()).await.unwrap()
    else {
        panic!("an interrupted responder must retain the first write");
    };
    let retained = budget.available().1 < full;
    let mut owner = Some(*session);
    assert!(matches!(
        owner::Session::resume_retained(&mut owner, Instant::now()),
        Err(owner::Error::Timeout)
    ));
    // Observe the first physical frame while the owner still holds its
    // original ticket. Resuming cannot send that queue head a second time.
    release();
    let check_frame = |frame: &ae_channels::noise::connection::Frame, n: u8| {
        assert!(
            matches!(frame.message().unwrap(), codec::Message::Inband { channel_id, from, to, info }
                if channel_id == binding.channel && from == responder && to == initiator && info == [n])
        );
    };
    let first = peer.receive(deadline()).await.unwrap();
    running = owner.take().unwrap().resume(deadline()).unwrap();
    let ack = if count == 0 {
        // No in-band casts followed attachment. The retained ticket
        // belongs to the ACK itself, already written before resume.
        first
    } else {
        check_frame(&first, 0);
        for n in 1..count {
            let frame = peer.receive(deadline()).await.unwrap();
            check_frame(&frame, n);
        }
        peer.receive(deadline()).await.unwrap()
    };
    assert!(matches!(
        ack.message().unwrap(), codec::Message::ChannelReestablishAck(body)
            if body.chain_hash == binding.chain && body.channel_id == binding.channel && body.tx == raw
    ));
    let mut session = connected(&mut running).await;
    while received.len() < 3 {
        received.push(client.recv(deadline()).await.unwrap().message);
    }
    for (item, (tag, payload)) in received.iter().zip([
        ("info", Payload::Info("channel_reestablished".into())),
        ("info", Payload::Info("open".into())),
        ("update", Payload::Signed(raw.into())),
    ]) {
        assert_eq!(item.channel, Some(binding.channel));
        assert_eq!(item.tag, tag);
        assert_eq!(item.info, payload);
    }
    history::check(&mut session, "restart_responder", binding, raw);
    let log = session.reports().history(64, None, None);
    // The 255 sent before attachment is logged but never transmitted.
    let up = 6 + usize::from(count);
    assert_eq!(log.len(), up + 1);
    for (row, n) in log[5..up].iter().zip((0..count).rev().chain([255])) {
        assert_eq!(row.entry.operation, "snd");
        assert_eq!(row.entry.tag, "inband_msg");
        let HistoryValue::Peer(frame) = row.entry.value.as_ref() else {
            panic!("missing earlier client cast");
        };
        assert!(
            matches!(frame.message().unwrap(), codec::Message::Inband { channel_id, from, to, info }
                if channel_id == binding.channel && from == responder && to == initiator && info == [n])
        );
    }
    assert!(matches!(
        log[up].entry.value.as_report().unwrap().info,
        Payload::FsmUp(_)
    ));
    session.shutdown().await;
    assert!(
        matches!(peer.receive(deadline()).await, Err(ae_channels::noise::connection::Error::Io(e))
            if e.kind() == std::io::ErrorKind::UnexpectedEof)
    );
    admitted.map_err(|_| "the first cast never reached the parked driver")?;
    if !retained {
        return Err("stopping discarded the admitted first write");
    }
    match early {
        0 => return Err("channel_reestablished waited for the first write receipt"),
        1 => return Err("open waited for the first write receipt"),
        2 => return Err("update waited for the first write receipt"),
        _ => (),
    }
    Ok(())
}
