// aesc_fsm unilateral calls and signed-response policies, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::Kind;
use crate::updates::Error;
use ae_execution::channels::state::Signed;
use ae_tx::{TransactionKind, TransactionLeaf, TransactionRef, Wrapper, channels::Operation};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandError {
    ChannelClosing,
    ChannelNotClosing,
    ChannelNotClosed,
}
impl CommandError {
    pub fn native(self) -> &'static str {
        match self {
            Self::ChannelClosing => "channel_closing",
            Self::ChannelNotClosing => "channel_not_closing",
            Self::ChannelNotClosed => "channel_not_closed",
        }
    }
}
pub fn command(kind: Kind, closing: bool) -> Result<(), CommandError> {
    match (kind, closing) {
        (Kind::CloseSolo | Kind::SnapshotSolo, true) => Err(CommandError::ChannelClosing),
        (Kind::Slash, false) => Err(CommandError::ChannelNotClosing),
        (Kind::Settle, false) => Err(CommandError::ChannelNotClosed),
        _ => Ok(()),
    }
}
pub fn inner(signed: &Signed) -> TransactionRef<'_> {
    let mut view = signed.transaction().view();
    while matches!(view.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
        view = view.inner().expect("GA inner");
    }
    view
}
pub fn is_solo(signed: &Signed) -> bool {
    matches!(
        inner(signed).kind(),
        TransactionKind::ChannelCloseSolo
            | TransactionKind::ChannelSnapshotSolo
            | TransactionKind::ChannelSlash
            | TransactionKind::ChannelSettle
            | TransactionKind::ChannelForceProgress
    )
}
// Native settlement comparison has no round/hash, and deliberately does not
// compare fees, nonce, TTL or final balances. The pool checks transaction validity.
pub fn expected_settle(signed: &Signed, channel: [u8; 32]) -> Result<(), Error> {
    expected_close(
        signed,
        channel,
        TransactionKind::ChannelSettle,
        Error::NotSettle,
    )
}

pub(crate) fn expected_close(
    signed: &Signed,
    channel: [u8; 32],
    kind: TransactionKind,
    wrong_kind: Error,
) -> Result<(), Error> {
    if inner(signed).layer().is_some() {
        return Err(Error::UndefinedCallback);
    }
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        return Err(Error::UndefinedCallback);
    };
    let actual = match tx.operation() {
        Operation::Create {
            initiator,
            responder,
            ..
        } => {
            ae_state::channels::channel_id(
                *initiator,
                ae_state::channels::Nonce::Number(tx.nonce()),
                *responder,
            )
            .0
        }
        Operation::Offchain { channel, .. }
        | Operation::Deposit { channel, .. }
        | Operation::Withdraw { channel, .. }
        | Operation::CloseMutual { channel, .. }
        | Operation::CloseSolo { channel, .. }
        | Operation::Slash { channel, .. }
        | Operation::Settle { channel, .. }
        | Operation::SnapshotSolo { channel, .. }
        | Operation::ForceProgress { channel, .. }
        | Operation::SetDelegates { channel, .. } => *channel,
    };
    if actual != channel {
        return Err(Error::ChannelId);
    }
    match tx.operation() {
        Operation::Settle { .. } | Operation::CloseMutual { .. } => {
            if inner(signed).kind() == kind {
                Ok(())
            } else {
                Err(wrong_kind)
            }
        }
        Operation::CloseSolo { .. } | Operation::Slash { .. } | Operation::SnapshotSolo { .. } => {
            Err(Error::UndefinedCallback)
        }
        _ => Err(Error::WrongRound),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        noise::Role,
        updates::flow::{LocalUpdate, PeerUpdate, State, Timeout, signing_error_respond},
    };
    #[test]
    fn original_solo_timeout_races_signing_errors_and_settle_checks_match() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_channel_solo_service.json"
        ))
        .unwrap();
        assert_eq!(data["flow"].as_array().unwrap().len(), 32);
        for row in data["flow"].as_array().unwrap() {
            let kind = match row["tag"].as_str().unwrap() {
                "close_solo_tx" => Kind::CloseSolo,
                "snapshot_solo_tx" => Kind::SnapshotSolo,
                "slash_tx" => Kind::Slash,
                "settle_tx" => Kind::Settle,
                _ => panic!(),
            };
            let state = State::SigningSolo(kind.tag());
            assert!(state.ongoing());
            assert_eq!(state.name(), "awaiting_signature");
            assert_eq!(state.signing_tag(), Some(kind.tag()));
            let result = &row["result"];
            match row["event"].as_str().unwrap() {
                "timeout" => {
                    assert_eq!(
                        state.timeout(Role::Initiator, false),
                        Timeout::Recover { respond: false }
                    );
                    assert_eq!(result["next"], "open");
                    assert!(result["peer"].as_array().unwrap().is_empty());
                    assert_eq!(result["messages"][0]["report"]["info"]["error_code"], 3);
                }
                "local_update" => {
                    assert_eq!(state.local_update(), LocalUpdate::Postpone);
                    assert_eq!(result["postpone"], true);
                }
                "signed_error" => {
                    assert!(signing_error_respond(
                        kind.tag(),
                        row["code"].as_u64().unwrap() as u16
                    ));
                    assert_eq!(result["next"], "open");
                    assert_eq!(result["peer"][0]["tag"], "update_error");
                    assert_eq!(result["peer"][0]["message"]["error_code"], row["code"]);
                }
                _ => {
                    assert_eq!(state.peer_update(), PeerUpdate::Postpone);
                    assert_eq!(result["postpone"], true);
                }
            }
        }
        let mut expected = [0; 32];
        expected[31] = 9;
        assert_eq!(data["expected"].as_array().unwrap().len(), 16);
        for row in data["expected"].as_array().unwrap() {
            let signed =
                Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
            let result = expected_settle(&signed, expected)
                .err()
                .map_or("ok", Error::native);
            assert_eq!(result, row["result"], "{} {}", row["kind"], row["channel"]);
        }
    }
}
