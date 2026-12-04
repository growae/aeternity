// aesc_fsm handle_call_({abort_update, Code, Tag}), aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::Tag;
use crate::updates::flow::PeerKind;
use std::sync::Arc;

// The WebSocket frontend validates numeric binaries without converting them.
// Preserve that distinction: a binary cannot be encoded in a peer error's
// integer field, even though it can cancel a locally initiated operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Code {
    Integer(u16),
    Binary(Arc<[u8]>),
}
impl Code {
    pub fn bytes(&self) -> usize {
        match self {
            Self::Integer(_) => 2,
            Self::Binary(bytes) => bytes.len(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Clear,
    Recover(PeerKind),
}
pub fn action(signing: Option<Tag>, requested: Option<Tag>) -> Option<Action> {
    let tag = signing.filter(|tag| Some(*tag) == requested)?;
    Some(match tag {
        Tag::Create | Tag::FundingCreated | Tag::SnapshotLegacy => return None,
        Tag::DepositCreated => Action::Recover(PeerKind::Deposit),
        Tag::WithdrawCreated => Action::Recover(PeerKind::Withdraw),
        Tag::UpdateAck => Action::Recover(PeerKind::Update),
        Tag::ShutdownAck => Action::Recover(PeerKind::Shutdown),
        Tag::Deposit
        | Tag::Withdraw
        | Tag::SnapshotSolo
        | Tag::Shutdown
        | Tag::Update
        | Tag::Slash
        | Tag::CloseSolo
        | Tag::Settle
        | Tag::ForceProgress => Action::Clear,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn allowed_calls_match_original_callbacks_for_every_signing_tag_and_phase() {
        let rows: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/signing_abort.json")).unwrap();
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 60);
        for row in rows {
            let tag = |value: &serde_json::Value| {
                Tag::ALL
                    .into_iter()
                    .find(|tag| Some(tag.name()) == value.as_str())
            };
            let actual = action(tag(&row["signing"]), tag(&row["requested"]));
            let actual = actual.map(|action| match action {
                Action::Clear => "clear",
                Action::Recover(PeerKind::Update) => "update_error",
                Action::Recover(PeerKind::Deposit) => "deposit_error",
                Action::Recover(PeerKind::Withdraw) => "withdraw_error",
                Action::Recover(PeerKind::Shutdown) => "shutdown_error",
            });
            assert_eq!(actual, row["action"].as_str(), "{row}");
        }
        for tag in Tag::ALL {
            assert_eq!(
                action(Some(tag), None),
                None,
                "unknown legacy signing alias"
            );
        }
    }
}
