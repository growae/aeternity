// Historical committed-event resolution for aesc_chain_watcher, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::{self as report, closure};
use crate::{
    channel::{
        self,
        events::Event,
        history::{self, index::Index},
    },
    publication::{BlockInfo, Kind},
    repository::{self as repo, Read, View, point},
};
use ae_tx::TransactionKind;
use ae_types::Hash256;
use std::sync::Arc;
const CALLBACK_BYTES: usize = 64 << 20;
mod cursor;
pub use cursor::Cursor;
#[derive(Debug)]
pub enum Error {
    Repository(repo::Error),
    Channel(channel::Error),
    History(history::Error),
    Index(history::index::Error),
    MissingLatest,
    Capacity,
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        Self::Repository(error)
    }
}

#[derive(Debug, Clone)]
pub enum Notification {
    Change(report::Change),
    Closed {
        channel: [u8; 32],
        report: report::Closed<()>,
    },
    MinimumDepth {
        channel: [u8; 32],
        transaction: Option<Hash256>,
        tag: String,
    },
    Unlocked(Box<report::Unlocked>),
}
pub fn metadata<S: Read>(view: &View<S>, hash: Hash256) -> Result<BlockInfo, Error> {
    let view = point::view(
        view,
        point::Limits {
            read_bytes: 1 << 20,
            reads: 8,
            ..Default::default()
        },
    )?;
    let header = view.require_header(hash)?;
    Ok(BlockInfo {
        hash,
        height: header.common().height,
        previous: Hash256(header.common().previous_hash),
        kind: match header {
            ae_codec::headers::Header::Key(_) => Kind::Key,
            _ => Kind::Micro,
        },
    })
}
pub struct Resolved {
    pub index: Index,
    pub notifications: Vec<(Notification, usize)>,
    pub status: Option<report::Status>,
    pub status_credit: usize,
}
fn credit(bytes: usize) -> Result<usize, Error> {
    bytes
        .checked_mul(16)
        .and_then(|n| n.checked_add(4096))
        .filter(|n| *n <= CALLBACK_BYTES)
        .ok_or(Error::Capacity)
}
pub fn query<S: Read>(
    view: &View<S>,
    revision: u64,
    top: BlockInfo,
    channel: [u8; 32],
    index: Index,
    events: Vec<Event>,
) -> Result<Resolved, Error> {
    let limits = channel::Limits::default();
    let view = point::view(view, limits.reads)?;
    let mut cursor = Cursor::new(&view, revision, top, channel, index, events)?;
    let page_limits = history::Limits {
        reads: limits.reads,
        ..Default::default()
    };
    if let Some(resolved) = cursor.next_page(&view, page_limits)? {
        return Ok(resolved);
    }
    if cursor.is_ready() {
        return cursor
            .next_page(&view, page_limits)?
            .ok_or(Error::MissingLatest);
    }
    Err(Error::History(history::Error::ResourceLimit))
}

#[derive(Debug, Clone, Copy)]
pub struct Location {
    pub inclusion: super::super::confirmation::Inclusion,
    pub kind: TransactionKind,
}
// Native tx_location reads the currently selected database chain. Its caller
// then compares that location with the event top height, which can be older.
pub fn location<S: Read>(view: &View<S>, transaction: Hash256) -> Result<Option<Location>, Error> {
    let view = point::view(
        view,
        point::Limits {
            read_bytes: 16 << 20,
            ..Default::default()
        },
    )?;
    let observed = super::super::confirmation::observe(
        &view,
        transaction,
        point::Limits {
            read_bytes: 16 << 20,
            ..Default::default()
        },
    )?;
    let Some(inclusion) = observed.inclusion else {
        return Ok(None);
    };
    let signed = view.transaction(transaction)?.ok_or(Error::MissingLatest)?;
    let mut tx = signed.transaction().view();
    while matches!(
        tx.layer().map(|l| l.wrapper()),
        Some(ae_tx::Wrapper::GaMeta(_))
    ) {
        tx = tx.inner().expect("GA inner transaction");
    }
    Ok(Some(Location {
        inclusion,
        kind: tx.kind(),
    }))
}
