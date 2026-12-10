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
    mut index: Index,
    events: Vec<Event>,
) -> Result<Resolved, Error> {
    let limits = channel::Limits::default();
    let view = point::view(view, limits.reads)?;
    if view.status().revision < revision || metadata(&view, top.hash)? != top {
        return Err(repo::Error::Corrupt("watcher event state binding").into());
    }
    let events = match view.channel_events(top.hash)? {
        Some(events) => events
            .into_iter()
            .filter(|event| event.channel == channel)
            .collect(),
        None => events,
    };
    for event in &events {
        index
            .record(channel, top.height.into(), top.hash, &[event.transaction])
            .map_err(Error::Index)?;
    }
    let state = match channel::Reader::new(&view, limits)
        .map_err(Error::Channel)?
        .query_at(channel, top.hash)
    {
        Ok(state) => Some(state),
        Err(channel::Error::NotPresent) => None,
        Err(error) => return Err(Error::Channel(error)),
    };
    let mut notifications = vec![];
    let mut observed = None;
    let mut status_credit = 0;
    if let Some(state) = state {
        // The native st.last_block field is never assigned by check_done.
        // Its fallback consequently walks to creation on each uncached top.
        let found = history::read_from_block(
            &view,
            top.hash,
            channel,
            None,
            history::Limits {
                reads: limits.reads,
                ..Default::default()
            },
        )
        .map_err(Error::History)?;
        let mut height = None;
        for entry in found.entries.into_iter().rev() {
            if height.is_none_or(|(block, _)| block != entry.block) {
                height = Some((
                    entry.block,
                    view.require_header(entry.block)?.common().height,
                ));
            }
            let at = height.expect("entry height").1.into();
            // Preserve richer committed-event history. Reverse iteration
            // inserts only the last fallback transaction from each block.
            if index
                .at_block(channel, &at, entry.block)
                .map_err(Error::Index)?
                .is_none()
            {
                index
                    .record(channel, at, entry.block, &[entry.transaction])
                    .map_err(Error::Index)?;
            }
        }
        // A committed block's events are chronological. Prefer its last
        // channel transaction over the native index's same-height hash order,
        // which can select an older microblock and suppress this notification.
        // Audits also follow that branch, excluding retained detached entries.
        let entry = if let Some(event) = events.last() {
            history::Entry {
                block: top.hash,
                transaction: event.transaction,
            }
        } else {
            history::latest_at(
                &view,
                top.hash,
                channel,
                Some(&index),
                history::Limits {
                    reads: limits.reads,
                    ..Default::default()
                },
            )
            .map_err(Error::History)?
            .ok_or(Error::MissingLatest)?
            .entry
        };
        let transaction = Arc::new(
            view.transaction(entry.transaction)?
                .ok_or(Error::MissingLatest)?,
        );
        let size = state
            .serialize()
            .map_err(|_| Error::Channel(channel::Error::InvalidObject))?
            .len()
            .checked_add(transaction.encode().len())
            .ok_or(Error::Capacity)?;
        let mut status = report::Status::basic(Arc::new(state), &report::Previous::Stored);
        status.latest = Some(report::Latest {
            block: entry.block,
            transaction,
        });
        let change = status
            .change(channel)
            .map_err(|_| Error::MissingLatest)?
            .ok_or(Error::MissingLatest)?;
        status_credit = credit(size)?;
        notifications.push((Notification::Change(change), status_credit));
        observed = Some(status);
    } else {
        let mut total = 0usize;
        for event in events {
            let Some(report) = closure::from_event(&view, event, top.hash, top.height.into())?
            else {
                continue;
            };
            let bytes = credit(report.transaction.encode().len())?;
            total = total
                .checked_add(bytes)
                .filter(|n| *n <= CALLBACK_BYTES)
                .ok_or(Error::Capacity)?;
            notifications.push((Notification::Closed { channel, report }, bytes));
        }
        if notifications.is_empty()
            && let Some(report) = closure::latest_at(
                &view,
                top.hash,
                channel,
                history::Limits {
                    reads: limits.reads,
                    ..Default::default()
                },
            )
            .map_err(Error::History)?
        {
            let bytes = credit(report.transaction.encode().len())?;
            index
                .record(
                    channel,
                    report.fields.height.clone(),
                    report.fields.block,
                    &[report.fields.transaction_hash],
                )
                .map_err(Error::Index)?;
            notifications.push((Notification::Closed { channel, report }, bytes));
        }
    }
    Ok(Resolved {
        index,
        notifications,
        status: observed,
        status_credit,
    })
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
