use super::{Closed, ClosedFields};
use crate::{
    channel::{events::Event, history},
    repository::{self as repo, Read, View},
};
use ae_tx::{TransactionLeaf, channels::Operation};
use ae_types::{Hash256, Unsigned};
use std::sync::Arc;

// Callers first establish that the channel is absent at the observed block.
// The execution event proves the operation took effect, including through GA
// and paying-for wrappers. Keep the full signed envelope in the report.
pub(super) fn from_event<S: Read>(
    view: &View<S>,
    event: Event,
    block: Hash256,
    height: Unsigned,
) -> Result<Option<Closed<()>>, repo::Error> {
    let transaction = view
        .transaction(event.transaction)?
        .ok_or(repo::Error::Corrupt("missing channel closing transaction"))?;
    let TransactionLeaf::Channel(tx) = transaction.transaction().leaf() else {
        return Ok(None);
    };
    let channel = match tx.operation() {
        Operation::CloseMutual { channel, .. } | Operation::Settle { channel, .. } => *channel,
        _ => return Ok(None),
    };
    if channel != event.channel {
        return Err(repo::Error::Corrupt("channel closing event binding"));
    }
    let fields = ClosedFields {
        transaction_type: tx.kind(),
        transaction_hash: event.transaction,
        block,
        height,
    };
    Ok(Some(Closed {
        extra: None,
        fields,
        closed_at: None,
        transaction: Arc::new(transaction),
    }))
}

pub(super) fn latest_at<S: Read>(
    view: &View<S>,
    tip: Hash256,
    channel: [u8; 32],
    limits: history::Limits,
) -> Result<Option<Closed<()>>, history::Error> {
    let Some(latest) = history::latest_at(view, tip, channel, None, limits)? else {
        return Ok(None);
    };
    from_latest(view, channel, latest).map_err(Into::into)
}

pub(super) fn from_latest<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    latest: history::index::Latest,
) -> Result<Option<Closed<()>>, repo::Error> {
    // Legacy classification alone cannot establish whether a GA inner close
    // succeeded. Do not turn an accepted envelope into a closure assertion.
    let Some(events) = view.channel_events(latest.entry.block)? else {
        return Ok(None);
    };
    let event = events
        .into_iter()
        .find(|event| event.channel == channel && event.transaction == latest.entry.transaction)
        .ok_or(repo::Error::Corrupt("channel closing history binding"))?;
    from_event(view, event, latest.entry.block, latest.height)
}
