use super::{Closed, Latest, Previous, Status, closure};
use crate::{
    channel::{self, closing, history},
    repository::{self as repo, Read, View, point},
};
use ae_types::Hash256;
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub state: channel::Limits,
    pub blocks: usize,
    pub transactions: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            state: Default::default(),
            blocks: 4096,
            transactions: 32768,
        }
    }
}
#[derive(Debug)]
pub enum Error {
    Channel(channel::Error),
    History(history::Error),
    Repository(repo::Error),
    ResourceLimit,
    MissingLatest,
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        match error {
            repo::Error::ResourceLimit
            | repo::Error::TransactionStorage(ae_tx::storage::Error::ResourceLimit) => {
                Self::ResourceLimit
            }
            error => Self::Repository(error),
        }
    }
}
impl From<history::Error> for Error {
    fn from(error: history::Error) -> Self {
        match error {
            history::Error::ResourceLimit => Self::ResourceLimit,
            error => Self::History(error),
        }
    }
}
#[derive(Debug, Clone)]
pub struct Observation {
    pub revision: u64,
    pub tip: Hash256,
    pub height: u64,
    pub status: Option<Status>,
    // An absent channel can have a proven closing effect on this ancestry.
    // None also covers legacy records without durable execution evidence.
    pub closed: Option<Closed<()>>,
}

// Chronological audit without cached events. New microblocks retain actual
// executed channel effects; older records use native GA/paying-for fallback
// classification. Absent channels report a closing transaction only when its
// committed effect was retained. This read does not replace event replay.
pub fn read<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    previous: &Previous,
    limits: Limits,
) -> Result<Observation, Error> {
    // An outer meter makes every nested state/history/transaction read consume
    // the same total budget instead of granting a fresh allowance at each stage.
    let view = point::view(view, limits.state.reads)?;
    let observed = closing::observe(&view, channel, limits.state).map_err(|error| match error {
        channel::Error::ResourceLimit => Error::ResourceLimit,
        error => Error::Channel(error),
    })?;
    let status = match observed.channel {
        None => None,
        Some(state) => {
            let mut status = Status::basic(Arc::new(state), previous);
            if status.changed {
                let selected = history::latest_at(
                    &view,
                    observed.tip,
                    channel,
                    None,
                    history::Limits {
                        reads: limits.state.reads,
                        blocks: limits.blocks,
                        transactions: limits.transactions,
                        results: 1,
                    },
                )?;
                let entry = selected.ok_or(Error::MissingLatest)?.entry;
                if view.location(entry.transaction)? != Some(entry.block)
                    || !view.is_canonical(entry.block)?
                {
                    return Err(repo::Error::Corrupt("channel report transaction location").into());
                }
                let transaction = view
                    .transaction(entry.transaction)?
                    .ok_or(Error::Repository(repo::Error::Corrupt(
                        "missing channel report transaction",
                    )))?;
                status.latest = Some(Latest {
                    block: entry.block,
                    transaction: Arc::new(transaction),
                });
            }
            Some(status)
        }
    };
    let closed = if status.is_none() {
        let closed = closure::latest_at(
            &view,
            observed.tip,
            channel,
            history::Limits {
                reads: limits.state.reads,
                blocks: limits.blocks,
                transactions: limits.transactions,
                results: 1,
            },
        )?;
        if let Some(closed) = &closed
            && (view.location(closed.fields.transaction_hash)? != Some(closed.fields.block)
                || !view.is_canonical(closed.fields.block)?)
        {
            return Err(repo::Error::Corrupt("channel report transaction location").into());
        }
        closed
    } else {
        None
    };
    Ok(Observation {
        revision: observed.revision,
        tip: observed.tip,
        height: observed.height,
        status,
        closed,
    })
}
