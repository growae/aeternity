use super::{Latest, Previous, Status};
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
}

// Native history fallback for an audit without cached transaction events. It
// deliberately shares the existing GA/paying-for classification rules. A live
// watcher must additionally retain channel-event history, including wrappers
// not recognized by that fallback. This read does not replace event replay.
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
                let mut cursor = history::Cursor::new(
                    &view,
                    channel,
                    history::Stop::Block(None),
                    limits.state.reads,
                )?;
                let page = cursor.next_page(
                    &view,
                    history::Limits {
                        reads: limits.state.reads,
                        blocks: limits.blocks,
                        transactions: limits.transactions,
                        results: 1,
                    },
                )?;
                let entry = match page.entries.last() {
                    Some(entry) => entry,
                    None if page.complete => return Err(Error::MissingLatest),
                    None => return Err(Error::ResourceLimit),
                };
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
    Ok(Observation {
        revision: observed.revision,
        tip: observed.tip,
        height: observed.height,
        status,
    })
}
