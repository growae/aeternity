// aesc_chain_watcher:get_txs_since/verify_stop_cond/stop_cond, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{
    block::Block,
    repository::{self as repo, Read, View, point},
};
use ae_execution::channels::{self, NativeFailure};
use ae_tx::{TransactionLeaf, Wrapper, channels::Operation};
use ae_types::Hash256;

#[derive(Debug, Clone, Copy)]
pub enum Stop {
    // Exclude this block. None is the watcher's initial/audit lookup: walk back
    // through the channel's creation block, retaining all transactions in it.
    Block(Option<Hash256>),
    // Exclude this transaction. It must be on the selected chain, but native
    // lookup does not require it to belong to the requested channel.
    Transaction(Hash256),
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub blocks: usize,
    pub transactions: usize,
    pub results: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            reads: point::Limits::default(),
            blocks: 4096,
            transactions: 32_768,
            results: 4096,
        }
    }
}
#[derive(Debug)]
pub enum Error {
    BadStopCondition,
    ResourceLimit,
    Repository(repo::Error),
    Channel(Box<channels::Error>),
}
impl From<repo::Error> for Error {
    fn from(error: repo::Error) -> Self {
        match error {
            repo::Error::ResourceLimit => Self::ResourceLimit,
            error => Self::Repository(error),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    pub block: Hash256,
    pub transaction: Hash256,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct History {
    pub revision: u64,
    pub tip: Hash256,
    // Oldest block first, preserving transaction order within each block.
    pub entries: Vec<Entry>,
}

pub fn read<S: Read>(
    view: &View<S>,
    channel: [u8; 32],
    stop: Stop,
    limits: Limits,
) -> Result<History, Error> {
    let view = point::view(view, limits.reads)?;
    let status = view.status();
    let tip = status.tip.ok_or(repo::Error::Uninitialized)?;
    if let Stop::Transaction(hash) = stop {
        let location = view.location(hash)?.ok_or(Error::BadStopCondition)?;
        if !view.is_canonical(location)? {
            return Err(repo::Error::Corrupt("noncanonical transaction location").into());
        }
    }
    let mut current = tip;
    let mut blocks = 0usize;
    let mut transactions = 0usize;
    let mut results = 0usize;
    let mut groups = vec![];
    loop {
        if matches!(stop, Stop::Block(Some(hash)) if hash == current) {
            break;
        }
        blocks = blocks.checked_add(1).ok_or(Error::ResourceLimit)?;
        if blocks > limits.blocks {
            return Err(Error::ResourceLimit);
        }
        let block = view.block(current)?.ok_or(repo::Error::Missing(current))?;
        let header = block.header();
        let previous = Hash256(header.common().previous_hash);
        let genesis = header.common().height == 0 && matches!(block, Block::Key(_));
        let mut group = vec![];
        let mut first_is_create = false;
        if let Block::Micro(block) = block {
            transactions = transactions
                .checked_add(block.transactions.len())
                .ok_or(Error::ResourceLimit)?;
            if transactions > limits.transactions {
                return Err(Error::ResourceLimit);
            }
            for tx in block.transactions {
                match channels::channel_key(&tx) {
                    Ok(key) if key == channel => {}
                    Ok(_)
                    | Err(channels::Error::Native(NativeFailure::ChannelKey("not_channel_tx"))) => {
                        continue;
                    }
                    Err(error) => return Err(Error::Channel(Box::new(error))),
                }
                if group.is_empty() {
                    let mut inner = tx.transaction().view();
                    while matches!(inner.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
                        inner = inner.inner().expect("GA inner transaction");
                    }
                    first_is_create = inner.layer().is_none()
                        && matches!(inner.leaf(), TransactionLeaf::Channel(tx) if matches!(tx.operation(), Operation::Create { .. }));
                }
                group.push(Entry {
                    block: current,
                    transaction: tx.hash(),
                });
            }
        }
        let done = match stop {
            Stop::Transaction(hash) => {
                match group.iter().position(|entry| entry.transaction == hash) {
                    Some(index) => {
                        group.drain(..=index);
                        true
                    }
                    None => false,
                }
            }
            Stop::Block(boundary) => boundary == Some(previous) || first_is_create,
        };
        results = results
            .checked_add(group.len())
            .filter(|n| *n <= limits.results)
            .ok_or(Error::ResourceLimit)?;
        if !group.is_empty() {
            groups.push(group);
        }
        if done || genesis {
            break;
        }
        current = previous;
    }
    Ok(History {
        revision: status.revision,
        tip,
        entries: groups.into_iter().rev().flatten().collect(),
    })
}
