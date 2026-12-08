// aec_jobs_queues:create_metrics and schema regulators at fa2a6d7.
// Copyright (c) Aeternity developers. ISC: LICENSE.
use super::{HistogramOptions, Kind, Store};
use crate::routing::{Entry, Name, Part};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Queue {
    GcScan,
    HttpRead,
    HttpUpdate,
    ScWsHandlers,
    SyncGossip,
    SyncPing,
    SyncTasks,
    TxPoolPush,
}
pub const ALL: [Queue; 8] = [
    Queue::GcScan,
    Queue::HttpRead,
    Queue::HttpUpdate,
    Queue::ScWsHandlers,
    Queue::SyncGossip,
    Queue::SyncPing,
    Queue::SyncTasks,
    Queue::TxPoolPush,
];
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Accepted,
    Rejected,
}
pub fn name(queue: Queue, outcome: Outcome, wait: bool) -> Name {
    let queue = match queue {
        Queue::GcScan => "gc_scan",
        Queue::HttpRead => "http_read",
        Queue::HttpUpdate => "http_update",
        Queue::ScWsHandlers => "sc_ws_handlers",
        Queue::SyncGossip => "sync_gossip",
        Queue::SyncPing => "sync_ping",
        Queue::SyncTasks => "sync_tasks",
        Queue::TxPoolPush => "tx_pool_push",
    };
    let outcome = match outcome {
        Outcome::Accepted => "accepted",
        Outcome::Rejected => "rejected",
    };
    ["ae", "epoch", "aecore", "queues", queue, outcome]
        .into_iter()
        .chain(wait.then_some("wait"))
        .map(Part::atom)
        .collect()
}
pub fn entries() -> Vec<Entry> {
    ALL.into_iter()
        .flat_map(|queue| {
            [Outcome::Accepted, Outcome::Rejected]
                .into_iter()
                .flat_map(move |outcome| {
                    [false, true].map(|wait| Entry {
                        name: name(queue, outcome, wait),
                        kind: if wait { "histogram" } else { "counter" }.into(),
                        enabled: true,
                    })
                })
        })
        .collect()
}
// Native create_metrics ignores returned ensure errors and continues to the
// next registration. Reinstallation does not reset existing values. Catalog
// membership does not manufacture outcomes for raw jobs:ask/run callers.
pub fn install(store: &Store) {
    for queue in ALL {
        for outcome in [Outcome::Accepted, Outcome::Rejected] {
            let _ = store.ensure(&name(queue, outcome, false), Kind::Counter, true);
            let _ =
                store.ensure_histogram(&name(queue, outcome, true), &HistogramOptions::default());
        }
    }
}

#[cfg(test)]
mod tests;
