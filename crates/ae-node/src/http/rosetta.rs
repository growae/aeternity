// aehttp_dispatch_rosetta and aeapi, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
pub(super) mod block;
mod bootstrap;
pub use bootstrap::convert_bootstrap_accounts;
mod chain;
mod construction;
mod pool;
mod service;
mod submission;
mod transactions;
use super::{construction::schema, response::Response};
use serde_json::{Value, json};
pub(super) use service::{Completed, Request, submit};
use std::sync::LazyLock;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Operation {
    NetworkList,
    NetworkOptions,
    NetworkStatus,
    AccountBalance,
    Derive,
    Preprocess,
    Payloads,
    Parse,
    Combine,
    Hash,
    Metadata,
    Mempool,
    Submit,
    Block,
    BlockTransaction,
    MempoolTransaction,
    AccountCoins,
    Call,
    EventsBlocks,
    SearchTransactions,
}
impl Operation {
    pub const ALL: [Self; 20] = [
        Self::NetworkList,
        Self::NetworkOptions,
        Self::NetworkStatus,
        Self::AccountBalance,
        Self::Derive,
        Self::Preprocess,
        Self::Payloads,
        Self::Parse,
        Self::Combine,
        Self::Hash,
        Self::Metadata,
        Self::Mempool,
        Self::Submit,
        Self::Block,
        Self::BlockTransaction,
        Self::MempoolTransaction,
        Self::AccountCoins,
        Self::Call,
        Self::EventsBlocks,
        Self::SearchTransactions,
    ];
    pub fn id(self) -> &'static str {
        match self {
            Self::NetworkList => "networkList",
            Self::NetworkOptions => "networkOptions",
            Self::NetworkStatus => "networkStatus",
            Self::AccountBalance => "accountBalance",
            Self::Derive => "constructionDerive",
            Self::Preprocess => "constructionPreprocess",
            Self::Payloads => "constructionPayloads",
            Self::Parse => "constructionParse",
            Self::Combine => "constructionCombine",
            Self::Hash => "constructionHash",
            Self::Metadata => "constructionMetadata",
            Self::Mempool => "mempool",
            Self::Submit => "constructionSubmit",
            Self::Block => "block",
            Self::BlockTransaction => "blockTransaction",
            Self::MempoolTransaction => "mempoolTransaction",
            Self::AccountCoins => "accountCoins",
            Self::Call => "call",
            Self::EventsBlocks => "eventsBlocks",
            Self::SearchTransactions => "searchTransactions",
        }
    }
    pub fn path(self) -> &'static str {
        catalog().path(self.id())
    }
    pub fn tags(self) -> &'static [String] {
        catalog().tags(self.id())
    }
    pub fn update(self) -> bool {
        matches!(
            self,
            Self::Derive
                | Self::Preprocess
                | Self::Payloads
                | Self::Parse
                | Self::Combine
                | Self::Hash
                | Self::Metadata
                | Self::Submit
        )
    }
}
fn catalog() -> &'static schema::Catalog {
    static CATALOG: LazyLock<schema::Catalog> = LazyLock::new(|| {
        schema::Catalog::parse(
            &serde_json::from_str(include_str!("rosetta/models.json"))
                .expect("bundled Rosetta schemas"),
        )
    });
    &CATALOG
}
fn request(
    op: Operation,
    body: schema::Body<'_>,
    limits: schema::Limits,
) -> Result<Value, schema::Error> {
    // Rosetta declares no query parameters, including int-as-string.
    schema::request_from(catalog(), op.id(), body, false, "", limits).map(|v| v.input)
}
pub(super) fn finish(op: Operation, code: u16, body: Value, limits: schema::Limits) -> Response {
    schema::render_from(catalog(), op.id(), code, body, false, limits)
        .map(|body| Response::json(code, body))
        .unwrap_or_else(schema::Error::response)
}
fn error(code: u8) -> Value {
    let message = match code {
        1 => "Error determining networkStatus",
        2 => "Invalid network specified",
        3 => "Specified block not found",
        4 => "Chain too short",
        5 => "Specified transaction not found",
        6 => "Invalid account format",
        7 => "Invalid transaction",
        _ => "Invalid input",
    };
    json!({"code":code,"message":message,"retriable":matches!(code, 1 | 3 | 4 | 5)})
}
fn execute(
    op: Operation,
    input: &Value,
    network: &[u8],
    version: &[u8],
    revision: &[u8],
    maximum: usize,
) -> Result<(u16, Value), Response> {
    let body = match op {
        Operation::NetworkList => {
            json!({"network_identifiers":[{"blockchain":"aeternity","network":super::text::binary(network)}]})
        }
        Operation::NetworkOptions => json!({
            "version":{"rosetta_version":"1.4.10","node_version":super::text::binary(version),"metadata":{"node_revision":super::text::binary(revision)}},
            "allow":{
                "operation_statuses":[{"status":"SUCCESS","successful":true},{"status":"FAILED","successful":false}],
                "operation_types":["Spend.amount","Oracle.queryfee","Oracle.refund","Name.lock","Name.refund","Channel.amount","Channel.fee","Channel.withdraw","Channel.settle","Contract.amount","Contract.gas","Call.clone","Call.create","Call.amount","GA.amount","Chain.lock","Chain.fee","Chain.refund","Chain.reward","Chain.amount"],
                // The original advertised catalog intentionally omits error 6.
                "errors":[error(1),error(2),error(3),error(4),error(5),error(7),error(8)],
                "historical_balance_lookup":true,"timestamp_start_index":1,"call_methods":["TODO"],"balance_exemptions":[],"mempool_coins":false
            }
        }),
        Operation::AccountCoins
        | Operation::Call
        | Operation::EventsBlocks
        | Operation::SearchTransactions => return Ok((501, json!({}))),
        _ => match construction::execute(op, input, network, maximum) {
            Ok(value) => value,
            Err(construction::Error::Invalid(code)) => return Ok((500, error(code))),
            Err(construction::Error::Capacity) => return Err(Response::unavailable(true)),
        },
    };
    Ok((200, body))
}
