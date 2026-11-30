// Interactive aecli command language, aeternity fa2a6d7 and ecli d9f871e3.
// Parser/completion Rust adaptations: Copyright (c) 2019, 2022 Sean Hinde.
// Modified to use a fixed Aeternity tree, explicit errors and resource limits.
// Apache-2.0: repository LICENSE-APACHE-2.0. Aeternity menu: repository LICENSE.
mod complete;
#[cfg(unix)]
mod editor;
pub mod format;
mod menu;
mod parse;
mod plan;
pub mod session;
mod token;
pub use complete::complete;
pub use parse::parse;
pub use plan::{Plan, plan};

pub const MAX_LINE_BYTES: usize = 8192;
const MAX_TOKENS: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Peers {
    Connected,
    Inbound,
    Outbound,
    Verified,
    Unverified,
    Blocked,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Status,
    Peers(Peers),
    Forks,
    PoolSummary,
    PoolSize,
    GasPrice,
    PoolInspect,
    PeerAdd,
    PeerRemove,
    PeerBlock,
    PeerUnblock,
    GasSet,
    PoolDelete,
    Exit,
}
impl Action {
    pub fn mutates(self) -> bool {
        matches!(
            self,
            Self::PeerAdd
                | Self::PeerRemove
                | Self::PeerBlock
                | Self::PeerUnblock
                | Self::GasSet
                | Self::PoolDelete
        )
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Text(String),
    Integer(u64),
    Boolean(bool),
    Binary([u8; 32]),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub name: &'static str,
    pub value: Option<Value>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    pub action: Option<Action>,
    pub commands: Vec<Item>,
    pub parameters: Vec<Item>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Message(&'static str),
    // Original lookup/expansion raises on some quoted and untyped leaf input.
    // Keep this distinguishable from a successfully captured native rejection.
    UnsupportedSyntax,
    UnsupportedOutput,
    Limit,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Completion {
    pub found: bool,
    pub extra: String,
    pub menu: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    None,
    String,
    Boolean,
    U32,
    Gas,
    Peer,
    Transaction,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Node {
    name: &'static str,
    desc: &'static str,
    command: bool,
    leaf: bool,
    field: Field,
    action: Option<Action>,
    children: &'static [Node],
}
#[derive(Clone)]
struct Selected {
    node: &'static Node,
    value: Option<Value>,
}
fn menu(nodes: &[&Node]) -> String {
    use std::fmt::Write;
    if nodes.is_empty() {
        return String::new();
    }
    let width = nodes.iter().map(|n| n.name.len()).max().unwrap() + 1;
    let mut text = String::from("\r\n");
    for n in nodes {
        write!(text, "  {:width$}{}\r\n", n.name, n.desc).unwrap();
    }
    text
}
fn children(node: &'static Node) -> Vec<&'static Node> {
    node.children.iter().collect()
}

#[cfg(test)]
mod tests;
